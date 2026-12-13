package generation

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/vedantsahu06/raftkv/internal/memtable"
	"github.com/vedantsahu06/raftkv/internal/types"
)

// TestConcurrentWritesSwitchesAndReads runs writers, readers and frequent
// switches (from both triggers) together. It checks:
//
//   - every acknowledged write is visible to every reader that acquires a
//     view after the acknowledgement, with its exact sequence;
//   - no reader ever holds a reclaimed view;
//   - on disk, sequences are contiguous across segments, every segment stays
//     within its size limit, and each record is stored exactly once;
//   - when everything is done only the published view's own reference
//     remains.
func TestConcurrentWritesSwitchesAndReads(t *testing.T) {
	const (
		writers         = 8
		writesPerWriter = 150
	)
	env := newTestEnv(t)
	config := env.config()
	config.SegmentSize = types.WALSegmentHeaderSize + 25*recordSize("w0-0000", "value")
	size := reservationSize(t, "w0-0000", "value")
	config.Memtable = memtable.Config{SwitchThreshold: 18 * size, HardLimit: 40 * size}
	m := env.open(config)

	var ackMu sync.Mutex
	acknowledged := map[string]types.Sequence{}

	var writerGroup sync.WaitGroup
	for w := range writers {
		writerGroup.Add(1)
		go func() {
			defer writerGroup.Done()
			for i := range writesPerWriter {
				key := fmt.Sprintf("w%d-%04d", w, i)
				// t.Fatal may only be called from the test goroutine.
				sequence, err := m.Write(context.Background(), types.EntryTypePut, []byte(key), []byte("value"))
				if err != nil {
					t.Errorf("Write(%s): %v", key, err)
					return
				}
				ackMu.Lock()
				acknowledged[key] = sequence
				ackMu.Unlock()
			}
		}()
	}

	stopReaders := make(chan struct{})
	var readerGroup sync.WaitGroup
	for range 4 {
		readerGroup.Add(1)
		go func() {
			defer readerGroup.Done()
			for {
				select {
				case <-stopReaders:
					return
				default:
				}

				// Copy the acknowledgements first: all of them happened before
				// this reader acquires its view.
				ackMu.Lock()
				expected := make(map[string]types.Sequence, len(acknowledged))
				for key, sequence := range acknowledged {
					expected[key] = sequence
				}
				ackMu.Unlock()

				view, readSequence := m.Acquire()
				if isReclaimed(view) {
					t.Error("acquired a reclaimed view")
				}
				for key, sequence := range expected {
					entry, found := view.GetFromMemtables([]byte(key), readSequence)
					if !found || entry.Sequence != sequence {
						t.Errorf("%s (sequence %d) not visible at read sequence %d", key, sequence, readSequence)
						break
					}
				}
				view.Release()
			}
		}()
	}

	writerGroup.Wait()
	close(stopReaders)
	readerGroup.Wait()
	if t.Failed() {
		return
	}

	if got := m.views.published().refs.Load(); got != 1 {
		t.Fatalf("published view refs = %d after all readers finished, want 1", got)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Check the files.
	ids := env.segments()
	if len(ids) < 3 {
		t.Fatalf("only %d segments: the test did not exercise switching", len(ids))
	}
	next := types.Sequence(1)
	seen := map[string]bool{}
	for i, id := range ids {
		if id != types.SegmentID(i+1) {
			t.Fatalf("segment IDs = %v, want 1..%d", ids, len(ids))
		}
		bytes := int64(types.WALSegmentHeaderSize)
		for _, record := range env.segmentRecords(id) {
			if record.Sequence != next {
				t.Fatalf("segment %d: sequence %d, want %d", id, record.Sequence, next)
			}
			next++
			key := string(record.Key)
			if seen[key] || acknowledged[key] != record.Sequence {
				t.Fatalf("record %s/%d is duplicated or not the acknowledged one", key, record.Sequence)
			}
			seen[key] = true
			bytes += recordSize(key, string(record.Value))
		}
		if bytes > config.SegmentSize {
			t.Fatalf("segment %d holds %d bytes, limit %d", id, bytes, config.SegmentSize)
		}
	}
	if len(seen) != writers*writesPerWriter {
		t.Fatalf("%d records on disk, want %d", len(seen), writers*writesPerWriter)
	}
}

// TestConcurrentWritesFlushesAndReads runs writers, readers, frequent switches
// and a flusher together. It checks:
//
//   - every view is complete: each generation appears exactly once, either as
//     a Memtable or as a published SSTable, never both and never neither;
//   - every acknowledged write is visible to a later reader, either in a
//     Memtable or inside the range of a published SSTable;
//   - no flush fails, and only the published view's reference remains;
//   - recovery afterwards finds every acknowledged write exactly once.
func TestConcurrentWritesFlushesAndReads(t *testing.T) {
	const (
		writers         = 6
		writesPerWriter = 120
	)
	env := newTestEnv(t)
	config := env.config()
	config.SegmentSize = types.WALSegmentHeaderSize + 20*recordSize("w0-0000", "value")
	size := reservationSize(t, "w0-0000", "value")
	config.Memtable = memtable.Config{SwitchThreshold: 15 * size, HardLimit: 40 * size}
	m := env.open(config)

	var ackMu sync.Mutex
	acknowledged := map[string]types.Sequence{}

	var writerGroup sync.WaitGroup
	for w := range writers {
		writerGroup.Add(1)
		go func() {
			defer writerGroup.Done()
			for i := range writesPerWriter {
				key := fmt.Sprintf("w%d-%04d", w, i)
				sequence, err := m.Write(context.Background(), types.EntryTypePut, []byte(key), []byte("value"))
				if err != nil {
					t.Errorf("Write(%s): %v", key, err)
					return
				}
				ackMu.Lock()
				acknowledged[key] = sequence
				ackMu.Unlock()
			}
		}()
	}

	stop := make(chan struct{})
	var backgroundGroup sync.WaitGroup

	flushes := 0
	backgroundGroup.Add(1)
	go func() {
		defer backgroundGroup.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if err := m.Flush(); err != nil {
				t.Errorf("Flush: %v", err)
				return
			}
			flushes++
		}
	}()

	for range 3 {
		backgroundGroup.Add(1)
		go func() {
			defer backgroundGroup.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}

				ackMu.Lock()
				expected := make(map[string]types.Sequence, len(acknowledged))
				for key, sequence := range acknowledged {
					expected[key] = sequence
				}
				ackMu.Unlock()

				view, readSequence := m.Acquire()
				if err := checkViewIsComplete(view); err != nil {
					t.Error(err)
				}
				for key, sequence := range expected {
					if !visibleInView(view, key, sequence, readSequence) {
						t.Errorf("%s (sequence %d) not visible at read sequence %d", key, sequence, readSequence)
						break
					}
				}
				view.Release()
			}
		}()
	}

	writerGroup.Wait()
	close(stop)
	backgroundGroup.Wait()
	if t.Failed() {
		return
	}

	// Publish everything that is left.
	forceSwitch(t, m)
	flush(t, m)
	requireViewTablesCount(t, m)

	if got := m.views.published().refs.Load(); got != 1 {
		t.Fatalf("published view refs = %d after all readers finished, want 1", got)
	}
	if flushes == 0 {
		t.Fatal("the flusher never ran")
	}
	if versions := env.manifestVersions(); len(versions) != 3 {
		t.Fatalf("Manifest versions on disk = %v, want the newest three", versions)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	want := make(map[types.Sequence]string, len(acknowledged))
	for key, sequence := range acknowledged {
		want[sequence] = key + "=value"
	}
	if len(want) != writers*writesPerWriter {
		t.Fatalf("%d acknowledged writes, want %d", len(want), writers*writesPerWriter)
	}
	requireWrites(t, recoveredWrites(t, env), want)
}

// checkViewIsComplete checks that the view holds every generation from 1 to
// its active one exactly once: as a published SSTable, a sealed Memtable or the
// active Memtable. A flush that published its SSTable but kept its Memtable, or
// dropped its Memtable before publishing, breaks this.
func checkViewIsComplete(view *ReadView) error {
	seen := map[types.GenerationID]int{}
	for _, table := range view.Tables() {
		seen[table.SourceWALSegmentID]++
	}
	for _, sealed := range view.Immutables() {
		seen[sealed.Generation()]++
	}
	active := view.Active().Generation()
	seen[active]++

	for id := types.GenerationID(1); id <= active; id++ {
		if seen[id] != 1 {
			return fmt.Errorf("generation %d appears %d times in a view with active generation %d", id, seen[id], active)
		}
	}
	if len(seen) != int(active) {
		return fmt.Errorf("view holds generations %v, want 1..%d", seen, active)
	}
	return nil
}

// visibleInView reports whether the write is visible to a reader of view: in
// a Memtable with the exact sequence, or covered by a published SSTable.
func visibleInView(view *ReadView, key string, sequence, readSequence types.Sequence) bool {
	if sequence > readSequence {
		return false
	}
	entry, found := view.GetFromMemtables([]byte(key), readSequence)
	if found {
		return entry.Sequence == sequence
	}
	for _, table := range view.Tables() {
		if table.MinSequence <= sequence && sequence <= table.MaxSequence {
			return true
		}
	}
	return false
}

// requireViewTablesCount checks that, after a final flush, the view holds no
// sealed Memtable: everything except the empty active one is in SSTables.
func requireViewTablesCount(t *testing.T, m *Manager) {
	t.Helper()

	view, _ := m.Acquire()
	defer view.Release()
	if len(view.Immutables()) != 0 || view.Active().Len() != 0 {
		t.Fatalf("after the final flush: %d sealed Memtables, %d active entries; want 0 and 0",
			len(view.Immutables()), view.Active().Len())
	}
	if err := checkViewIsComplete(view); err != nil {
		t.Fatal(err)
	}
}
