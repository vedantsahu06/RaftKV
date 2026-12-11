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
