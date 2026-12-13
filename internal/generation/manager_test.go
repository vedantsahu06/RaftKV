package generation

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/vedantsahu06/raftkv/internal/kverr"
	"github.com/vedantsahu06/raftkv/internal/manifest"
	"github.com/vedantsahu06/raftkv/internal/memtable"
	"github.com/vedantsahu06/raftkv/internal/sstable"
	"github.com/vedantsahu06/raftkv/internal/types"
)

// requireView checks which generations the published view contains.
func requireView(t *testing.T, m *Manager, wantActive types.GenerationID, wantImmutables ...types.GenerationID) {
	t.Helper()

	view, _ := m.Acquire()
	defer view.Release()

	if got := view.Active().Generation(); got != wantActive {
		t.Fatalf("active generation = %d, want %d", got, wantActive)
	}
	var got []types.GenerationID
	for _, table := range view.Immutables() {
		got = append(got, table.Generation())
	}
	if len(got) != len(wantImmutables) {
		t.Fatalf("immutable generations = %v, want %v", got, wantImmutables)
	}
	for i := range got {
		if got[i] != wantImmutables[i] {
			t.Fatalf("immutable generations = %v, want %v", got, wantImmutables)
		}
	}
}

// TestOpenContinuesSequenceAndDoesNotSwitch: startup and shutdown alone never
// switch, and the new generation continues the global sequence.
func TestOpenContinuesSequenceAndDoesNotSwitch(t *testing.T) {
	env := newTestEnv(t)
	state := manifest.Manifest{
		FormatVersion:     manifest.FormatVersion,
		Version:           7,
		FlushedThroughSeq: 41,
		NextSSTableID:     5,
		SSTables: []sstable.Metadata{{
			ID:                 4,
			Filename:           "sstable-000004.sst",
			FileSize:           100,
			SmallestKey:        []byte("a"),
			LargestKey:         []byte("z"),
			MinSequence:        1,
			MaxSequence:        41,
			SourceWALSegmentID: 2,
		}},
	}

	m, err := Open(env.fs, env.config(), 3, 41, state, 5, nil, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	state.SSTables[0].ID = 99 // Open must have kept its own copy

	view, readSequence := m.Acquire()
	if readSequence != 41 || view.Active().Generation() != 3 || len(view.Immutables()) != 0 {
		t.Fatalf("initial view: read sequence %d, generation %d, %d immutables; want 41, 3, 0",
			readSequence, view.Active().Generation(), len(view.Immutables()))
	}
	if len(view.Tables()) != 1 || view.Tables()[0].ID != 4 {
		t.Fatalf("initial view tables = %+v, want one table with ID 4", view.Tables())
	}
	view.Release()

	if sequence := put(t, m, "k", "v"); sequence != 42 {
		t.Fatalf("first sequence = %d, want 42", sequence)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	env.requireSegmentSequences(map[types.SegmentID][]types.Sequence{3: {42}})
}

func TestOpenAndCloseLeaveOneEmptySegment(t *testing.T) {
	env := newTestEnv(t)
	m := env.open(env.config())
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	env.requireSegmentSequences(map[types.SegmentID][]types.Sequence{1: nil})
}

func TestOpenRejectsInvalidSettings(t *testing.T) {
	env := newTestEnv(t)

	tiny := env.config()
	tiny.SegmentSize = types.WALSegmentHeaderSize + types.WALRecordOverhead // no room for a key
	if _, err := Open(env.fs, tiny, 1, 0, emptyState(), 1, nil, nil); !errors.Is(err, kverr.ErrInvalidArgument) {
		t.Fatalf("Open with a tiny segment = %v, want ErrInvalidArgument", err)
	}

	badMemtable := env.config()
	badMemtable.Memtable.SwitchThreshold = badMemtable.Memtable.HardLimit
	if _, err := Open(env.fs, badMemtable, 1, 0, emptyState(), 1, nil, nil); !errors.Is(err, kverr.ErrInvalidArgument) {
		t.Fatalf("Open with a bad Memtable config = %v, want ErrInvalidArgument", err)
	}

	if _, err := Open(nil, env.config(), 1, 0, emptyState(), 1, nil, nil); !errors.Is(err, kverr.ErrInvalidArgument) {
		t.Fatalf("Open with nil filesystem = %v, want ErrInvalidArgument", err)
	}

	noManifestDir := env.config()
	noManifestDir.ManifestDir = ""
	if _, err := Open(env.fs, noManifestDir, 1, 0, emptyState(), 1, nil, nil); !errors.Is(err, kverr.ErrInvalidArgument) {
		t.Fatalf("Open without a Manifest directory = %v, want ErrInvalidArgument", err)
	}

	badStates := []struct {
		name          string
		state         manifest.Manifest
		lastSequence  types.Sequence
		nextSSTableID types.SSTableID
	}{
		{"unpublished state with a watermark", manifest.Manifest{FormatVersion: manifest.FormatVersion, FlushedThroughSeq: 3, NextSSTableID: 1}, 3, 1},
		{"zero NextSSTableID", manifest.Manifest{FormatVersion: manifest.FormatVersion}, 0, 1},
		{"wrong format version", manifest.Manifest{FormatVersion: 2, NextSSTableID: 1}, 0, 1},
		{"invalid published state", manifest.Manifest{FormatVersion: manifest.FormatVersion, Version: 1, FlushedThroughSeq: 5, NextSSTableID: 1}, 5, 1},
		{"next SSTable ID below the Manifest", manifest.Manifest{FormatVersion: manifest.FormatVersion, NextSSTableID: 4}, 0, 3},
		{"last sequence below the watermark", publishedTestState(10), 9, 2},
	}
	for _, test := range badStates {
		if _, err := Open(env.fs, env.config(), 1, test.lastSequence, test.state, test.nextSSTableID, nil, nil); !errors.Is(err, kverr.ErrInvalidArgument) {
			t.Fatalf("Open with %s = %v, want ErrInvalidArgument", test.name, err)
		}
	}

	// Rejected settings must not leave a segment behind.
	if ids := env.segments(); len(ids) != 0 {
		t.Fatalf("segments after rejected Open = %v, want none", ids)
	}
}

func TestWriteRejectsInvalidMutationsWithoutSwitching(t *testing.T) {
	env := newTestEnv(t)
	m := env.open(env.config())
	maxValue, _ := types.MaxValueSizeForKey(1)

	tests := []struct {
		name      string
		entryType types.EntryType
		key       []byte
		value     []byte
	}{
		{"unknown type", 9, []byte("k"), nil},
		{"delete with value", types.EntryTypeDelete, []byte("k"), []byte("v")},
		{"empty key", types.EntryTypePut, nil, nil},
		{"key too long", types.EntryTypePut, make([]byte, types.MaxKeySize+1), nil},
		{"value too long", types.EntryTypePut, []byte("k"), make([]byte, maxValue+1)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := m.Write(context.Background(), tt.entryType, tt.key, tt.value); !errors.Is(err, kverr.ErrInvalidArgument) {
				t.Fatalf("Write = %v, want ErrInvalidArgument", err)
			}
		})
	}
	//lint:ignore SA1012 testing the nil-context check
	if _, err := m.Write(nil, types.EntryTypePut, []byte("k"), nil); !errors.Is(err, kverr.ErrInvalidArgument) {
		t.Fatalf("Write(nil ctx) = %v, want ErrInvalidArgument", err)
	}

	// Rejected writes consume no sequence and cause no switch.
	if sequence := put(t, m, "k", "v"); sequence != 1 {
		t.Fatalf("first accepted sequence = %d, want 1", sequence)
	}
	requireView(t, m, 1)
}

// TestSegmentLimitTrigger: a record that exactly fills the segment stays; the
// next record that would exceed the limit goes to a new segment.
func TestSegmentLimitTrigger(t *testing.T) {
	env := newTestEnv(t)
	config := env.config()
	config.SegmentSize = types.WALSegmentHeaderSize + 3*recordSize("k1", "0123456789")
	m := env.open(config)

	for _, key := range []string{"k1", "k2", "k3"} {
		put(t, m, key, "0123456789")
	}
	requireView(t, m, 1) // exactly full, no switch yet

	if sequence := put(t, m, "k4", "0123456789"); sequence != 4 {
		t.Fatalf("triggering write sequence = %d, want 4", sequence)
	}
	requireView(t, m, 2, 1)

	view, readSequence := m.Acquire()
	defer view.Release()
	if _, err := view.Immutables()[0].NewIterator(); err != nil {
		t.Fatalf("old Memtable is not sealed: %v", err)
	}
	for _, key := range []string{"k1", "k4"} {
		if _, found := view.GetFromMemtables([]byte(key), readSequence); !found {
			t.Fatalf("%s is not visible after the switch", key)
		}
	}

	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	env.requireSegmentSequences(map[types.SegmentID][]types.Sequence{1: {1, 2, 3}, 2: {4}})
}

// TestRecordThatCannotFitAnySegmentIsRejected: no switch is attempted for a
// record larger than an empty segment, but a record that exactly fills an
// empty segment is admitted into a new one.
func TestRecordThatCannotFitAnySegmentIsRejected(t *testing.T) {
	env := newTestEnv(t)
	config := env.config()
	config.SegmentSize = types.WALSegmentHeaderSize + 100
	m := env.open(config)

	put(t, m, "a", "1")
	fill := strings.Repeat("v", 100-types.WALRecordOverhead-1)
	put(t, m, "b", fill) // exactly 100 bytes: needs the new, empty segment
	requireView(t, m, 2, 1)

	_, err := m.Write(context.Background(), types.EntryTypePut, []byte("c"), []byte(fill+"x"))
	if !errors.Is(err, ErrRecordTooLarge) {
		t.Fatalf("oversized record = %v, want ErrRecordTooLarge", err)
	}
	requireView(t, m, 2, 1)

	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	env.requireSegmentSequences(map[types.SegmentID][]types.Sequence{1: {1}, 2: {2}})
}

// TestMemtableThresholdTrigger: the write whose projection reaches the
// threshold is admitted into the new generation.
func TestMemtableThresholdTrigger(t *testing.T) {
	env := newTestEnv(t)
	size := reservationSize(t, "k1", "v")
	threshold := 2*size + 1
	config := env.config()
	config.Memtable = memtable.Config{SwitchThreshold: threshold, HardLimit: 10 * size}
	m := env.open(config)

	// An applied entry accounts for at most its reservation, so one entry
	// plus the second write's reservation stays below 2*size + 1.
	put(t, m, "k1", "v")
	put(t, m, "k2", "v")
	requireView(t, m, 1)

	// The third write's projection must reach the threshold.
	view, _ := m.Acquire()
	actual, reserved := view.Active().Usage()
	view.Release()
	if actual+reserved+size < threshold {
		t.Fatalf("test setup: projection %d does not reach threshold %d", actual+reserved+size, threshold)
	}
	put(t, m, "k3", "v")
	requireView(t, m, 2, 1)

	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	env.requireSegmentSequences(map[types.SegmentID][]types.Sequence{1: {1, 2}, 2: {3}})
}

// TestSingleLargeWrite: a large write into an empty Memtable stays there (an
// empty Memtable never triggers), and a large write that crosses the
// threshold of a non-empty Memtable goes to the new generation.
func TestSingleLargeWrite(t *testing.T) {
	env := newTestEnv(t)
	large := strings.Repeat("v", 4096)
	size := reservationSize(t, "big", large)
	config := env.config()
	config.Memtable = memtable.Config{SwitchThreshold: size - 1, HardLimit: 2 * size}
	m := env.open(config)

	put(t, m, "big", large)
	requireView(t, m, 1)

	put(t, m, "big", large) // crosses the threshold of a non-empty Memtable
	requireView(t, m, 2, 1)

	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	env.requireSegmentSequences(map[types.SegmentID][]types.Sequence{1: {1}, 2: {2}})
}

func TestWriteLargerThanMemtableHardLimitIsRejectedWithoutSwitch(t *testing.T) {
	env := newTestEnv(t)
	large := strings.Repeat("v", 4096)
	size := reservationSize(t, "big", large)
	config := env.config()
	config.Memtable = memtable.Config{SwitchThreshold: size - 2, HardLimit: size - 1}
	m := env.open(config)

	put(t, m, "small", "v")
	if _, err := m.Write(context.Background(), types.EntryTypePut, []byte("big"), []byte(large)); !errors.Is(err, memtable.ErrTooLarge) {
		t.Fatalf("Write = %v, want memtable.ErrTooLarge", err)
	}
	requireView(t, m, 1)
}

// TestWritesWaitAtClosedGate: while a switch waits for an admitted write, new
// writes wait outside the generation and are admitted into the new one.
func TestWritesWaitAtClosedGate(t *testing.T) {
	env := newTestEnv(t)
	config := env.config()
	// "a" fills segment 1 completely; "b" and "c" fit together in segment 2.
	config.SegmentSize = types.WALSegmentHeaderSize + 2*recordSize("b", "1")
	m := env.open(config)
	fill := strings.Repeat("x", int(2*recordSize("b", "1")-recordSize("a", "")))

	release := env.fs.blockSyncs()
	first := putAsync(m, "a", fill)
	env.fs.waitSyncStarted(t) // "a" is admitted and stuck in its WAL Sync

	second := putAsync(m, "b", "1")
	third := putAsync(m, "c", "1")

	// Neither can finish: whichever reaches the gate first starts a switch
	// that waits for "a", and the other waits at the gate.
	select {
	case outcome := <-second:
		t.Fatalf("b finished while the gate was closed: %+v", outcome)
	case outcome := <-third:
		t.Fatalf("c finished while the gate was closed: %+v", outcome)
	default:
	}

	close(release)
	if outcome := waitWrite(t, first); outcome.err != nil || outcome.sequence != 1 {
		t.Fatalf("a = %+v, want sequence 1", outcome)
	}
	for _, result := range []<-chan writeOutcome{second, third} {
		if outcome := waitWrite(t, result); outcome.err != nil {
			t.Fatalf("write after the switch: %v", outcome.err)
		}
	}
	requireView(t, m, 2, 1)

	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	env.requireSegmentSequences(map[types.SegmentID][]types.Sequence{1: {1}, 2: {2, 3}})
}

// TestWriteWaitingAtGateCanBeCancelled: a cancelled write gives up at the gate
// and consumes no sequence.
func TestWriteWaitingAtGateCanBeCancelled(t *testing.T) {
	env := newTestEnv(t)
	m := env.open(env.config())

	m.gate <- struct{}{} // close the gate, as a switch would
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		_, err := m.Write(ctx, types.EntryTypePut, []byte("k"), []byte("v"))
		result <- err
	}()
	cancel()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("Write = %v, want context.Canceled", err)
	}
	<-m.gate

	if sequence := put(t, m, "k", "v"); sequence != 1 {
		t.Fatalf("sequence after cancelled write = %d, want 1", sequence)
	}
}

// TestWALFailureIsFailStop: after a WAL write failure nothing more is admitted
// and Close reports the failure.
func TestWALFailureIsFailStop(t *testing.T) {
	env := newTestEnv(t)
	m := env.open(env.config())
	put(t, m, "a", "1")

	env.fs.armFailure(1) // the next filesystem operation is the batch write
	if _, err := m.Write(context.Background(), types.EntryTypePut, []byte("b"), []byte("2")); !errors.Is(err, kverr.ErrFailed) {
		t.Fatalf("Write during WAL failure = %v, want ErrFailed", err)
	}
	env.fs.armFailure(0)

	if _, err := m.Write(context.Background(), types.EntryTypePut, []byte("c"), []byte("3")); !errors.Is(err, kverr.ErrFailed) {
		t.Fatalf("Write after failure = %v, want ErrFailed", err)
	}
	if err := m.Close(); !errors.Is(err, kverr.ErrFailed) {
		t.Fatalf("Close = %v, want ErrFailed", err)
	}

	// The acknowledged write is still readable through the published view.
	view, readSequence := m.Acquire()
	defer view.Release()
	if _, found := view.GetFromMemtables([]byte("a"), readSequence); !found {
		t.Fatal("acknowledged write is missing after the failure")
	}
}

func TestCloseRejectsLaterWritesAndRepeats(t *testing.T) {
	env := newTestEnv(t)
	m := env.open(env.config())
	put(t, m, "a", "1")

	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, err := m.Write(context.Background(), types.EntryTypePut, []byte("b"), []byte("2")); !errors.Is(err, kverr.ErrClosed) {
		t.Fatalf("Write after Close = %v, want ErrClosed", err)
	}
	env.requireSegmentSequences(map[types.SegmentID][]types.Sequence{1: {1}})
}

// TestOldViewIsIsolatedFromNewGeneration: a reader that acquired before a
// switch keeps the old view; writes into the new generation are invisible to
// it, while a new reader sees both generations.
func TestOldViewIsIsolatedFromNewGeneration(t *testing.T) {
	env := newTestEnv(t)
	config := env.config()
	// Segment 1 holds exactly the first two records.
	config.SegmentSize = types.WALSegmentHeaderSize + recordSize("k", "1") + recordSize("only-old", "2")
	m := env.open(config)

	put(t, m, "k", "1")
	put(t, m, "only-old", "2")
	oldView, oldSequence := m.Acquire()

	put(t, m, "k", "3") // switches to generation 2
	put(t, m, "only-new", "4")

	if oldView.Active().Generation() != 1 || len(oldView.Immutables()) != 0 {
		t.Fatal("the reader's captured view changed")
	}
	if entry, found := oldView.GetFromMemtables([]byte("k"), oldSequence); !found || string(entry.Value) != "1" {
		t.Fatalf("old reader sees k = %q, want 1", entry.Value)
	}
	if _, found := oldView.GetFromMemtables([]byte("only-new"), oldSequence); found {
		t.Fatal("old reader sees a write from the new generation")
	}
	if isReclaimed(oldView) {
		t.Fatal("old view reclaimed while its reader holds it")
	}
	oldView.Release()
	if !isReclaimed(oldView) {
		t.Fatal("old view not reclaimed after its reader released it")
	}

	newView, newSequence := m.Acquire()
	defer newView.Release()
	if newSequence != 4 {
		t.Fatalf("new read sequence = %d, want 4", newSequence)
	}
	for key, want := range map[string]string{"k": "3", "only-old": "2", "only-new": "4"} {
		entry, found := newView.GetFromMemtables([]byte(key), newSequence)
		if !found || string(entry.Value) != want {
			t.Fatalf("new reader sees %s = %q (found %v), want %q", key, entry.Value, found, want)
		}
	}
}
