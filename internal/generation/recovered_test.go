package generation

import (
	"errors"
	"testing"

	"github.com/vedantsahu06/raftkv/internal/kverr"
	"github.com/vedantsahu06/raftkv/internal/recovery"
	"github.com/vedantsahu06/raftkv/internal/types"
	"github.com/vedantsahu06/raftkv/internal/wal"
)

func requireFlushToken(t *testing.T, m *Manager, want bool) {
	t.Helper()

	select {
	case <-m.FlushNeeded():
		if !want {
			t.Fatal("FlushNeeded holds a token, want none")
		}
	default:
		if want {
			t.Fatal("FlushNeeded holds no token, want one")
		}
	}
}

// crashWithUnflushedGenerations writes into generations 1 and 2, seals both,
// and stops without flushing. Recovery then finds two unflushed generations.
func crashWithUnflushedGenerations(t *testing.T, env *testEnv) recovery.Result {
	t.Helper()

	m := env.open(env.config())
	put(t, m, "a", "1")
	put(t, m, "b", "2")
	forceSwitch(t, m)
	put(t, m, "a", "3")
	forceSwitch(t, m)
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	result, err := recovery.Recover(env.disk, env.layout)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if len(result.Generations) != 2 {
		t.Fatalf("recovered %d generations, want 2", len(result.Generations))
	}
	return result
}

func openRecovered(t *testing.T, env *testEnv, result recovery.Result) *Manager {
	t.Helper()

	m, err := Open(env.fs, env.config(), result.NextSegmentID, result.NextSequence-1, result.Manifest, result.NextSSTableID, result.FlushedSegments, result.Generations)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { m.Close() })
	return m
}

// TestOpenRebuildsRecoveredGenerations: unflushed generations come back as
// sealed, readable Memtables, a flush is requested, and the flush publishes
// them in order.
func TestOpenRebuildsRecoveredGenerations(t *testing.T) {
	env := newTestEnv(t)
	result := crashWithUnflushedGenerations(t, env)
	m := openRecovered(t, env, result)

	view, readSequence := m.Acquire()
	if readSequence != 3 || len(view.Immutables()) != 2 {
		t.Fatalf("read sequence %d with %d sealed Memtables; want 3 and 2", readSequence, len(view.Immutables()))
	}
	// Newest first, so the overwrite in generation 2 wins.
	if entry, found := view.GetFromMemtables([]byte("a"), readSequence); !found || string(entry.Value) != "3" {
		t.Fatalf("a = %q, %v; want 3", entry.Value, found)
	}
	if entry, found := view.GetFromMemtables([]byte("b"), readSequence); !found || string(entry.Value) != "2" {
		t.Fatalf("b = %q, %v; want 2", entry.Value, found)
	}
	view.Release()

	requireFlushToken(t, m, true)
	flush(t, m)

	// Recovery published an empty version 1; the flush published 2 and 3.
	requireVersions(t, env, 1, 2, 3)
	state := env.readManifest(3)
	if len(state.SSTables) != 2 || state.SSTables[0].SourceWALSegmentID != 1 || state.SSTables[1].SourceWALSegmentID != 2 || state.FlushedThroughSeq != 3 {
		t.Fatalf("Manifest = %+v, want generations 1 and 2 published in order through sequence 3", state)
	}
	// New writes continue after the recovered sequences.
	if sequence := put(t, m, "c", "4"); sequence != 4 {
		t.Fatalf("next write got sequence %d, want 4", sequence)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	requireWrites(t, recoveredWrites(t, env), map[types.Sequence]string{1: "a=1", 2: "b=2", 3: "a=3", 4: "c=4"})
}

func TestOpenRejectsInvalidRecoveredGenerations(t *testing.T) {
	tests := []struct {
		name   string
		change func(result *recovery.Result)
	}{
		{"segment metadata of another generation", func(r *recovery.Result) { r.Generations[0].Segment.ID = 2 }},
		{"not sealed", func(r *recovery.Result) { r.Generations[0].Segment.Sealed = false }},
		{"range differs from the records", func(r *recovery.Result) { r.Generations[1].Segment.MaxSequence++ }},
		{"out of order", func(r *recovery.Result) {
			r.Generations[0], r.Generations[1] = r.Generations[1], r.Generations[0]
		}},
		{"gap after the watermark", func(r *recovery.Result) { r.Generations = r.Generations[1:] }},
		{"last sequence differs", func(r *recovery.Result) { r.NextSequence++ }},
		{"not older than the active segment", func(r *recovery.Result) { r.NextSegmentID = 2 }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			env := newTestEnv(t)
			result := crashWithUnflushedGenerations(t, env)
			before := env.segments()
			test.change(&result)

			_, err := Open(env.fs, env.config(), result.NextSegmentID, result.NextSequence-1, result.Manifest, result.NextSSTableID, result.FlushedSegments, result.Generations)
			if !errors.Is(err, kverr.ErrInvalidArgument) {
				t.Fatalf("Open = %v, want ErrInvalidArgument", err)
			}
			if after := env.segments(); len(after) != len(before) {
				t.Fatalf("segments %v after a rejected Open, want %v", after, before)
			}
		})
	}
}

// TestFlushNeededAfterSwitch: a switch leaves one token, however many
// switches happen before the flush, and never blocks.
func TestFlushNeededAfterSwitch(t *testing.T) {
	env := newTestEnv(t)
	m := env.open(env.config())
	requireFlushToken(t, m, false)

	put(t, m, "a", "1")
	forceSwitch(t, m)
	put(t, m, "b", "2")
	forceSwitch(t, m)
	requireFlushToken(t, m, true)
	requireFlushToken(t, m, false)
}

func TestFailureReportsFailStop(t *testing.T) {
	env := newTestEnv(t)
	m := env.open(env.config())
	if err := m.Failure(); err != nil {
		t.Fatalf("Failure() of a working Manager = %v", err)
	}

	env.fs.failOn("file.sync", "wal-")
	if _, err := m.Write(t.Context(), types.EntryTypePut, []byte("k"), []byte("v")); !errors.Is(err, kverr.ErrFailed) {
		t.Fatalf("Write = %v, want ErrFailed", err)
	}
	env.fs.clearFailOn()
	if err := m.Failure(); !errors.Is(err, kverr.ErrFailed) {
		t.Fatalf("Failure() = %v, want ErrFailed", err)
	}
}

// A recovered generation has no live segment, only its metadata.
func TestRecoveredSegmentInfo(t *testing.T) {
	info := wal.SegmentInfo{ID: 3, MinSequence: 5, MaxSequence: 9, Sealed: true}
	gen := &generation{id: 3, recoveredSegment: info}
	if gen.segmentInfo() != info {
		t.Fatalf("segmentInfo() = %+v, want %+v", gen.segmentInfo(), info)
	}
}
