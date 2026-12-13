package recovery

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/vedantsahu06/raftkv/internal/manifest"
	"github.com/vedantsahu06/raftkv/internal/types"
	"github.com/vedantsahu06/raftkv/internal/wal"
)

// TestRecoverFlushedUnflushedAndEmpty covers the normal mix: segment 1 is
// flushed into an SSTable, segment 2 still needs replay and segment 3 is an
// empty generation.
func TestRecoverFlushedUnflushedAndEmpty(t *testing.T) {
	db := newTestDB(t)
	db.writeSegment(1, 1, 3)
	db.writeSegment(2, 4, 2)
	db.writeSegment(3, 0, 0)
	table := db.createSSTable(1, 1, 1, 3)
	published := db.publish(table)

	result, err := Recover(db.fsys, db.layout)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}

	if result.Manifest.Version != published.Version {
		t.Fatalf("selected Manifest version %d, want %d", result.Manifest.Version, published.Version)
	}
	requireIDs(t, "FlushedSegments", segmentIDs(result.FlushedSegments), []types.SegmentID{1})
	requireIDs(t, "EmptySegments", result.EmptySegments, []types.SegmentID{3})
	if len(result.Generations) != 1 || result.Generations[0].SegmentID != 2 {
		t.Fatalf("Generations = %+v, want one generation for segment 2", result.Generations)
	}
	requireSequences(t, result.Generations[0], 4, 2)

	if result.NextSequence != 6 {
		t.Fatalf("NextSequence = %d, want 6", result.NextSequence)
	}
	if result.NextSegmentID != 4 {
		t.Fatalf("NextSegmentID = %d, want 4", result.NextSegmentID)
	}
	if result.NextSSTableID != 2 {
		t.Fatalf("NextSSTableID = %d, want 2", result.NextSSTableID)
	}
	if result.TruncatedSegment != 0 {
		t.Fatalf("TruncatedSegment = %d, want 0", result.TruncatedSegment)
	}
}

// TestRecoverSeveralUnflushedGenerations checks that each unflushed segment
// stays its own generation, in segment order, with records in sequence order.
func TestRecoverSeveralUnflushedGenerations(t *testing.T) {
	db := newTestDB(t)
	db.writeSegment(1, 1, 2)
	db.writeSegment(2, 3, 3)
	db.publish()

	result, err := Recover(db.fsys, db.layout)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if len(result.Generations) != 2 {
		t.Fatalf("got %d generations, want 2", len(result.Generations))
	}
	if result.Generations[0].SegmentID != 1 || result.Generations[1].SegmentID != 2 {
		t.Fatalf("generation segments = %d, %d; want 1, 2", result.Generations[0].SegmentID, result.Generations[1].SegmentID)
	}
	requireSequences(t, result.Generations[0], 1, 2)
	requireSequences(t, result.Generations[1], 3, 3)
	if result.NextSequence != 6 {
		t.Fatalf("NextSequence = %d, want 6", result.NextSequence)
	}
}

// TestRecoverNextSequenceUsesWatermark checks D-033 when every WAL segment
// has been deleted after flushing: sequence numbering continues after the
// watermark instead of restarting at 1.
func TestRecoverNextSequenceUsesWatermark(t *testing.T) {
	db := newTestDB(t)
	// Generations 1..4 stayed empty, so their segments are kept; generation 5
	// was flushed and its segment deleted.
	for id := types.SegmentID(1); id <= 4; id++ {
		db.writeSegment(id, 0, 0)
	}
	table := db.createSSTable(1, 5, 1, 4)
	db.publish(table)

	result, err := Recover(db.fsys, db.layout)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if result.NextSequence != 5 {
		t.Fatalf("NextSequence = %d, want 5", result.NextSequence)
	}
	// Segment 5 is gone, but the published SSTable still records generation 5.
	// The new segment must not reuse that generation ID.
	if result.NextSegmentID != 6 {
		t.Fatalf("NextSegmentID = %d, want 6", result.NextSegmentID)
	}
	if len(result.Generations) != 0 {
		t.Fatalf("Generations = %+v, want none", result.Generations)
	}
}

// TestRecoverMissingFlushedSegmentIsAllowed: a segment whose data is already
// published may have been deleted.
func TestRecoverMissingFlushedSegmentIsAllowed(t *testing.T) {
	db := newTestDB(t)
	table := db.createSSTable(1, 1, 1, 3)
	db.publish(table)
	db.writeSegment(2, 4, 2)

	result, err := Recover(db.fsys, db.layout)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if len(result.FlushedSegments) != 0 {
		t.Fatalf("FlushedSegments = %v, want none", result.FlushedSegments)
	}
	if len(result.Generations) != 1 || result.Generations[0].SegmentID != 2 {
		t.Fatalf("Generations = %+v, want segment 2", result.Generations)
	}
	requireSequences(t, result.Generations[0], 4, 2)
}

// TestRecoverMissingFlushedSegmentBeforeEmptySegment: a segment that was
// deleted after its flush is explained by its published SSTable, even when
// only an empty segment follows it.
func TestRecoverMissingFlushedSegmentBeforeEmptySegment(t *testing.T) {
	db := newTestDB(t)
	db.publish(db.createSSTable(1, 1, 1, 3))
	db.writeSegment(2, 0, 0)

	result, err := Recover(db.fsys, db.layout)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if len(result.Generations) != 0 || len(result.FlushedSegments) != 0 || result.NextSequence != 4 {
		t.Fatalf("Generations %+v, FlushedSegments %+v, NextSequence %d; want none, none and 4",
			result.Generations, result.FlushedSegments, result.NextSequence)
	}
	requireIDs(t, "EmptySegments", result.EmptySegments, []types.SegmentID{2})
}

// TestRecoverTemporarySegmentExplainsItsID: a crash during segment creation
// leaves a temporary file. Its ID was used, so the next segment skips it, but
// it never held an acknowledged write and is not a missing segment.
func TestRecoverTemporarySegmentExplainsItsID(t *testing.T) {
	db := newTestDB(t)
	db.publish()
	db.writeSegment(1, 1, 2)
	db.writeFile(filepath.Join(db.layout.WAL, "wal-00000000000000000002.wal.tmp"), []byte("partial"))
	db.writeSegment(3, 0, 0) // created by the restart after the crash

	result, err := Recover(db.fsys, db.layout)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if len(result.Generations) != 1 || result.Generations[0].SegmentID != 1 || result.NextSegmentID != 4 {
		t.Fatalf("Generations %+v, NextSegmentID %d; want segment 1 and 4", result.Generations, result.NextSegmentID)
	}
}

func TestRecoverNextSSTableIDCountsOrphanFiles(t *testing.T) {
	db := newTestDB(t)
	db.writeSegment(1, 1, 2)
	db.publish()
	// A flush that created an SSTable but never published it leaves an
	// orphan. Its ID stays consumed.
	db.createSSTable(4, 1, 1, 2)

	result, err := Recover(db.fsys, db.layout)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if result.NextSSTableID != 5 {
		t.Fatalf("NextSSTableID = %d, want 5", result.NextSSTableID)
	}
	// The orphan is not adopted: segment 1 is still unflushed.
	if len(result.Generations) != 1 || result.Generations[0].SegmentID != 1 {
		t.Fatalf("Generations = %+v, want segment 1", result.Generations)
	}
}

// TestRecoverFallsBackFromCorruptSSTable: the newest Manifest references a
// corrupt SSTable, so recovery uses the older Manifest and replays the
// segment from the WAL instead.
func TestRecoverFallsBackFromCorruptSSTable(t *testing.T) {
	db := newTestDB(t)
	db.writeSegment(1, 1, 3)
	older := db.publish()
	table := db.createSSTable(1, 1, 1, 3)
	db.publish(table)
	db.corruptFile(db.sstablePath(table))

	result, err := Recover(db.fsys, db.layout)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if result.Manifest.Version != older.Version {
		t.Fatalf("selected Manifest version %d, want fallback version %d", result.Manifest.Version, older.Version)
	}
	if len(result.Generations) != 1 || result.Generations[0].SegmentID != 1 {
		t.Fatalf("Generations = %+v, want segment 1 replayed", result.Generations)
	}
	requireSequences(t, result.Generations[0], 1, 3)
	// The corrupt file still consumes its ID.
	if result.NextSSTableID != 2 {
		t.Fatalf("NextSSTableID = %d, want 2", result.NextSSTableID)
	}
}

func TestRecoverFallsBackFromCorruptManifest(t *testing.T) {
	db := newTestDB(t)
	db.writeSegment(1, 1, 3)
	table := db.createSSTable(1, 1, 1, 3)
	older := db.publish(table)
	newest := db.publish(table)

	name, err := manifest.FileName(newest.Version)
	if err != nil {
		t.Fatal(err)
	}
	db.corruptFile(filepath.Join(db.layout.Manifest, name))

	result, err := Recover(db.fsys, db.layout)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if result.Manifest.Version != older.Version {
		t.Fatalf("selected Manifest version %d, want %d", result.Manifest.Version, older.Version)
	}
}

func TestRecoverTruncatesIncompleteTailOfNewestSegment(t *testing.T) {
	db := newTestDB(t)
	db.publish()
	db.writeSegment(1, 1, 2)
	complete := segmentData(db.t, 2, 3, 2)
	cut := segmentData(db.t, 2, 3, 3)[:len(complete)+7]
	db.writeFile(db.segmentPath(2), cut)

	result, err := Recover(db.fsys, db.layout)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if result.TruncatedSegment != 2 {
		t.Fatalf("TruncatedSegment = %d, want 2", result.TruncatedSegment)
	}
	got, err := os.ReadFile(db.segmentPath(2))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, complete) {
		t.Fatalf("segment 2 has %d bytes after recovery, want the %d-byte complete prefix", len(got), len(complete))
	}
	// The complete records before the cut are kept, not discarded.
	if len(result.Generations) != 2 {
		t.Fatalf("got %d generations, want 2", len(result.Generations))
	}
	requireSequences(t, result.Generations[1], 3, 2)
	if result.NextSequence != 5 {
		t.Fatalf("NextSequence = %d, want 5", result.NextSequence)
	}
}

// TestRecoverFailsWithoutModifyingFiles covers every fatal condition. Each case
// must fail with the expected error and leave every file byte-for-byte intact,
// including an incomplete tail that would have been truncated on success.
func TestRecoverFailsWithoutModifyingFiles(t *testing.T) {
	tests := []struct {
		name   string
		setup  func(db *testDB)
		target error
	}{
		{
			// Reconstruction also fails: the only final SSTable is corrupt.
			name: "every Manifest unusable",
			setup: func(db *testDB) {
				db.writeSegment(1, 1, 3)
				table := db.createSSTable(1, 1, 1, 3)
				db.publish(table)
				db.corruptFile(db.sstablePath(table))
			},
			target: manifest.ErrNoValidManifest,
		},
		{
			name: "missing unflushed segment",
			setup: func(db *testDB) {
				db.publish()
				db.writeSegment(1, 1, 2)
				db.writeSegment(3, 5, 2) // segment 2 with sequences 3..4 is missing
			},
			target: ErrInconsistent,
		},
		{
			// The edge case: no later record shows a sequence gap, because
			// only an empty segment follows the missing one.
			name: "missing unflushed segment followed by an empty segment",
			setup: func(db *testDB) {
				db.publish()
				db.writeSegment(2, 0, 0) // segment 1 held unflushed records
			},
			target: ErrInconsistent,
		},
		{
			// Sequences 1..3 are published from segment 1, but the missing
			// segment 2 is not covered by any SSTable.
			name: "missing segment beyond the published range",
			setup: func(db *testDB) {
				db.writeSegment(1, 1, 3)
				db.publish(db.createSSTable(1, 1, 1, 3))
				db.writeSegment(3, 0, 0)
			},
			target: ErrInconsistent,
		},
		{
			// The only SSTable names segment 2, so nothing explains the
			// missing segment 1.
			name: "missing segment whose SSTable names another segment",
			setup: func(db *testDB) {
				db.writeSegment(2, 1, 3)
				db.publish(db.createSSTable(1, 2, 1, 3))
			},
			target: ErrInconsistent,
		},
		{
			name: "first unflushed segment does not continue the watermark",
			setup: func(db *testDB) {
				table := db.createSSTable(1, 1, 1, 3)
				db.publish(table)
				db.writeSegment(2, 6, 2)
			},
			target: ErrInconsistent,
		},
		{
			name: "segment straddles the watermark",
			setup: func(db *testDB) {
				db.writeSegment(1, 1, 5)
				table := db.createSSTable(1, 1, 1, 3)
				db.publish(table)
			},
			target: ErrInconsistent,
		},
		{
			name: "flushed segment disagrees with its SSTable",
			setup: func(db *testDB) {
				db.writeSegment(1, 1, 2)
				db.writeSegment(2, 3, 1)
				table := db.createSSTable(1, 1, 1, 3)
				db.publish(table)
			},
			target: ErrInconsistent,
		},
		{
			name: "flushed segment's minimum disagrees with its SSTable",
			setup: func(db *testDB) {
				db.writeSegment(1, 2, 2) // sequences 2..3; the SSTable has 1..3
				db.publish(db.createSSTable(1, 1, 1, 3))
			},
			target: ErrInconsistent,
		},
		{
			name: "flushed segment has no SSTable",
			setup: func(db *testDB) {
				db.writeSegment(1, 1, 3)
				table := db.createSSTable(1, 2, 1, 3)
				db.publish(table)
			},
			target: ErrInconsistent,
		},
		{
			name: "SSTable claims an empty segment",
			setup: func(db *testDB) {
				db.writeSegment(1, 0, 0)
				table := db.createSSTable(1, 1, 1, 3)
				db.publish(table)
			},
			target: ErrInconsistent,
		},
		{
			name: "segments overlap",
			setup: func(db *testDB) {
				db.publish()
				db.writeSegment(1, 1, 3)
				db.writeSegment(2, 3, 2)
			},
			target: ErrInconsistent,
		},
		{
			name: "incomplete tail in an older segment",
			setup: func(db *testDB) {
				db.publish()
				complete := segmentData(db.t, 1, 1, 2)
				db.writeFile(db.segmentPath(1), segmentData(db.t, 1, 1, 3)[:len(complete)+5])
				db.writeSegment(2, 3, 2)
			},
			target: wal.ErrCorrupt,
		},
		{
			name: "corrupt record in the newest segment",
			setup: func(db *testDB) {
				db.publish()
				data := segmentData(db.t, 1, 1, 3)
				data[len(data)-1] ^= 0xFF
				db.writeFile(db.segmentPath(1), data)
			},
			target: wal.ErrCorrupt,
		},
		{
			// The newest segment has a tail that would be truncated on
			// success. A later check fails, so the tail must stay.
			name: "tail is kept when another check fails",
			setup: func(db *testDB) {
				table := db.createSSTable(1, 1, 1, 3)
				db.publish(table)
				complete := segmentData(db.t, 2, 9, 1)
				db.writeFile(db.segmentPath(2), segmentData(db.t, 2, 9, 2)[:len(complete)+5])
			},
			target: ErrInconsistent,
		},
		{
			name: "malformed WAL name",
			setup: func(db *testDB) {
				db.publish()
				db.writeFile(filepath.Join(db.layout.WAL, "wal-7.wal"), []byte("x"))
			},
			target: wal.ErrCorrupt,
		},
		{
			name: "malformed Manifest name",
			setup: func(db *testDB) {
				db.publish()
				db.writeFile(filepath.Join(db.layout.Manifest, "MANIFEST-1"), []byte("x"))
			},
			target: ErrInconsistent,
		},
		{
			name: "malformed SSTable name",
			setup: func(db *testDB) {
				db.publish()
				db.writeFile(filepath.Join(db.layout.SSTables, "sstable-1.sst"), []byte("x"))
			},
			target: ErrInconsistent,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db := newTestDB(t)
			tt.setup(db)
			db.requireRecoverFails(tt.target)
		})
	}
}
