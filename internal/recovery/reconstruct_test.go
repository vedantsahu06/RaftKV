package recovery

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/vedantsahu06/raftkv/internal/manifest"
	"github.com/vedantsahu06/raftkv/internal/types"
	"github.com/vedantsahu06/raftkv/internal/wal"
)

// requireReconstructed runs Recover, requires a reconstructed result and then
// runs Recover a second time. The second run must select the published
// Manifest normally and reach the same state, which proves the reconstructed
// Manifest was durably written and is itself valid.
func requireReconstructed(t *testing.T, db *testDB) Result {
	t.Helper()

	result, err := Recover(db.fsys, db.layout)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if !result.Reconstructed {
		t.Fatal("Reconstructed = false, want true")
	}

	again, err := Recover(db.fsys, db.layout)
	if err != nil {
		t.Fatalf("second Recover: %v", err)
	}
	if again.Reconstructed {
		t.Fatal("second Recover reconstructed again; want it to select the published Manifest")
	}
	if again.Manifest.Version != result.Manifest.Version {
		t.Fatalf("second Recover selected version %d, want reconstructed version %d", again.Manifest.Version, result.Manifest.Version)
	}
	if again.NextSequence != result.NextSequence || len(again.Generations) != len(result.Generations) {
		t.Fatalf("second Recover state differs: next sequence %d vs %d, generations %d vs %d",
			again.NextSequence, result.NextSequence, len(again.Generations), len(result.Generations))
	}
	return result
}

// TestReconstructWALOnly is the common case of a database that never
// flushed: there is no Manifest at all, and the WAL starts at sequence 1.
func TestReconstructWALOnly(t *testing.T) {
	db := newTestDB(t)
	db.writeSegment(1, 1, 2)
	db.writeSegment(2, 3, 2)

	result := requireReconstructed(t, db)

	if result.Manifest.Version != 1 || result.Manifest.FlushedThroughSeq != 0 || len(result.Manifest.SSTables) != 0 {
		t.Fatalf("Manifest = %+v, want version 1, watermark 0, no SSTables", result.Manifest)
	}
	if len(result.Generations) != 2 {
		t.Fatalf("got %d generations, want 2", len(result.Generations))
	}
	requireSequences(t, result.Generations[0], 1, 2)
	requireSequences(t, result.Generations[1], 3, 2)
	if result.NextSequence != 5 {
		t.Fatalf("NextSequence = %d, want 5", result.NextSequence)
	}
}

// TestReconstructAdoptsProvenSSTables: SSTables whose source WAL proves their
// contents are adopted, and replay continues after them.
func TestReconstructAdoptsProvenSSTables(t *testing.T) {
	db := newTestDB(t)
	db.writeSegment(1, 1, 2)
	db.writeSegment(2, 3, 2)
	db.writeSegment(3, 5, 3)
	first := db.createSSTable(1, 1, 1, 2)
	second := db.createSSTable(2, 2, 3, 2)

	result := requireReconstructed(t, db)

	if result.Manifest.FlushedThroughSeq != 4 {
		t.Fatalf("watermark = %d, want 4", result.Manifest.FlushedThroughSeq)
	}
	if len(result.Manifest.SSTables) != 2 || !result.Manifest.SSTables[0].Equal(first) || !result.Manifest.SSTables[1].Equal(second) {
		t.Fatalf("Manifest SSTables = %+v, want SSTables 1 and 2", result.Manifest.SSTables)
	}
	requireIDs(t, "FlushedSegments", segmentIDs(result.FlushedSegments), []types.SegmentID{1, 2})
	if len(result.Generations) != 1 || result.Generations[0].SegmentID != 3 {
		t.Fatalf("Generations = %+v, want segment 3", result.Generations)
	}
	requireSequences(t, result.Generations[0], 5, 3)
	if result.NextSSTableID != 3 || result.NextSequence != 8 {
		t.Fatalf("NextSSTableID = %d, NextSequence = %d; want 3, 8", result.NextSSTableID, result.NextSequence)
	}
}

// TestReconstructAfterCorruptManifest: the only Manifest is corrupt. The
// reconstructed Manifest must use a new, higher version and never overwrite
// the corrupt file.
func TestReconstructAfterCorruptManifest(t *testing.T) {
	db := newTestDB(t)
	db.writeSegment(1, 1, 3)
	table := db.createSSTable(1, 1, 1, 3)
	broken := db.publish(table)
	name, err := manifest.FileName(broken.Version)
	if err != nil {
		t.Fatal(err)
	}
	brokenPath := filepath.Join(db.layout.Manifest, name)
	db.corruptFile(brokenPath)
	brokenBytes := readFile(t, brokenPath)

	result := requireReconstructed(t, db)

	if result.Manifest.Version <= broken.Version {
		t.Fatalf("reconstructed version %d, want greater than %d", result.Manifest.Version, broken.Version)
	}
	if !bytes.Equal(readFile(t, brokenPath), brokenBytes) {
		t.Fatal("reconstruction changed the corrupt Manifest file")
	}
	requireIDs(t, "FlushedSegments", segmentIDs(result.FlushedSegments), []types.SegmentID{1})
}

func readFile(t *testing.T, path string) []byte {
	t.Helper()

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile(%q): %v", path, err)
	}
	return data
}

// TestReconstructIgnoresTemporarySSTable: a temporary file is never adopted,
// but its ID stays consumed.
func TestReconstructIgnoresTemporarySSTable(t *testing.T) {
	db := newTestDB(t)
	db.writeSegment(1, 1, 2)
	db.writeFile(filepath.Join(db.layout.SSTables, "sstable-000009.sst.tmp"), []byte("partial"))

	result := requireReconstructed(t, db)

	if len(result.Manifest.SSTables) != 0 {
		t.Fatalf("Manifest SSTables = %+v, want none", result.Manifest.SSTables)
	}
	if result.NextSSTableID != 10 {
		t.Fatalf("NextSSTableID = %d, want 10", result.NextSSTableID)
	}
}

func TestReconstructEmptyDatabase(t *testing.T) {
	db := newTestDB(t)

	result := requireReconstructed(t, db)

	if result.NextSequence != 1 || result.NextSegmentID != 1 || result.NextSSTableID != 1 {
		t.Fatalf("next sequence/segment/SSTable = %d/%d/%d, want 1/1/1", result.NextSequence, result.NextSegmentID, result.NextSSTableID)
	}
}

// writeSegmentWithValue writes a one-record segment whose value differs from
// what createSSTable would store for the same sequence.
func (db *testDB) writeSegmentWithValue(id types.SegmentID, sequence types.Sequence, value string) {
	db.t.Helper()

	data, err := wal.EncodeSegmentHeader(id)
	if err != nil {
		db.t.Fatal(err)
	}
	frame, err := wal.EncodeRecord(wal.Record{Type: types.EntryTypePut, Sequence: sequence, Key: []byte(testKey(sequence)), Value: []byte(value)})
	if err != nil {
		db.t.Fatal(err)
	}
	db.writeFile(db.segmentPath(id), append(data, frame...))
}

// TestReconstructFailsWithoutModifyingFiles covers every case where the files
// do not prove a complete state. Each must fail and change nothing: no
// Manifest is published and no WAL tail is truncated.
func TestReconstructFailsWithoutModifyingFiles(t *testing.T) {
	tests := []struct {
		name  string
		setup func(db *testDB)
	}{
		{
			name: "source WAL segment missing",
			setup: func(db *testDB) {
				db.createSSTable(1, 1, 1, 3)
				db.writeSegment(2, 4, 2)
			},
		},
		{
			name: "SSTable has more entries than its source segment",
			setup: func(db *testDB) {
				db.writeSegment(1, 1, 2)
				db.createSSTable(1, 1, 1, 3)
			},
		},
		{
			name: "SSTable value differs from its source segment",
			setup: func(db *testDB) {
				db.writeSegmentWithValue(1, 1, "different")
				db.createSSTable(1, 1, 1, 1)
			},
		},
		{
			name: "two SSTables claim one generation",
			setup: func(db *testDB) {
				db.writeSegment(1, 1, 3)
				db.createSSTable(1, 1, 1, 3)
				db.createSSTable(2, 1, 1, 3)
			},
		},
		{
			name: "invalid orphan SSTable",
			setup: func(db *testDB) {
				db.writeSegment(1, 1, 3)
				table := db.createSSTable(1, 1, 1, 3)
				db.corruptFile(db.sstablePath(table))
			},
		},
		{
			name: "SSTables leave a sequence gap",
			setup: func(db *testDB) {
				db.writeSegment(1, 1, 3)
				db.writeSegment(2, 5, 2)
				db.createSSTable(1, 1, 1, 3)
				db.createSSTable(2, 2, 5, 2)
			},
		},
		{
			name: "SSTables do not start at sequence 1",
			setup: func(db *testDB) {
				db.writeSegment(2, 4, 2)
				db.createSSTable(1, 2, 4, 2)
			},
		},
		{
			name: "WAL alone does not start at sequence 1",
			setup: func(db *testDB) {
				db.writeSegment(3, 5, 2)
			},
		},
		{
			name: "source segment ends with an incomplete record",
			setup: func(db *testDB) {
				complete := segmentData(db.t, 1, 1, 2)
				db.writeFile(db.segmentPath(1), segmentData(db.t, 1, 1, 3)[:len(complete)+5])
				db.createSSTable(1, 1, 1, 2)
			},
		},
		{
			// Reconstruction itself succeeds, but the newest segment does not
			// continue the adopted watermark. Its tail must not be truncated
			// and no Manifest may be published.
			name: "replay does not continue the reconstructed watermark",
			setup: func(db *testDB) {
				db.writeSegment(1, 1, 3)
				db.createSSTable(1, 1, 1, 3)
				complete := segmentData(db.t, 2, 9, 1)
				db.writeFile(db.segmentPath(2), segmentData(db.t, 2, 9, 2)[:len(complete)+5])
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db := newTestDB(t)
			tt.setup(db)
			db.requireRecoverFails(ErrInconsistent)
		})
	}
}

// TestReconstructFailureReportsBothCauses: the error explains that no
// Manifest was usable and why reconstruction failed.
func TestReconstructFailureReportsBothCauses(t *testing.T) {
	db := newTestDB(t)
	db.createSSTable(1, 1, 1, 3)

	_, err := Recover(db.fsys, db.layout)
	if !errors.Is(err, manifest.ErrNoValidManifest) || !errors.Is(err, ErrInconsistent) {
		t.Fatalf("Recover error = %v, want both ErrNoValidManifest and ErrInconsistent", err)
	}
}
