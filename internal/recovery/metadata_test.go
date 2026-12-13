package recovery

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/vedantsahu06/raftkv/internal/filesystem"
	"github.com/vedantsahu06/raftkv/internal/manifest"
	"github.com/vedantsahu06/raftkv/internal/sstable"
	"github.com/vedantsahu06/raftkv/internal/types"
	"github.com/vedantsahu06/raftkv/internal/wal"
)

// publishWithNext publishes a Manifest listing tables with an explicit
// NextSSTableID.
func (db *testDB) publishWithNext(next types.SSTableID, tables ...sstable.Metadata) manifest.Manifest {
	db.t.Helper()

	state := manifest.Manifest{FormatVersion: manifest.FormatVersion, NextSSTableID: next, SSTables: tables}
	for _, table := range tables {
		state.FlushedThroughSeq = max(state.FlushedThroughSeq, table.MaxSequence)
	}
	publisher, err := manifest.NewPublisher(db.fsys, db.layout.Manifest)
	if err != nil {
		db.t.Fatalf("NewPublisher: %v", err)
	}
	published, err := publisher.Publish(state)
	if err != nil {
		db.t.Fatalf("Publish: %v", err)
	}
	return published
}

func (db *testDB) manifestPath(version types.ManifestVersion) string {
	db.t.Helper()

	name, err := manifest.FileName(version)
	if err != nil {
		db.t.Fatal(err)
	}
	return filepath.Join(db.layout.Manifest, name)
}

func (db *testDB) removeFile(path string) {
	db.t.Helper()

	if err := os.Remove(path); err != nil {
		db.t.Fatalf("Remove(%q): %v", path, err)
	}
}

func recoverOrFail(t *testing.T, db *testDB) Result {
	t.Helper()

	result, err := Recover(db.fsys, db.layout)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	return result
}

// TestRecoverRebuildsSegmentMetadata: the sequence range of every non-empty
// segment is rebuilt from its records, and every recovered segment is sealed.
// An empty segment gets no range, so it can never be deleted.
func TestRecoverRebuildsSegmentMetadata(t *testing.T) {
	db := newTestDB(t)
	db.writeSegment(1, 1, 3)
	db.writeSegment(2, 4, 2)
	db.writeSegment(3, 0, 0)
	db.publish(db.createSSTable(1, 1, 1, 3))

	result := recoverOrFail(t, db)

	wantFlushed := []wal.SegmentInfo{{ID: 1, MinSequence: 1, MaxSequence: 3, Sealed: true}}
	if len(result.FlushedSegments) != 1 || result.FlushedSegments[0] != wantFlushed[0] {
		t.Fatalf("FlushedSegments = %+v, want %+v", result.FlushedSegments, wantFlushed)
	}
	wantGeneration := wal.SegmentInfo{ID: 2, MinSequence: 4, MaxSequence: 5, Sealed: true}
	if len(result.Generations) != 1 || result.Generations[0].Segment != wantGeneration {
		t.Fatalf("Generations = %+v, want one with segment %+v", result.Generations, wantGeneration)
	}
	requireIDs(t, "EmptySegments", result.EmptySegments, []types.SegmentID{3})
}

// TestRecoverPendingDeletionFollowsSelectedManifest: a segment is a pending
// deletion only when the selected Manifest publishes its data. When recovery
// falls back to an older Manifest, the segment must be replayed instead.
func TestRecoverPendingDeletionFollowsSelectedManifest(t *testing.T) {
	db := newTestDB(t)
	db.writeSegment(1, 1, 3)
	db.publish()
	table := db.createSSTable(1, 1, 1, 3)
	db.publish(table)
	db.removeFile(db.sstablePath(table)) // the newest Manifest is now unusable

	result := recoverOrFail(t, db)

	if len(result.FlushedSegments) != 0 {
		t.Fatalf("FlushedSegments = %+v, want none: the selected Manifest publishes nothing", result.FlushedSegments)
	}
	if len(result.Generations) != 1 || result.Generations[0].SegmentID != 1 {
		t.Fatalf("Generations = %+v, want segment 1 replayed", result.Generations)
	}
}

// TestRecoverNextSSTableIDSurvivesMissingSSTable is the example of the
// decision: SSTable 2 was allocated and published, then its file went
// missing. The highest remaining file is 1, but ID 2 must not be reused.
func TestRecoverNextSSTableIDSurvivesMissingSSTable(t *testing.T) {
	db := newTestDB(t)
	db.writeSegment(1, 1, 3)
	db.writeSegment(2, 4, 2)
	first := db.createSSTable(1, 1, 1, 3)
	db.publish(first)
	second := db.createSSTable(2, 2, 4, 2)
	db.publish(first, second)
	db.removeFile(db.sstablePath(second))

	result := recoverOrFail(t, db)

	if result.Manifest.Version != 1 {
		t.Fatalf("selected Manifest version %d, want the fallback version 1", result.Manifest.Version)
	}
	if result.NextSSTableID != 3 {
		t.Fatalf("NextSSTableID = %d, want 3: ID 2 was consumed by Manifest version 2", result.NextSSTableID)
	}
}

// TestRecoverTrustsHighWaterOfUnusableManifest: a Manifest whose SSTable is
// missing cannot be selected, but its valid bytes still raise the high-water
// mark.
func TestRecoverTrustsHighWaterOfUnusableManifest(t *testing.T) {
	db := newTestDB(t)
	db.writeSegment(1, 1, 3)
	db.writeSegment(2, 4, 2)
	first := db.createSSTable(1, 1, 1, 3)
	db.publish(first)
	second := db.createSSTable(2, 2, 4, 2)
	db.publishWithNext(9, first, second)
	db.removeFile(db.sstablePath(second))

	result := recoverOrFail(t, db)

	if result.Manifest.Version != 1 || result.NextSSTableID != 9 {
		t.Fatalf("selected version %d, NextSSTableID %d; want version 1 and ID 9", result.Manifest.Version, result.NextSSTableID)
	}
}

// TestRecoverIgnoresCorruptManifestHighWater: a corrupt Manifest proves
// nothing, so its counter is not used.
func TestRecoverIgnoresCorruptManifestHighWater(t *testing.T) {
	db := newTestDB(t)
	db.writeSegment(1, 1, 3)
	table := db.createSSTable(1, 1, 1, 3)
	db.publish(table)
	corrupt := db.publishWithNext(9, table)
	db.corruptFile(db.manifestPath(corrupt.Version))

	result := recoverOrFail(t, db)

	if result.Manifest.Version != 1 || result.NextSSTableID != 2 {
		t.Fatalf("selected version %d, NextSSTableID %d; want version 1 and ID 2", result.Manifest.Version, result.NextSSTableID)
	}
}

// TestRecoverNextSSTableIDCountsTemporaryFiles: a temporary file left by a
// failed creation consumes its ID.
func TestRecoverNextSSTableIDCountsTemporaryFiles(t *testing.T) {
	db := newTestDB(t)
	db.writeSegment(1, 1, 2)
	db.publish()
	db.writeFile(filepath.Join(db.layout.SSTables, "sstable-000007.sst.tmp"), []byte("partial"))

	result := recoverOrFail(t, db)

	if result.NextSSTableID != 8 {
		t.Fatalf("NextSSTableID = %d, want 8", result.NextSSTableID)
	}
}

// TestRecoverReconstructedManifestKeepsHighWater: when every Manifest is
// unusable and the state is reconstructed, the published reconstruction
// carries the trusted high-water mark, so falling back to it later cannot
// reuse an ID either.
func TestRecoverReconstructedManifestKeepsHighWater(t *testing.T) {
	db := newTestDB(t)
	db.writeSegment(1, 1, 3)
	db.writeSegment(2, 4, 2)
	first := db.createSSTable(1, 1, 1, 3)
	second := db.createSSTable(2, 2, 4, 2)
	db.publishWithNext(9, first, second) // the only Manifest
	db.removeFile(db.sstablePath(second))

	result := recoverOrFail(t, db)

	if !result.Reconstructed {
		t.Fatal("Recover did not reconstruct, but no Manifest is usable")
	}
	if result.NextSSTableID != 9 || result.Manifest.NextSSTableID != 9 {
		t.Fatalf("NextSSTableID = %d, reconstructed Manifest NextSSTableID = %d; want 9 and 9",
			result.NextSSTableID, result.Manifest.NextSSTableID)
	}
}

// openFailFS fails Open for one path, like an unreadable file.
type openFailFS struct {
	filesystem.FS
	path string
}

var errUnreadable = errors.New("injected read failure")

func (f *openFailFS) Open(path string) (filesystem.File, error) {
	if strings.EqualFold(filepath.Clean(path), filepath.Clean(f.path)) {
		return nil, errUnreadable
	}
	return f.FS.Open(path)
}

// TestRecoverFailsWhenHighWaterCannotBeProven: an older Manifest that cannot
// be read might hold the highest counter. Recovery fails instead of guessing,
// and changes no file.
func TestRecoverFailsWhenHighWaterCannotBeProven(t *testing.T) {
	db := newTestDB(t)
	db.writeSegment(1, 1, 3)
	db.publish()
	db.publish(db.createSSTable(1, 1, 1, 3))
	before := db.snapshot()

	// Version 2 is selected without reading version 1; only the high-water
	// scan reads it.
	unreadable := &openFailFS{FS: db.fsys, path: db.manifestPath(1)}
	_, err := Recover(unreadable, db.layout)
	if !errors.Is(err, errUnreadable) {
		t.Fatalf("Recover = %v, want the read failure", err)
	}
	db.requireUnchanged(before)
}
