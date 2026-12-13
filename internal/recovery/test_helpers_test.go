package recovery

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/vedantsahu06/raftkv/internal/dbdir"
	"github.com/vedantsahu06/raftkv/internal/filesystem"
	"github.com/vedantsahu06/raftkv/internal/kverr"
	"github.com/vedantsahu06/raftkv/internal/manifest"
	"github.com/vedantsahu06/raftkv/internal/platform"
	"github.com/vedantsahu06/raftkv/internal/sstable"
	"github.com/vedantsahu06/raftkv/internal/types"
	"github.com/vedantsahu06/raftkv/internal/wal"
)

// testDB is a real database directory that tests fill with WAL segments,
// SSTables and Manifests written by the production encoders.
type testDB struct {
	t      *testing.T
	fsys   filesystem.FS
	layout dbdir.Layout
}

func newTestDB(t *testing.T) *testDB {
	t.Helper()

	root := filepath.Join(t.TempDir(), "db")
	fsys, err := platform.New(root)
	if err != nil {
		if errors.Is(err, kverr.ErrUnsupported) || errors.Is(err, kverr.ErrUnsupportedVolume) {
			t.Skipf("test environment is not supported: %v", err)
		}
		t.Fatalf("platform.New(%q): %v", root, err)
	}
	layout, err := dbdir.Initialize(fsys, root)
	if err != nil {
		t.Fatalf("dbdir.Initialize(%q): %v", root, err)
	}
	return &testDB{t: t, fsys: fsys, layout: layout}
}

func testKey(sequence types.Sequence) string {
	return fmt.Sprintf("key-%06d", sequence)
}

func testValue(sequence types.Sequence) string {
	return fmt.Sprintf("value-%d", sequence)
}

// segmentData returns a complete WAL segment holding count Put records that
// start at sequence first.
func segmentData(t *testing.T, id types.SegmentID, first types.Sequence, count int) []byte {
	t.Helper()

	data, err := wal.EncodeSegmentHeader(id)
	if err != nil {
		t.Fatalf("EncodeSegmentHeader(%d): %v", id, err)
	}
	for i := 0; i < count; i++ {
		sequence := first + types.Sequence(i)
		frame, err := wal.EncodeRecord(wal.Record{
			Type:     types.EntryTypePut,
			Sequence: sequence,
			Key:      []byte(testKey(sequence)),
			Value:    []byte(testValue(sequence)),
		})
		if err != nil {
			t.Fatalf("EncodeRecord(seq %d): %v", sequence, err)
		}
		data = append(data, frame...)
	}
	return data
}

func (db *testDB) segmentPath(id types.SegmentID) string {
	db.t.Helper()

	name, err := wal.SegmentFileName(id)
	if err != nil {
		db.t.Fatalf("SegmentFileName(%d): %v", id, err)
	}
	return filepath.Join(db.layout.WAL, name)
}

func (db *testDB) writeFile(path string, data []byte) {
	db.t.Helper()

	if err := os.WriteFile(path, data, 0o600); err != nil {
		db.t.Fatalf("WriteFile(%q): %v", path, err)
	}
}

// writeSegment writes a WAL segment with count records starting at first. A
// count of zero writes an empty segment.
func (db *testDB) writeSegment(id types.SegmentID, first types.Sequence, count int) {
	db.t.Helper()
	db.writeFile(db.segmentPath(id), segmentData(db.t, id, first, count))
}

// createSSTable creates a durable SSTable holding count Put entries starting at
// sequence first, built from WAL segment source.
func (db *testDB) createSSTable(id types.SSTableID, source types.SegmentID, first types.Sequence, count int) sstable.Metadata {
	db.t.Helper()

	next := 0
	iterator := func() (sstable.Entry, bool, error) {
		if next == count {
			return sstable.Entry{}, true, nil
		}
		sequence := first + types.Sequence(next)
		next++
		return sstable.Entry{
			Type:     types.EntryTypePut,
			Sequence: sequence,
			Key:      []byte(testKey(sequence)),
			Value:    []byte(testValue(sequence)),
		}, false, nil
	}

	metadata, err := sstable.Create(db.fsys, db.layout.SSTables, sstable.CreationOptions{ID: id, SourceWALSegmentID: source}, iterator)
	if err != nil {
		db.t.Fatalf("sstable.Create(%d): %v", id, err)
	}
	return metadata
}

func (db *testDB) sstablePath(table sstable.Metadata) string {
	return filepath.Join(db.layout.SSTables, table.Filename)
}

// publish durably publishes a Manifest listing tables. The watermark and the
// next SSTable ID are derived from the tables.
func (db *testDB) publish(tables ...sstable.Metadata) manifest.Manifest {
	db.t.Helper()

	state := manifest.Manifest{
		FormatVersion: manifest.FormatVersion,
		NextSSTableID: 1,
		SSTables:      tables,
	}
	for _, table := range tables {
		state.FlushedThroughSeq = max(state.FlushedThroughSeq, table.MaxSequence)
		state.NextSSTableID = max(state.NextSSTableID, table.ID+1)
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

// corruptFile flips one byte in the middle of path.
func (db *testDB) corruptFile(path string) {
	db.t.Helper()

	data, err := os.ReadFile(path)
	if err != nil {
		db.t.Fatalf("ReadFile(%q): %v", path, err)
	}
	data[len(data)/2] ^= 0xFF
	db.writeFile(path, data)
}

// snapshot returns the contents of every file under the database root, keyed
// by path relative to the root.
func (db *testDB) snapshot() map[string][]byte {
	db.t.Helper()

	files := make(map[string][]byte)
	err := filepath.WalkDir(db.layout.Root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		relative, err := filepath.Rel(db.layout.Root, path)
		if err != nil {
			return err
		}
		files[relative] = data
		return nil
	})
	if err != nil {
		db.t.Fatalf("snapshot %q: %v", db.layout.Root, err)
	}
	return files
}

func (db *testDB) requireUnchanged(before map[string][]byte) {
	db.t.Helper()

	after := db.snapshot()
	if len(after) != len(before) {
		db.t.Fatalf("file count changed from %d to %d", len(before), len(after))
	}
	for path, data := range before {
		if !bytes.Equal(after[path], data) {
			db.t.Fatalf("file %q changed", path)
		}
	}
}

// requireRecoverFails runs Recover, requires an error matching target and
// requires that no database file changed.
func (db *testDB) requireRecoverFails(target error) {
	db.t.Helper()

	before := db.snapshot()
	_, err := Recover(db.fsys, db.layout)
	if !errors.Is(err, target) {
		db.t.Fatalf("Recover error = %v, want %v", err, target)
	}
	db.requireUnchanged(before)
}

func requireSequences(t *testing.T, generation Generation, first types.Sequence, count int) {
	t.Helper()

	if len(generation.Records) != count {
		t.Fatalf("generation %d has %d records, want %d", generation.SegmentID, len(generation.Records), count)
	}
	for i, record := range generation.Records {
		sequence := first + types.Sequence(i)
		if record.Sequence != sequence || string(record.Key) != testKey(sequence) || string(record.Value) != testValue(sequence) {
			t.Fatalf("generation %d record %d = {seq %d key %q value %q}, want {seq %d key %q value %q}",
				generation.SegmentID, i, record.Sequence, record.Key, record.Value, sequence, testKey(sequence), testValue(sequence))
		}
	}
}

func requireIDs(t *testing.T, name string, got, want []types.SegmentID) {
	t.Helper()

	if !slices.Equal(got, want) {
		t.Fatalf("%s = %v, want %v", name, got, want)
	}
}

func segmentIDs(segments []wal.SegmentInfo) []types.SegmentID {
	var ids []types.SegmentID
	for _, segment := range segments {
		ids = append(ids, segment.ID)
	}
	return ids
}
