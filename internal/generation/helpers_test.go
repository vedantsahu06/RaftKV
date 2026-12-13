package generation

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vedantsahu06/raftkv/internal/dbdir"
	"github.com/vedantsahu06/raftkv/internal/filesystem"
	"github.com/vedantsahu06/raftkv/internal/kverr"
	"github.com/vedantsahu06/raftkv/internal/manifest"
	"github.com/vedantsahu06/raftkv/internal/memtable"
	"github.com/vedantsahu06/raftkv/internal/platform"
	"github.com/vedantsahu06/raftkv/internal/sstable"
	"github.com/vedantsahu06/raftkv/internal/types"
	"github.com/vedantsahu06/raftkv/internal/wal"
)

// testWaitTimeout only bounds waits that must finish; no test sleeps to make
// something happen.
const testWaitTimeout = 5 * time.Second

var errInjected = errors.New("injected failure")

// testFS wraps the real filesystem. It is safe for concurrent use because the
// WAL writer goroutine calls it too.
//
//   - failAt = N makes the Nth counted operation fail. Counting starts when
//     failAt is set. This simulates a crash or I/O error at that exact step.
//   - syncRelease, when set, makes every file Sync wait until it is closed.
//     Tests use it to keep a write in flight without sleeping.
type testFS struct {
	filesystem.FS

	mu           sync.Mutex
	failAt       int
	counted      []string
	injected     bool
	injectedPath string
	syncRelease  chan struct{}
	syncStarted  chan struct{}

	// failName and failPath, when set, make every operation with that name on
	// a path containing failPath fail. Tests use it to break one kind of file
	// (for example only Manifest renames) without counting steps.
	failName string
	failPath string
}

func (f *testFS) step(name, path string) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.failName == name && f.failPath != "" && strings.Contains(path, f.failPath) {
		return fmt.Errorf("%s %s: %w", name, path, errInjected)
	}
	if f.failAt == 0 {
		return nil
	}
	f.counted = append(f.counted, name)
	if len(f.counted) == f.failAt {
		f.injected = true
		f.injectedPath = path
		return fmt.Errorf("%s: %w", name, errInjected)
	}
	return nil
}

func (f *testFS) armFailure(failAt int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failAt = failAt
	f.counted = nil
	f.injected = false
	f.injectedPath = ""
}

// failedPath returns the path of the operation that failed because of
// armFailure.
func (f *testFS) failedPath() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.injectedPath
}

// failOn makes every operation called name on a path containing path fail,
// until clearFailOn is called.
func (f *testFS) failOn(name, path string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failName = name
	f.failPath = path
}

func (f *testFS) clearFailOn() {
	f.failOn("", "")
}

func (f *testFS) countedSteps() ([]string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.counted...), f.injected
}

// blockSyncs makes every following file Sync wait for the returned release
// channel to be closed.
func (f *testFS) blockSyncs() chan struct{} {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.syncRelease = make(chan struct{})
	f.syncStarted = make(chan struct{}, 100)
	return f.syncRelease
}

func (f *testFS) waitSyncStarted(t *testing.T) {
	t.Helper()

	f.mu.Lock()
	started := f.syncStarted
	f.mu.Unlock()
	select {
	case <-started:
	case <-time.After(testWaitTimeout):
		t.Fatal("timed out waiting for a WAL Sync to start")
	}
}

func (f *testFS) Stat(path string) (fs.FileInfo, error) {
	if err := f.step("stat", path); err != nil {
		return nil, err
	}
	return f.FS.Stat(path)
}

func (f *testFS) CreateExclusive(path string) (filesystem.File, error) {
	if err := f.step("create", path); err != nil {
		return nil, err
	}
	file, err := f.FS.CreateExclusive(path)
	if err != nil {
		return nil, err
	}
	return &testFile{File: file, fs: f, path: path}, nil
}

func (f *testFS) OpenFile(path string, flag int, perm fs.FileMode) (filesystem.File, error) {
	if err := f.step("openfile", path); err != nil {
		return nil, err
	}
	file, err := f.FS.OpenFile(path, flag, perm)
	if err != nil {
		return nil, err
	}
	return &testFile{File: file, fs: f, path: path}, nil
}

func (f *testFS) RenameNoReplace(oldpath, newpath string) error {
	if err := f.step("rename", newpath); err != nil {
		return err
	}
	return f.FS.RenameNoReplace(oldpath, newpath)
}

func (f *testFS) Remove(path string) error {
	if err := f.step("remove", path); err != nil {
		return err
	}
	return f.FS.Remove(path)
}

func (f *testFS) SyncDir(path string) error {
	if err := f.step("syncdir", path); err != nil {
		return err
	}
	return f.FS.SyncDir(path)
}

type testFile struct {
	filesystem.File
	fs   *testFS
	path string
}

func (f *testFile) Write(p []byte) (int, error) {
	if err := f.fs.step("file.write", f.path); err != nil {
		return 0, err
	}
	return f.File.Write(p)
}

func (f *testFile) Sync() error {
	if err := f.fs.step("file.sync", f.path); err != nil {
		return err
	}

	f.fs.mu.Lock()
	release := f.fs.syncRelease
	started := f.fs.syncStarted
	f.fs.mu.Unlock()
	if release != nil {
		select {
		case started <- struct{}{}:
		default:
		}
		<-release
	}
	return f.File.Sync()
}

func (f *testFile) Close() error {
	// Always close the real handle, so an injected failure cannot leak it.
	closeErr := f.File.Close()
	if err := f.fs.step("file.close", f.path); err != nil {
		return err
	}
	return closeErr
}

func (f *testFile) Seek(offset int64, whence int) (int64, error) {
	if err := f.fs.step("file.seek", f.path); err != nil {
		return 0, err
	}
	return f.File.Seek(offset, whence)
}

// testEnv is a real, initialized database directory.
type testEnv struct {
	t      *testing.T
	disk   filesystem.FS
	fs     *testFS
	layout dbdir.Layout
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()

	root := filepath.Join(t.TempDir(), "db")
	disk, err := platform.New(root)
	if err != nil {
		if errors.Is(err, kverr.ErrUnsupported) || errors.Is(err, kverr.ErrUnsupportedVolume) {
			t.Skipf("test environment is not supported: %v", err)
		}
		t.Fatalf("platform.New(%q): %v", root, err)
	}
	layout, err := dbdir.Initialize(disk, root)
	if err != nil {
		t.Fatalf("dbdir.Initialize(%q): %v", root, err)
	}
	return &testEnv{t: t, disk: disk, fs: &testFS{FS: disk}, layout: layout}
}

// config returns settings large enough that nothing switches unless a test
// lowers a limit.
func (e *testEnv) config() Config {
	return Config{
		WALDir:      e.layout.WAL,
		SSTableDir:  e.layout.SSTables,
		ManifestDir: e.layout.Manifest,
		SegmentSize: 1 << 30,
		Writer: wal.WriterConfig{
			QueueCapacity:       64,
			MaxBatchRecords:     32,
			BatchByteTarget:     1 << 20,
			GroupCommitInterval: 50 * time.Microsecond,
		},
		Memtable: memtable.Config{SwitchThreshold: 1 << 30, HardLimit: 1 << 31},
	}
}

// open starts a Manager on generation 1 of a new database and closes it when
// the test ends, so no file handle outlives the temporary directory.
func (e *testEnv) open(config Config) *Manager {
	e.t.Helper()

	m, err := Open(e.fs, config, 1, 0, emptyState(), 1, nil, nil)
	if err != nil {
		e.t.Fatalf("Open: %v", err)
	}
	e.t.Cleanup(func() { m.Close() })
	return m
}

// segments returns the published WAL segment IDs.
func (e *testEnv) segments() []types.SegmentID {
	e.t.Helper()

	ids, err := wal.ListSegments(e.disk, e.layout.WAL)
	if err != nil {
		e.t.Fatalf("ListSegments: %v", err)
	}
	return ids
}

// segmentRecords reads every record of one segment.
func (e *testEnv) segmentRecords(id types.SegmentID) []wal.Record {
	e.t.Helper()

	name, err := wal.SegmentFileName(id)
	if err != nil {
		e.t.Fatal(err)
	}
	contents, err := wal.ReadSegment(e.disk, filepath.Join(e.layout.WAL, name))
	if err != nil {
		e.t.Fatalf("ReadSegment(%d): %v", id, err)
	}
	if contents.IncompleteTail {
		e.t.Fatalf("segment %d has an incomplete tail", id)
	}
	return contents.Records
}

// requireSegmentSequences checks the exact sequences stored in each segment.
func (e *testEnv) requireSegmentSequences(want map[types.SegmentID][]types.Sequence) {
	e.t.Helper()

	ids := e.segments()
	if len(ids) != len(want) {
		e.t.Fatalf("segments = %v, want %d segments", ids, len(want))
	}
	for _, id := range ids {
		var got []types.Sequence
		for _, record := range e.segmentRecords(id) {
			got = append(got, record.Sequence)
		}
		if fmt.Sprint(got) != fmt.Sprint(want[id]) {
			e.t.Fatalf("segment %d holds sequences %v, want %v", id, got, want[id])
		}
	}
}

func put(t *testing.T, m *Manager, key, value string) types.Sequence {
	t.Helper()

	sequence, err := m.Write(context.Background(), types.EntryTypePut, []byte(key), []byte(value))
	if err != nil {
		t.Fatalf("Write(%q): %v", key, err)
	}
	return sequence
}

type writeOutcome struct {
	sequence types.Sequence
	err      error
}

func putAsync(m *Manager, key, value string) <-chan writeOutcome {
	result := make(chan writeOutcome, 1)
	go func() {
		sequence, err := m.Write(context.Background(), types.EntryTypePut, []byte(key), []byte(value))
		result <- writeOutcome{sequence: sequence, err: err}
	}()
	return result
}

func waitWrite(t *testing.T, result <-chan writeOutcome) writeOutcome {
	t.Helper()

	select {
	case outcome := <-result:
		return outcome
	case <-time.After(testWaitTimeout):
		t.Fatal("timed out waiting for Write")
		return writeOutcome{}
	}
}

// recordSize is the complete WAL record size of a Put.
func recordSize(key, value string) int64 {
	return int64(types.WALRecordOverhead + len(key) + len(value))
}

// reservationSize asks a throwaway Memtable how much one write reserves.
func reservationSize(t *testing.T, key, value string) int64 {
	t.Helper()

	probe, err := memtable.New(1, 0, memtable.Config{SwitchThreshold: 1 << 30, HardLimit: 1 << 31})
	if err != nil {
		t.Fatal(err)
	}
	reservation, err := probe.Reserve(len(key), len(value))
	if err != nil {
		t.Fatal(err)
	}
	return reservation.Size()
}

// emptyState is the Manifest state of a database whose first Manifest is not
// published yet.
func emptyState() manifest.Manifest {
	return manifest.Manifest{FormatVersion: manifest.FormatVersion, NextSSTableID: 1}
}

// publishedTestState is a valid published state with one SSTable covering
// sequences 1..flushed. It is only used where no file has to exist.
func publishedTestState(flushed types.Sequence) manifest.Manifest {
	return manifest.Manifest{
		FormatVersion:     manifest.FormatVersion,
		Version:           1,
		FlushedThroughSeq: flushed,
		NextSSTableID:     2,
		SSTables: []sstable.Metadata{{
			ID:                 1,
			Filename:           "sstable-000001.sst",
			FileSize:           100,
			SmallestKey:        []byte("a"),
			LargestKey:         []byte("z"),
			MinSequence:        1,
			MaxSequence:        flushed,
			SourceWALSegmentID: 1,
		}},
	}
}

// forceSwitch seals the active generation through the real switch code, as a
// trigger would. Tests use it to choose generation boundaries exactly.
func forceSwitch(t *testing.T, m *Manager) {
	t.Helper()

	m.gate <- struct{}{}
	err := m.switchLocked()
	m.unlockGate()
	if err != nil {
		t.Fatalf("switch: %v", err)
	}
}

// manifestVersions returns the final Manifest versions on disk.
func (e *testEnv) manifestVersions() []types.ManifestVersion {
	e.t.Helper()

	scan, err := manifest.ScanVersions(e.disk, e.layout.Manifest)
	if err != nil {
		e.t.Fatalf("ScanVersions: %v", err)
	}
	return scan.Final
}

func (e *testEnv) readManifest(version types.ManifestVersion) manifest.Manifest {
	e.t.Helper()

	state, err := manifest.ReadVersion(e.disk, e.layout.Manifest, version)
	if err != nil {
		e.t.Fatalf("ReadVersion(%d): %v", version, err)
	}
	return state
}

// sstableNames returns every file name in the SSTable directory.
func (e *testEnv) sstableNames() []string {
	e.t.Helper()

	entries, err := e.disk.ReadDir(e.layout.SSTables)
	if err != nil {
		e.t.Fatalf("ReadDir: %v", err)
	}
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

// tableEntries reads every entry of a published SSTable.
func (e *testEnv) tableEntries(table sstable.Metadata) []sstable.Entry {
	e.t.Helper()

	_, entries, err := sstable.ReadEntries(e.disk, filepath.Join(e.layout.SSTables, table.Filename))
	if err != nil {
		e.t.Fatalf("ReadEntries(%s): %v", table.Filename, err)
	}
	return entries
}

func (e *testEnv) walPath(id types.SegmentID) string {
	e.t.Helper()

	name, err := wal.SegmentFileName(id)
	if err != nil {
		e.t.Fatal(err)
	}
	return filepath.Join(e.layout.WAL, name)
}

func (e *testEnv) requireExists(path string) {
	e.t.Helper()

	if _, err := e.disk.Stat(path); err != nil {
		e.t.Fatalf("Stat(%q) = %v, want an existing file", path, err)
	}
}

func (e *testEnv) requireNotExist(path string) {
	e.t.Helper()

	if _, err := e.disk.Stat(path); !errors.Is(err, fs.ErrNotExist) {
		e.t.Fatalf("Stat(%q) = %v, want fs.ErrNotExist", path, err)
	}
}
