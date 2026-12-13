package raftkv

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vedantsahu06/raftkv/internal/dbdir"
	"github.com/vedantsahu06/raftkv/internal/filesystem"
	"github.com/vedantsahu06/raftkv/internal/platform"
	"github.com/vedantsahu06/raftkv/internal/types"
)

// smallConfig uses tiny WAL segments, so a few writes switch generations and
// produce flushes.
func smallConfig(dir string) Config {
	cfg := DefaultConfig(dir)
	cfg.WAL.SegmentSize = 400
	cfg.WAL.GroupCommitInterval = 50 * time.Microsecond
	return cfg
}

func openEngine(t *testing.T, cfg Config) *Engine {
	t.Helper()

	engine, err := Open(cfg)
	if err != nil {
		if errors.Is(err, ErrUnsupported) || errors.Is(err, ErrUnsupportedVolume) {
			t.Skipf("test environment is not supported: %v", err)
		}
		t.Fatalf("Open() = %v", err)
	}
	return engine
}

func mustPut(t *testing.T, engine *Engine, key, value string) {
	t.Helper()
	if err := engine.Put(context.Background(), []byte(key), []byte(value)); err != nil {
		t.Fatalf("Put(%s) = %v", key, err)
	}
}

func mustDelete(t *testing.T, engine *Engine, key string) {
	t.Helper()
	if err := engine.Delete(context.Background(), []byte(key)); err != nil {
		t.Fatalf("Delete(%s) = %v", key, err)
	}
}

// requireValue checks Get(key). An empty want means "not found".
func requireValue(t *testing.T, engine *Engine, key, want string) {
	t.Helper()

	value, err := engine.Get(context.Background(), []byte(key))
	if want == "" {
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("Get(%s) = %q, %v; want ErrNotFound", key, value, err)
		}
		return
	}
	if err != nil || string(value) != want {
		t.Fatalf("Get(%s) = %q, %v; want %q", key, value, err, want)
	}
}

func requireAll(t *testing.T, engine *Engine, expected map[string]string) {
	t.Helper()
	for key, want := range expected {
		requireValue(t, engine, key, want)
	}
}

// flushNow runs a flush directly, so a test knows it finished. It is
// serialized with the background flushes by the Manager.
func flushNow(t *testing.T, engine *Engine) {
	t.Helper()
	if err := engine.manager.Flush(); err != nil {
		t.Fatalf("Flush() = %v", err)
	}
}

// viewShape returns the number of sealed Memtables and SSTables a read sees,
// and its read sequence.
func viewShape(engine *Engine) (sealed, tables int, readSequence types.Sequence) {
	view, readSequence := engine.manager.Acquire()
	defer view.Release()
	return len(view.Immutables()), len(view.Tables()), readSequence
}

func TestPutGetDelete(t *testing.T) {
	engine := openTestEngine(t)

	requireValue(t, engine, "a", "")
	mustPut(t, engine, "a", "1")
	requireValue(t, engine, "a", "1")
	mustPut(t, engine, "a", "2")
	requireValue(t, engine, "a", "2")
	mustPut(t, engine, "empty", "")
	if value, err := engine.Get(context.Background(), []byte("empty")); err != nil || len(value) != 0 {
		t.Fatalf("Get(empty) = %q, %v; want an empty value", value, err)
	}
	mustDelete(t, engine, "a")
	requireValue(t, engine, "a", "")
	mustDelete(t, engine, "never-written")

	// The returned value belongs to the caller.
	mustPut(t, engine, "b", "value")
	value, _ := engine.Get(context.Background(), []byte("b"))
	value[0] = 'X'
	requireValue(t, engine, "b", "value")
}

// TestGetReadsThroughAllLayers: the newest version wins across the active
// Memtable, sealed Memtables and several SSTables, and a tombstone hides
// older versions in SSTables.
func TestGetReadsThroughAllLayers(t *testing.T) {
	engine := openEngine(t, smallConfig(filepath.Join(t.TempDir(), "db")))
	t.Cleanup(func() { engine.Close(context.Background()) })

	mustPut(t, engine, "k", "old")
	mustPut(t, engine, "gone", "old")
	mustPut(t, engine, "stays", "old")
	for i := range 10 {
		mustPut(t, engine, fmt.Sprintf("filler-%d", i), strings.Repeat("x", 30))
	}
	flushNow(t, engine)
	mustPut(t, engine, "k", "new")
	for i := range 10 {
		mustPut(t, engine, fmt.Sprintf("filler-%d", i), strings.Repeat("y", 30))
	}
	flushNow(t, engine)
	if _, tables, _ := viewShape(engine); tables < 2 {
		t.Fatalf("%d SSTables, want at least 2", tables)
	}

	requireValue(t, engine, "k", "new")     // newer SSTable wins
	requireValue(t, engine, "stays", "old") // only in the oldest SSTable
	requireValue(t, engine, "filler-3", strings.Repeat("y", 30))
	mustDelete(t, engine, "gone") // tombstone in a Memtable
	requireValue(t, engine, "gone", "")
	mustPut(t, engine, "stays", "memtable") // Memtable wins over SSTables
	requireValue(t, engine, "stays", "memtable")
	requireValue(t, engine, "missing", "")
}

// TestReopenRecoversEverything: after Close, a new Engine finds every
// acknowledged write, whether it was in an SSTable, a sealed Memtable or the
// active Memtable, and continues the sequence numbering.
func TestReopenRecoversEverything(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	engine := openEngine(t, smallConfig(dir))

	expected := map[string]string{}
	for round := range 3 {
		for i := range 15 {
			key := fmt.Sprintf("key-%02d", i)
			value := fmt.Sprintf("round-%d", round)
			mustPut(t, engine, key, value)
			expected[key] = value
		}
		if round == 0 {
			flushNow(t, engine) // part of the data reaches SSTables
		}
	}
	mustDelete(t, engine, "key-07")
	expected["key-07"] = ""
	_, _, sequenceBefore := viewShape(engine)
	if err := engine.Close(context.Background()); err != nil {
		t.Fatalf("Close() = %v", err)
	}

	reopened := openEngine(t, smallConfig(dir))
	requireAll(t, reopened, expected)
	if _, _, sequenceAfter := viewShape(reopened); sequenceAfter != sequenceBefore {
		t.Fatalf("read sequence after reopen = %d, want %d", sequenceAfter, sequenceBefore)
	}

	// Writing continues after the recovered sequence, and survives another
	// reopen after the recovered generations were flushed.
	flushNow(t, reopened)
	mustPut(t, reopened, "key-07", "back")
	expected["key-07"] = "back"
	if _, _, sequence := viewShape(reopened); sequence != sequenceBefore+1 {
		t.Fatalf("read sequence after a write = %d, want %d", sequence, sequenceBefore+1)
	}
	if err := reopened.Close(context.Background()); err != nil {
		t.Fatalf("Close() = %v", err)
	}

	again := openEngine(t, smallConfig(dir))
	t.Cleanup(func() { again.Close(context.Background()) })
	requireAll(t, again, expected)
}

func TestSecondOpenIsRefused(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	engine := openEngine(t, DefaultConfig(dir))
	mustPut(t, engine, "a", "1")
	manifests, _ := os.ReadDir(filepath.Join(dir, dbdir.ManifestDirName))

	if second, err := Open(DefaultConfig(dir)); !errors.Is(err, ErrDatabaseLocked) {
		if second != nil {
			second.Close(context.Background())
		}
		t.Fatalf("second Open() = %v, want ErrDatabaseLocked", err)
	}
	// The refused Open did not run recovery: no Manifest was published.
	if after, _ := os.ReadDir(filepath.Join(dir, dbdir.ManifestDirName)); len(after) != len(manifests) {
		t.Fatalf("Manifest directory changed from %d to %d entries", len(manifests), len(after))
	}
	requireValue(t, engine, "a", "1")

	if err := engine.Close(context.Background()); err != nil {
		t.Fatalf("Close() = %v", err)
	}
	reopened := openEngine(t, DefaultConfig(dir))
	t.Cleanup(func() { reopened.Close(context.Background()) })
	requireValue(t, reopened, "a", "1")
}

// TestCloseWaitsForOperationsAndSurvivesContextExpiry: an operation still in
// progress keeps shutdown waiting. The caller's expired context only stops
// its own wait: nothing is closed under the operation, the database stays
// owned, and a later Close returns the result.
func TestCloseWaitsForOperationsAndSurvivesContextExpiry(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	engine := openEngine(t, DefaultConfig(dir))
	mustPut(t, engine, "a", "1")

	// An operation that has started but not finished, like a slow read.
	if err := engine.begin(context.Background(), []byte("a")); err != nil {
		t.Fatal(err)
	}

	expired, cancel := context.WithCancel(context.Background())
	cancel()
	if err := engine.Close(expired); !errors.Is(err, context.Canceled) {
		t.Fatalf("Close(expired) = %v, want context.Canceled", err)
	}
	// Shutdown started: new operations are rejected...
	if err := engine.Put(context.Background(), []byte("b"), nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("Put() during shutdown = %v, want ErrClosed", err)
	}
	// ...but it is waiting for the operation, so ownership is still held.
	if second, err := Open(DefaultConfig(dir)); !errors.Is(err, ErrDatabaseLocked) {
		if second != nil {
			second.Close(context.Background())
		}
		t.Fatalf("Open() during shutdown = %v, want ErrDatabaseLocked", err)
	}
	select {
	case <-engine.shutdownDone:
		t.Fatal("shutdown finished while an operation was in progress")
	default:
	}

	engine.operations.Done()
	if err := engine.Close(context.Background()); err != nil {
		t.Fatalf("later Close() = %v", err)
	}
	reopened := openEngine(t, DefaultConfig(dir))
	t.Cleanup(func() { reopened.Close(context.Background()) })
	requireValue(t, reopened, "a", "1")
}

// TestFlushFailureStopsWrites: a failed background flush stops writes, keeps
// reads working, is reported by Close, and loses nothing: reopening recovers
// every acknowledged write.
func TestFlushFailureStopsWrites(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	engine := openEngine(t, smallConfig(dir))
	sstDir := filepath.Join(dir, dbdir.SSTablesDirName)
	// Without its directory, the SSTable cannot be created.
	if err := os.Remove(sstDir); err != nil {
		t.Fatal(err)
	}

	expected := map[string]string{}
	for i := 0; ; i++ {
		// Each switch asks for a flush, and the first one fails, so writes
		// must stop long before this.
		if i == 1000 {
			t.Fatal("writes were never stopped after the failed flush")
		}
		key, value := fmt.Sprintf("key-%02d", i), strings.Repeat("v", 40)
		err := engine.Put(context.Background(), []byte(key), []byte(value))
		if errors.Is(err, ErrFlushFailed) {
			break
		}
		if err != nil {
			t.Fatalf("Put(%s) = %v", key, err)
		}
		expected[key] = value
		if sealed, _, _ := viewShape(engine); sealed > 0 && i > 50 {
			// Wait for the flush goroutine to stop after its failure.
			select {
			case <-engine.flushesDone:
			case <-time.After(30 * time.Second):
				t.Fatal("the failed flush did not stop the flush goroutine")
			}
		}
	}

	requireAll(t, engine, expected) // reads still work
	if err := engine.Close(context.Background()); !errors.Is(err, ErrFlushFailed) {
		t.Fatalf("Close() = %v, want ErrFlushFailed", err)
	}

	if err := os.Mkdir(sstDir, 0o700); err != nil {
		t.Fatal(err)
	}
	reopened := openEngine(t, smallConfig(dir))
	t.Cleanup(func() { reopened.Close(context.Background()) })
	requireAll(t, reopened, expected)
	mustPut(t, reopened, "after", "reopen")
}

// syncFaultFS fails WAL file Syncs while failSync is set.
type syncFaultFS struct {
	filesystem.FS
	failSync atomic.Bool
}

type syncFaultFile struct {
	filesystem.File
	fs *syncFaultFS
}

var errInjectedSync = errors.New("injected WAL sync failure")

func (f *syncFaultFS) OpenFile(path string, flag int, perm os.FileMode) (filesystem.File, error) {
	file, err := f.FS.OpenFile(path, flag, perm)
	if err != nil || !strings.Contains(filepath.Base(path), "wal-") {
		return file, err
	}
	return &syncFaultFile{File: file, fs: f}, nil
}

func (f *syncFaultFile) Sync() error {
	if f.fs.failSync.Load() {
		return errInjectedSync
	}
	return f.File.Sync()
}

// openWithSyncFaults opens an Engine the way Open does, but on a filesystem
// that can fail WAL Syncs.
func openWithSyncFaults(t *testing.T, dir string) (*Engine, *syncFaultFS) {
	t.Helper()

	cfg := DefaultConfig(dir).WithDefaults()
	fsys, err := platform.New(dir)
	if err != nil {
		t.Skipf("test environment is not supported: %v", err)
	}
	if err := dbdir.CreateRoot(fsys, dir); err != nil {
		t.Fatal(err)
	}
	lock, err := platform.LockFile(filepath.Join(dir, dbdir.LockFileName))
	if err != nil {
		t.Fatal(err)
	}
	faulty := &syncFaultFS{FS: fsys}
	engine, err := openLocked(cfg, faulty, dir)
	if err != nil {
		lock.Close()
		t.Fatalf("openLocked: %v", err)
	}
	engine.lock = lock
	go engine.runFlushes()
	return engine, faulty
}

// TestEngineFailedRejectsReadsAndWrites: after a WAL Sync failure the Engine
// is failed: writes and reads are rejected, Close reports the failure, and
// recovery after reopening keeps every acknowledged write.
func TestEngineFailedRejectsReadsAndWrites(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	engine, faulty := openWithSyncFaults(t, dir)
	mustPut(t, engine, "a", "1")

	faulty.failSync.Store(true)
	if err := engine.Put(context.Background(), []byte("b"), []byte("2")); !errors.Is(err, ErrFailed) {
		t.Fatalf("Put() = %v, want ErrFailed", err)
	}
	faulty.failSync.Store(false)
	if err := engine.Put(context.Background(), []byte("c"), []byte("3")); !errors.Is(err, ErrFailed) {
		t.Fatalf("Put() after the failure = %v, want ErrFailed", err)
	}
	if _, err := engine.Get(context.Background(), []byte("a")); !errors.Is(err, ErrFailed) {
		t.Fatalf("Get() after the failure = %v, want ErrFailed", err)
	}
	if err := engine.Close(context.Background()); !errors.Is(err, ErrFailed) {
		t.Fatalf("Close() = %v, want ErrFailed", err)
	}

	reopened := openEngine(t, DefaultConfig(dir))
	t.Cleanup(func() { reopened.Close(context.Background()) })
	requireValue(t, reopened, "a", "1")
	requireValue(t, reopened, "c", "")
	// "b" was never acknowledged; whether its record reached the disk is
	// unknown, so either outcome is allowed. It must not break anything.
	if _, err := reopened.Get(context.Background(), []byte("b")); err != nil && !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get(b) after reopen = %v", err)
	}
}

// TestConcurrentOperationsAndClose: writers and readers run while the Engine
// closes. Every Put that returned nil must be found after reopening; every
// other Put must fail with ErrClosed; and nothing else may go wrong.
func TestConcurrentOperationsAndClose(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	engine := openEngine(t, smallConfig(dir))

	const writers = 8
	var acknowledged sync.Map // key -> value
	var successes atomic.Int64
	var wg sync.WaitGroup
	errs := make(chan error, writers*2)
	for w := range writers {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				key, value := fmt.Sprintf("w%d-%04d", w, i), fmt.Sprintf("value-%d", i)
				err := engine.Put(context.Background(), []byte(key), []byte(value))
				if errors.Is(err, ErrClosed) {
					return
				}
				if err != nil {
					errs <- fmt.Errorf("Put(%s): %w", key, err)
					return
				}
				acknowledged.Store(key, value)
				successes.Add(1)
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				_, err := engine.Get(context.Background(), fmt.Appendf(nil, "w%d-%04d", w, i/2))
				if errors.Is(err, ErrClosed) {
					return
				}
				if err != nil && !errors.Is(err, ErrNotFound) {
					errs <- fmt.Errorf("Get: %w", err)
					return
				}
			}
		}()
	}

	// Close once real work has happened, while writers and readers still run.
	for successes.Load() < 300 {
		select {
		case err := <-errs:
			t.Fatal(err)
		default:
		}
		runtime.Gosched()
	}
	if err := engine.Close(context.Background()); err != nil {
		t.Fatalf("Close() = %v", err)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}

	reopened := openEngine(t, smallConfig(dir))
	t.Cleanup(func() { reopened.Close(context.Background()) })
	count := 0
	acknowledged.Range(func(key, value any) bool {
		requireValue(t, reopened, key.(string), value.(string))
		count++
		return true
	})
	if count < 300 {
		t.Fatalf("only %d acknowledged writes", count)
	}
}
