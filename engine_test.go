package raftkv

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/vedantsahu06/raftkv/internal/dbdir"
	"github.com/vedantsahu06/raftkv/internal/types"
)

func openTestEngine(t *testing.T) *Engine {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "db")
	engine, err := Open(DefaultConfig(dir))
	if err != nil {
		if errors.Is(err, ErrUnsupported) || errors.Is(err, ErrUnsupportedVolume) {
			t.Skipf("test environment is not supported: %v", err)
		}
		t.Fatalf("Open() = %v", err)
	}
	t.Cleanup(func() {
		if err := engine.Close(context.Background()); err != nil {
			t.Errorf("Close() = %v", err)
		}
	})
	return engine
}

func closeTestEngine(t *testing.T, engine *Engine) {
	t.Helper()
	if err := engine.Close(context.Background()); err != nil {
		t.Fatalf("Close() = %v", err)
	}
}

func TestOpenCreatesLayoutAndNormalizesConfig(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "nested", "db")
	engine, err := Open(Config{Dir: dir})
	if err != nil {
		if errors.Is(err, ErrUnsupported) || errors.Is(err, ErrUnsupportedVolume) {
			t.Skipf("test environment is not supported: %v", err)
		}
		t.Fatalf("Open() = %v", err)
	}
	t.Cleanup(func() {
		if err := engine.Close(context.Background()); err != nil {
			t.Errorf("Close() = %v", err)
		}
	})

	if want := DefaultConfig(dir); engine.cfg != want {
		t.Errorf("engine config = %+v, want %+v", engine.cfg, want)
	}
	if want := dbdir.LayoutFor(dir); engine.layout != want {
		t.Errorf("engine layout = %+v, want %+v", engine.layout, want)
	}
	for _, path := range append([]string{dir}, engine.layout.Directories()...) {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("stat %q: %v", path, err)
		}
		if !info.IsDir() {
			t.Fatalf("%q is not a directory", path)
		}
	}
}

// TestOpenRejectsCorruptDatabaseWithoutChangingIt: an existing database is
// recovered, never initialized over. When recovery cannot prove a consistent
// state, Open fails, changes nothing and releases the ownership lock.
func TestOpenRejectsCorruptDatabaseWithoutChangingIt(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	engine, err := Open(DefaultConfig(dir))
	if err != nil {
		if errors.Is(err, ErrUnsupported) || errors.Is(err, ErrUnsupportedVolume) {
			t.Skipf("test environment is not supported: %v", err)
		}
		t.Fatalf("first Open() = %v", err)
	}
	closeTestEngine(t, engine)

	artifact := filepath.Join(dir, dbdir.WALDirName, "wal-00000000000000000001.wal")
	if err := os.WriteFile(artifact, []byte("existing"), 0o600); err != nil {
		t.Fatalf("write artifact: %v", err)
	}

	for attempt := 1; attempt <= 2; attempt++ {
		_, err = Open(DefaultConfig(dir))
		if err == nil || errors.Is(err, ErrDatabaseLocked) {
			t.Fatalf("Open() attempt %d = %v, want a recovery failure", attempt, err)
		}
	}
	if contents, readErr := os.ReadFile(artifact); readErr != nil || string(contents) != "existing" {
		t.Errorf("artifact changed: contents=%q err=%v", contents, readErr)
	}
	if entries, _ := os.ReadDir(filepath.Join(dir, dbdir.WALDirName)); len(entries) != 1 {
		t.Errorf("WAL directory has %d entries after failed opens, want 1", len(entries))
	}
}

func TestOpenRejectsUnknownRootArtifact(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "notes.txt"), []byte("unrelated"), 0o600); err != nil {
		t.Fatalf("write artifact: %v", err)
	}

	_, err := Open(DefaultConfig(dir))
	if !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("Open() = %v, want ErrInvalidArgument", err)
	}
	for _, name := range []string{dbdir.WALDirName, dbdir.SSTablesDirName, dbdir.ManifestDirName, dbdir.LockFileName} {
		if _, statErr := os.Stat(filepath.Join(dir, name)); !errors.Is(statErr, fs.ErrNotExist) {
			t.Errorf("%s directory was created over existing artifacts: %v", name, statErr)
		}
	}
}

func TestOpenRejectsNonDirectoryPath(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	if err := os.WriteFile(path, []byte("not a directory"), 0o600); err != nil {
		t.Fatalf("write path: %v", err)
	}

	_, err := Open(DefaultConfig(path))
	if !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("Open() = %v, want ErrInvalidArgument", err)
	}
	if contents, readErr := os.ReadFile(path); readErr != nil || string(contents) != "not a directory" {
		t.Errorf("path changed: contents=%q err=%v", contents, readErr)
	}
}

func TestOpenRejectsEmptyDirectory(t *testing.T) {
	_, err := Open(Config{})
	if !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("Open() = %v, want ErrInvalidArgument", err)
	}
}

func TestOperationValidation(t *testing.T) {
	engine := openTestEngine(t)
	ctx := context.Background()

	if _, err := engine.Get(ctx, nil); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("Get(nil key) = %v, want ErrInvalidArgument", err)
	}
	if _, err := engine.Get(nil, []byte("key")); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("Get(nil context) = %v, want ErrInvalidArgument", err)
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := engine.Get(canceled, []byte("key")); !errors.Is(err, context.Canceled) {
		t.Errorf("Get(canceled context) = %v, want context.Canceled", err)
	}

	oversizedKey := make([]byte, types.MaxKeySize+1)
	if err := engine.Put(ctx, oversizedKey, nil); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("Put(oversized key) = %v, want ErrInvalidArgument", err)
	}
}

func TestCloseIsIdempotentAndConcurrent(t *testing.T) {
	engine := openTestEngine(t)

	const callers = 16
	errs := make(chan error, callers)
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- engine.Close(context.Background())
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Errorf("Close() = %v, want nil", err)
		}
	}
	if err := engine.Close(context.Background()); err != nil {
		t.Errorf("Close() after completion = %v, want nil", err)
	}

	if err := engine.Put(context.Background(), []byte("key"), nil); !errors.Is(err, ErrClosed) {
		t.Errorf("Put() after Close = %v, want ErrClosed", err)
	}
	if _, err := engine.Get(context.Background(), []byte("key")); !errors.Is(err, ErrClosed) {
		t.Errorf("Get() after Close = %v, want ErrClosed", err)
	}
	if err := engine.Delete(context.Background(), []byte("key")); !errors.Is(err, ErrClosed) {
		t.Errorf("Delete() after Close = %v, want ErrClosed", err)
	}
}

func TestCloseNilContext(t *testing.T) {
	engine := openTestEngine(t)
	if err := engine.Close(nil); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("Close(nil) = %v, want ErrInvalidArgument", err)
	}
}
