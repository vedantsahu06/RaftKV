package raftkv

import (
	"io/fs"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vedantsahu06/raftkv/internal/dbdir"
	"github.com/vedantsahu06/raftkv/internal/filesystem"
	"github.com/vedantsahu06/raftkv/internal/platform"
)

// hookFS calls before ahead of every filesystem operation and after once it
// succeeded. A test uses before to fail, pause or crash at an exact operation,
// and after to crash right after one.
//
// The operation names are: create, open, openfile, write, sync, truncate,
// rename, remove and syncdir. path is the file or directory the operation is
// about (the new name for rename).
type hookFS struct {
	filesystem.FS
	before func(op, path string) error
	after  func(op, path string)
}

type hookFile struct {
	filesystem.File
	fs   *hookFS
	path string
}

func (h *hookFS) call(op, path string, do func() error) error {
	if h.before != nil {
		if err := h.before(op, path); err != nil {
			return err
		}
	}
	if err := do(); err != nil {
		return err
	}
	if h.after != nil {
		h.after(op, path)
	}
	return nil
}

func (h *hookFS) wrap(file filesystem.File, path string) filesystem.File {
	return &hookFile{File: file, fs: h, path: path}
}

func (h *hookFS) Open(path string) (filesystem.File, error) {
	var file filesystem.File
	err := h.call("open", path, func() (err error) {
		file, err = h.FS.Open(path)
		return err
	})
	if err != nil {
		return nil, err
	}
	return h.wrap(file, path), nil
}

func (h *hookFS) OpenFile(path string, flag int, perm fs.FileMode) (filesystem.File, error) {
	var file filesystem.File
	err := h.call("openfile", path, func() (err error) {
		file, err = h.FS.OpenFile(path, flag, perm)
		return err
	})
	if err != nil {
		return nil, err
	}
	return h.wrap(file, path), nil
}

func (h *hookFS) CreateExclusive(path string) (filesystem.File, error) {
	var file filesystem.File
	err := h.call("create", path, func() (err error) {
		file, err = h.FS.CreateExclusive(path)
		return err
	})
	if err != nil {
		return nil, err
	}
	return h.wrap(file, path), nil
}

func (h *hookFS) RenameNoReplace(oldpath, newpath string) error {
	return h.call("rename", newpath, func() error { return h.FS.RenameNoReplace(oldpath, newpath) })
}

func (h *hookFS) Remove(path string) error {
	return h.call("remove", path, func() error { return h.FS.Remove(path) })
}

func (h *hookFS) SyncDir(path string) error {
	return h.call("syncdir", path, func() error { return h.FS.SyncDir(path) })
}

func (f *hookFile) Write(p []byte) (int, error) {
	var n int
	err := f.fs.call("write", f.path, func() (err error) {
		n, err = f.File.Write(p)
		return err
	})
	return n, err
}

func (f *hookFile) WriteAt(p []byte, offset int64) (int, error) {
	var n int
	err := f.fs.call("write", f.path, func() (err error) {
		n, err = f.File.WriteAt(p, offset)
		return err
	})
	return n, err
}

func (f *hookFile) Sync() error {
	return f.fs.call("sync", f.path, f.File.Sync)
}

func (f *hookFile) Truncate(size int64) error {
	return f.fs.call("truncate", f.path, func() error { return f.File.Truncate(size) })
}

// openWithHooks opens an Engine the way Open does, including the ownership
// lock, but on a hookFS. Without backgroundFlushes no flush runs unless the
// test calls one, so the test knows exactly which operations happen.
func openWithHooks(t testing.TB, cfg Config, hooks *hookFS, backgroundFlushes bool) (*Engine, error) {
	t.Helper()

	cfg = cfg.WithDefaults()
	fsys, err := platform.New(cfg.Dir)
	if err != nil {
		t.Skipf("test environment is not supported: %v", err)
	}
	if err := dbdir.CreateRoot(fsys, cfg.Dir); err != nil {
		t.Fatal(err)
	}
	lock, err := platform.LockFile(filepath.Join(cfg.Dir, dbdir.LockFileName))
	if err != nil {
		t.Fatal(err)
	}
	hooks.FS = fsys
	engine, err := openLocked(cfg, hooks, cfg.Dir)
	if err != nil {
		lock.Close()
		return nil, err
	}
	engine.lock = lock
	if backgroundFlushes {
		go engine.runFlushes()
	} else {
		close(engine.flushesDone) // shutdown waits for it
	}
	return engine, nil
}

// pausePoint makes the first matching operation wait until the test releases
// it. The value sent on release is what the operation returns before running
// (nil lets it run normally).
type pausePoint struct {
	reached chan struct{}
	release chan error
}

func newPausePoint() *pausePoint {
	return &pausePoint{reached: make(chan struct{}), release: make(chan error)}
}

// wait blocks the calling operation and returns the error the test chose.
func (p *pausePoint) wait() error {
	close(p.reached)
	return <-p.release
}

// waitReached fails the test if the paused operation is never reached. The
// timeout only turns a bug into a failure instead of a hang.
func (p *pausePoint) waitReached(t testing.TB) {
	t.Helper()
	select {
	case <-p.reached:
	case <-time.After(30 * time.Second):
		t.Fatal("the paused operation was never reached")
	}
}

// pauseHooks pauses the first op on a path ending in suffix once a pausePoint
// is stored in the returned pointer.
func pauseHooks(op, suffix string) (*hookFS, *atomic.Pointer[pausePoint]) {
	var armed atomic.Pointer[pausePoint]
	hooks := &hookFS{before: func(gotOp, path string) error {
		if gotOp != op || !strings.HasSuffix(path, suffix) {
			return nil
		}
		if pause := armed.Swap(nil); pause != nil {
			return pause.wait()
		}
		return nil
	}}
	return hooks, &armed
}
