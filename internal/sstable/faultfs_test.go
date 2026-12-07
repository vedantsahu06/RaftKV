package sstable

import (
	"io"
	"io/fs"
	"testing"

	"github.com/vedantsahu06/raftkv/internal/filesystem"
)

// faultFS wraps a real filesystem and injects failures at named operations.
// Tests use it to model I/O errors and crash windows without changing the
// production filesystem abstraction.
type faultFS struct {
	filesystem.FS

	calls []string

	statErr    error
	createErr  error
	openErr    error
	renameErr  error
	syncDirErr error
	removeErr  error

	writeErr        error
	writeAtErr      error
	readAtErr       error
	readAtErrOnRead error
	syncErr         error
	closeErr        error
	writeCloseErr   error
	seekErr         error

	shortWrite        bool
	shortWriteAt      bool
	shortReadAtOnRead bool
}

func (f *faultFS) log(call string) {
	f.calls = append(f.calls, call)
}

func (f *faultFS) Stat(path string) (fs.FileInfo, error) {
	f.log("stat")
	if f.statErr != nil {
		return nil, f.statErr
	}
	return f.FS.Stat(path)
}

func (f *faultFS) Open(path string) (filesystem.File, error) {
	f.log("open")
	if f.openErr != nil {
		return nil, f.openErr
	}
	file, err := f.FS.Open(path)
	if err != nil {
		return nil, err
	}
	return &faultFile{File: file, fs: f}, nil
}

func (f *faultFS) CreateExclusive(path string) (filesystem.File, error) {
	f.log("create")
	if f.createErr != nil {
		return nil, f.createErr
	}
	file, err := f.FS.CreateExclusive(path)
	if err != nil {
		return nil, err
	}
	return &faultFile{File: file, fs: f, writable: true}, nil
}

func (f *faultFS) RenameNoReplace(oldpath, newpath string) error {
	f.log("rename")
	if f.renameErr != nil {
		return f.renameErr
	}
	return f.FS.RenameNoReplace(oldpath, newpath)
}

func (f *faultFS) Remove(path string) error {
	f.log("remove")
	if f.removeErr != nil {
		return f.removeErr
	}
	return f.FS.Remove(path)
}

func (f *faultFS) SyncDir(path string) error {
	f.log("syncdir")
	if f.syncDirErr != nil {
		return f.syncDirErr
	}
	return f.FS.SyncDir(path)
}

type faultFile struct {
	filesystem.File
	fs       *faultFS
	writable bool
}

func (f *faultFile) ReadAt(buffer []byte, offset int64) (int, error) {
	if f.fs.readAtErr != nil {
		return 0, f.fs.readAtErr
	}
	if !f.writable && f.fs.readAtErrOnRead != nil {
		return 0, f.fs.readAtErrOnRead
	}
	if !f.writable && f.fs.shortReadAtOnRead {
		// A ReaderAt must not return zero bytes and no error for a non-empty
		// buffer. The explicit error also prevents callers that retry short
		// reads from looping without progress.
		if len(buffer) <= 1 {
			return 0, io.ErrUnexpectedEOF
		}
		read, err := f.File.ReadAt(buffer[:len(buffer)-1], offset)
		if err == nil {
			err = io.ErrUnexpectedEOF
		}
		return read, err
	}
	return f.File.ReadAt(buffer, offset)
}

func (f *faultFile) Write(buffer []byte) (int, error) {
	f.fs.log("file.write")
	if f.fs.writeErr != nil {
		return 0, f.fs.writeErr
	}
	if f.fs.shortWrite {
		if len(buffer) == 0 {
			return 0, nil
		}
		return len(buffer) - 1, nil
	}
	return f.File.Write(buffer)
}

func (f *faultFile) WriteAt(buffer []byte, offset int64) (int, error) {
	f.fs.log("file.writeat")
	if f.fs.writeAtErr != nil {
		return 0, f.fs.writeAtErr
	}
	if f.fs.shortWriteAt {
		if len(buffer) == 0 {
			return 0, nil
		}
		return len(buffer) - 1, nil
	}
	return f.File.WriteAt(buffer, offset)
}

func (f *faultFile) Sync() error {
	f.fs.log("file.sync")
	if f.fs.syncErr != nil {
		return f.fs.syncErr
	}
	return f.File.Sync()
}

func (f *faultFile) Seek(offset int64, whence int) (int64, error) {
	f.fs.log("file.seek")
	if f.fs.seekErr != nil {
		return 0, f.fs.seekErr
	}
	return f.File.Seek(offset, whence)
}

func (f *faultFile) Close() error {
	f.fs.log("file.close")
	closeErr := f.File.Close()
	if f.writable && f.fs.writeCloseErr != nil {
		return f.fs.writeCloseErr
	}
	if f.fs.closeErr != nil {
		return f.fs.closeErr
	}
	return closeErr
}

var (
	_ filesystem.FS   = (*faultFS)(nil)
	_ filesystem.File = (*faultFile)(nil)
)

func newFaultTestFS(t *testing.T) (*faultFS, string) {
	t.Helper()

	fsys, dir := newTestSSTableDir(t)
	return &faultFS{FS: fsys}, dir
}

func callIndex(calls []string, name string) int {
	for index, call := range calls {
		if call == name {
			return index
		}
	}
	return -1
}

func requireCall(t *testing.T, calls []string, name string) {
	t.Helper()

	if callIndex(calls, name) < 0 {
		t.Fatalf("filesystem calls %v do not contain %q", calls, name)
	}
}

func requireNoCall(t *testing.T, calls []string, name string) {
	t.Helper()

	if callIndex(calls, name) >= 0 {
		t.Fatalf("filesystem calls %v contain forbidden %q", calls, name)
	}
}

func requireCallOrder(t *testing.T, calls []string, names ...string) {
	t.Helper()

	previous := -1
	for _, name := range names {
		index := callIndex(calls, name)
		if index < 0 {
			t.Fatalf("filesystem calls %v do not contain %q", calls, name)
		}
		if index <= previous {
			t.Fatalf("filesystem call %q at %d does not follow the previous required call in %v", name, index, calls)
		}
		previous = index
	}
}
