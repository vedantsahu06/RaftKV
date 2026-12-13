//go:build windows

package winfs

import (
	"errors"
	"fmt"
	"io"
	"syscall"

	"github.com/vedantsahu06/raftkv/internal/kverr"
)

// errorSharingViolation is the Win32 ERROR_SHARING_VIOLATION code: another
// handle has the file open in a way that does not allow this open.
const errorSharingViolation syscall.Errno = 32

// LockFile opens path, creating it if needed, with no sharing allowed. While
// the returned handle is open, every other attempt to open the file fails, in
// this process and in any other. That makes the handle an exclusive ownership
// lock.
//
// Windows closes the handle when the process exits, also after a crash, so a
// lock can never be left behind. The file itself is never deleted: deleting it
// would let a second process create and lock a new file while the first one
// still owns the database.
//
// If the file is already locked, the error wraps kverr.ErrDatabaseLocked.
func LockFile(path string) (io.Closer, error) {
	pathPointer, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		return nil, fmt.Errorf("encode lock file path %q: %w", path, err)
	}
	handle, err := syscall.CreateFile(
		pathPointer,
		syscall.GENERIC_READ|syscall.GENERIC_WRITE,
		0, // no sharing: this is what makes it a lock
		nil,
		syscall.OPEN_ALWAYS,
		syscall.FILE_ATTRIBUTE_NORMAL,
		0,
	)
	if errors.Is(err, errorSharingViolation) {
		return nil, fmt.Errorf("%w: lock file %q is held", kverr.ErrDatabaseLocked, path)
	}
	if err != nil {
		return nil, fmt.Errorf("open lock file %q: %w", path, err)
	}
	return &lockHandle{handle: handle, path: path}, nil
}

type lockHandle struct {
	handle syscall.Handle
	path   string
}

// Close releases the lock.
func (l *lockHandle) Close() error {
	if err := syscall.CloseHandle(l.handle); err != nil {
		return fmt.Errorf("release lock file %q: %w", l.path, err)
	}
	return nil
}
