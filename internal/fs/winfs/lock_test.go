//go:build windows

package winfs

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/vedantsahu06/raftkv/internal/kverr"
)

func TestLockFileIsExclusiveUntilClosed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "LOCK")

	first, err := LockFile(path)
	if err != nil {
		t.Fatalf("LockFile() = %v", err)
	}

	if second, err := LockFile(path); !errors.Is(err, kverr.ErrDatabaseLocked) {
		if second != nil {
			second.Close()
		}
		t.Fatalf("second LockFile() = %v, want ErrDatabaseLocked", err)
	}
	// No other kind of open gets through either.
	if file, err := os.Open(path); err == nil {
		file.Close()
		t.Fatal("os.Open of a locked file succeeded")
	}

	if err := first.Close(); err != nil {
		t.Fatalf("Close() = %v", err)
	}
	// The file stays, and the lock can be taken again.
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("lock file after release: %v", err)
	}
	again, err := LockFile(path)
	if err != nil {
		t.Fatalf("LockFile() after release = %v", err)
	}
	if err := again.Close(); err != nil {
		t.Fatalf("Close() = %v", err)
	}
}

func TestLockFileReportsOtherErrors(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing-dir", "LOCK")

	_, err := LockFile(path)
	if err == nil || errors.Is(err, kverr.ErrDatabaseLocked) {
		t.Fatalf("LockFile(missing directory) = %v, want a non-lock error", err)
	}
}
