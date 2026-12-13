package dbdir

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/vedantsahu06/raftkv/internal/kverr"
)

func requireDirs(t *testing.T, layout Layout) {
	t.Helper()
	for _, dir := range layout.Directories() {
		info, err := os.Stat(dir)
		if err != nil || !info.IsDir() {
			t.Fatalf("%q is not a directory: %v", dir, err)
		}
	}
}

func TestOpenCreatesNewDatabase(t *testing.T) {
	root := filepath.Join(t.TempDir(), "nested", "db")
	fsys := newTestFS(t, root)

	if err := CreateRoot(fsys, root); err != nil {
		t.Fatalf("CreateRoot() = %v", err)
	}
	if err := CheckRoot(fsys, root); err != nil {
		t.Fatalf("CheckRoot() = %v", err)
	}
	layout, err := Open(fsys, root)
	if err != nil {
		t.Fatalf("Open() = %v", err)
	}
	if layout != LayoutFor(root) {
		t.Fatalf("layout = %+v, want %+v", layout, LayoutFor(root))
	}
	requireDirs(t, layout)
}

// TestOpenKeepsExistingDatabase: an existing database, with the lock file, is
// returned without any change.
func TestOpenKeepsExistingDatabase(t *testing.T) {
	root := filepath.Join(t.TempDir(), "db")
	fsys := newTestFS(t, root)
	if _, err := Initialize(fsys, root); err != nil {
		t.Fatal(err)
	}
	segment := filepath.Join(root, WALDirName, "wal-00000000000000000001.wal")
	if err := os.WriteFile(segment, []byte("data"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, LockFileName), nil, 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := Open(fsys, root); err != nil {
		t.Fatalf("Open() = %v", err)
	}
	if contents, err := os.ReadFile(segment); err != nil || string(contents) != "data" {
		t.Fatalf("segment changed: %q, %v", contents, err)
	}
}

// TestOpenFinishesInterruptedCreation: creation stopped after one directory;
// it holds nothing, so the missing ones are created.
func TestOpenFinishesInterruptedCreation(t *testing.T) {
	root := filepath.Join(t.TempDir(), "db")
	fsys := newTestFS(t, root)
	if err := os.MkdirAll(filepath.Join(root, WALDirName), 0o700); err != nil {
		t.Fatal(err)
	}

	layout, err := Open(fsys, root)
	if err != nil {
		t.Fatalf("Open() = %v", err)
	}
	requireDirs(t, layout)
}

func TestOpenRejectsMissingDirectoryNextToData(t *testing.T) {
	root := filepath.Join(t.TempDir(), "db")
	fsys := newTestFS(t, root)
	if err := os.MkdirAll(filepath.Join(root, ManifestDirName), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, ManifestDirName, "MANIFEST-00000000000000000001"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := Open(fsys, root); !errors.Is(err, kverr.ErrInvalidArgument) {
		t.Fatalf("Open() = %v, want ErrInvalidArgument", err)
	}
	for _, name := range []string{WALDirName, SSTablesDirName} {
		if _, err := os.Stat(filepath.Join(root, name)); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("%s was created next to existing data: %v", name, err)
		}
	}
}

func TestCheckRootRejectsForeignEntries(t *testing.T) {
	tests := []struct {
		name  string
		setup func(root string) error
	}{
		{"unknown file", func(root string) error {
			return os.WriteFile(filepath.Join(root, "notes.txt"), nil, 0o600)
		}},
		{"component name used by a file", func(root string) error {
			return os.WriteFile(filepath.Join(root, WALDirName), nil, 0o600)
		}},
		{"lock name used by a directory", func(root string) error {
			return os.Mkdir(filepath.Join(root, LockFileName), 0o700)
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			root := t.TempDir()
			fsys := newTestFS(t, root)
			if err := test.setup(root); err != nil {
				t.Fatal(err)
			}

			if err := CheckRoot(fsys, root); !errors.Is(err, kverr.ErrInvalidArgument) {
				t.Fatalf("CheckRoot() = %v, want ErrInvalidArgument", err)
			}
			if _, err := Open(fsys, root); !errors.Is(err, kverr.ErrInvalidArgument) {
				t.Fatalf("Open() = %v, want ErrInvalidArgument", err)
			}
			if _, err := os.Stat(filepath.Join(root, SSTablesDirName)); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("component directory created in a foreign directory: %v", err)
			}
		})
	}
}

func TestCreateRootRejectsRelativePath(t *testing.T) {
	root := t.TempDir()
	fsys := newTestFS(t, root)
	if err := CreateRoot(fsys, "relative"); !errors.Is(err, kverr.ErrInvalidArgument) {
		t.Fatalf("CreateRoot(relative) = %v, want ErrInvalidArgument", err)
	}
}
