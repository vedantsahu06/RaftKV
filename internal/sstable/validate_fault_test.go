package sstable

import (
	"bytes"
	"errors"
	"io/fs"
	"path/filepath"
	"testing"

	"github.com/vedantsahu06/raftkv/internal/kverr"
)

func TestValidateFileFaults(t *testing.T) {
	errInjected := errors.New("injected failure")

	tests := []struct {
		name        string
		configure   func(*faultFS)
		wantErr     error
		wantCorrupt bool
	}{
		{
			name:      "stat",
			configure: func(f *faultFS) { f.statErr = errInjected },
			wantErr:   errInjected,
		},
		{
			name:      "open",
			configure: func(f *faultFS) { f.openErr = errInjected },
			wantErr:   errInjected,
		},
		{
			name:        "read",
			configure:   func(f *faultFS) { f.readAtErrOnRead = errInjected },
			wantCorrupt: true,
		},
		{
			name:        "short read",
			configure:   func(f *faultFS) { f.shortReadAtOnRead = true },
			wantCorrupt: true,
		},
		{
			name:      "close",
			configure: func(f *faultFS) { f.closeErr = errInjected },
			wantErr:   errInjected,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			realFS, dir := newTestSSTableDir(t)
			metadata := mustCreateTable(t, realFS, dir, 17, 3, []Entry{
				putEntry(2, "a", "one"),
				putEntry(1, "b", "two"),
			})
			path := finalTablePath(t, dir, 17)
			before := readTestFile(t, realFS, path)

			fsys := &faultFS{FS: realFS}
			tt.configure(fsys)
			_, err := ValidateFile(fsys, path, &metadata)
			if err == nil {
				t.Fatal("ValidateFile succeeded, want a failure")
			}
			if tt.wantErr != nil && !errors.Is(err, tt.wantErr) {
				t.Fatalf("ValidateFile error %v, want %v", err, tt.wantErr)
			}
			if tt.wantCorrupt && !errors.Is(err, ErrCorrupt) {
				t.Fatalf("ValidateFile error %v, want ErrCorrupt", err)
			}

			// Validation is read-only. It must not create, rename, delete or
			// sync any directory, and the file must keep exactly its bytes.
			requireNoCall(t, fsys.calls, "create")
			requireNoCall(t, fsys.calls, "rename")
			requireNoCall(t, fsys.calls, "remove")
			requireNoCall(t, fsys.calls, "syncdir")
			after := readTestFile(t, realFS, path)
			if !bytes.Equal(before, after) {
				t.Fatal("ValidateFile changed the SSTable file")
			}
		})
	}
}

func TestValidateFileInvalidArguments(t *testing.T) {
	realFS, dir := newTestSSTableDir(t)
	metadata := mustCreateTable(t, realFS, dir, 17, 3, []Entry{putEntry(1, "a", "x")})
	path := finalTablePath(t, dir, 17)

	if _, err := ValidateFile(nil, path, nil); !errors.Is(err, kverr.ErrInvalidArgument) {
		t.Fatalf("ValidateFile(nil fs) = %v, want ErrInvalidArgument", err)
	}
	if _, err := ValidateFile(realFS, "", nil); !errors.Is(err, kverr.ErrInvalidArgument) {
		t.Fatalf("ValidateFile(empty path) = %v, want ErrInvalidArgument", err)
	}
	if _, err := ValidateFile(realFS, filepath.Join(dir, "not-an-sstable.sst"), nil); !errors.Is(err, ErrInvalidName) {
		t.Fatalf("ValidateFile(invalid name) = %v, want ErrInvalidName", err)
	}

	missingPath := filepath.Join(dir, "sstable-000099.sst")
	if _, err := ValidateFile(realFS, missingPath, nil); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("ValidateFile(missing file) = %v, want fs.ErrNotExist", err)
	}

	directoryPath := filepath.Join(dir, "sstable-000098.sst")
	if err := realFS.Mkdir(directoryPath, 0o755); err != nil {
		t.Fatalf("Mkdir(%q): %v", directoryPath, err)
	}
	if _, err := ValidateFile(realFS, directoryPath, nil); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("ValidateFile(directory) = %v, want ErrCorrupt", err)
	}

	// ValidateFile reports metadata mismatch as corruption, not as a caller
	// argument error, because the caller-supplied expectation is schema-valid.
	expected := metadata.Clone()
	expected.Checksum++
	if err := expected.Validate(); err != nil {
		t.Fatalf("expected metadata is not schema-valid: %v", err)
	}
	if _, err := ValidateFile(realFS, path, &expected); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("ValidateFile(mismatched metadata) = %v, want ErrCorrupt", err)
	}
}
