package sstable

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/vedantsahu06/raftkv/internal/platform"
	"github.com/vedantsahu06/raftkv/internal/types"
)

// FuzzValidateFile feeds arbitrary contents of SSTable file 1 to the readers.
// They must never panic; and when full validation accepts a file, reading it
// entry by entry and point lookups for its keys must agree with it.
//
// Without -fuzz it runs only the seeds. To fuzz, run e.g.
//
//	go test ./internal/sstable -run '^$' -fuzz FuzzValidateFile -fuzztime 60s
func FuzzValidateFile(f *testing.F) {
	root := f.TempDir()
	fsys, err := platform.New(root)
	if err != nil {
		f.Skipf("test environment is not supported: %v", err)
	}

	// Seeds: real tables, one small and one with several data blocks. The
	// fuzzed file is always table 1, so each seed is table 1 in its own
	// directory.
	small := []Entry{putEntry(2, "a", "new"), putEntry(1, "a", "old"), deleteEntry(3, "b")}
	var large []Entry
	for i := range 300 {
		large = append(large, putEntry(types.Sequence(i+1), fmt.Sprintf("key-%04d", i), "value"))
	}
	for i, entries := range [][]Entry{small, large} {
		seedDir := filepath.Join(root, fmt.Sprintf("seed-%d", i))
		if err := os.Mkdir(seedDir, 0o700); err != nil {
			f.Fatal(err)
		}
		metadata, err := Create(fsys, seedDir, CreationOptions{ID: 1, SourceWALSegmentID: 1}, sliceEntries(entries))
		if err != nil {
			f.Fatal(err)
		}
		data, err := os.ReadFile(filepath.Join(seedDir, metadata.Filename))
		if err != nil {
			f.Fatal(err)
		}
		f.Add(data)
	}

	name, err := FileName(1)
	if err != nil {
		f.Fatal(err)
	}
	path := filepath.Join(root, name)
	f.Fuzz(func(t *testing.T, contents []byte) {
		if err := os.WriteFile(path, contents, 0o600); err != nil {
			t.Fatal(err)
		}
		metadata, err := ValidateFile(fsys, path, nil)
		if err != nil {
			return
		}
		readMetadata, entries, err := ReadEntries(fsys, path)
		if err != nil {
			t.Fatalf("ValidateFile accepted the file but ReadEntries = %v", err)
		}
		if readMetadata.Checksum != metadata.Checksum || len(entries) == 0 {
			t.Fatalf("ReadEntries disagrees with ValidateFile: %+v, %d entries", readMetadata, len(entries))
		}
		for _, entry := range entries {
			found, ok, err := Get(fsys, path, metadata, entry.Key, metadata.MaxSequence)
			if err != nil || !ok || !bytes.Equal(found.Key, entry.Key) {
				t.Fatalf("Get(%q) = %+v, %v, %v; want the key", entry.Key, found, ok, err)
			}
		}
	})
}
