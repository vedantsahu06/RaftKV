package sstable

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"testing"

	"github.com/vedantsahu06/raftkv/internal/types"
)

func TestGetReturnsNewestVisibleVersion(t *testing.T) {
	fsys, dir := newTestSSTableDir(t)
	table := mustCreateTable(t, fsys, dir, 1, 1, []Entry{
		putEntry(5, "apple", "red"),
		putEntry(2, "apple", "green"),
		deleteEntry(4, "banana"),
		putEntry(3, "cherry", "dark"),
	})
	path := finalTablePath(t, dir, 1)

	tests := []struct {
		key          string
		readSequence types.Sequence
		wantFound    bool
		wantType     types.EntryType
		wantSequence types.Sequence
		wantValue    string
	}{
		{"apple", 10, true, types.EntryTypePut, 5, "red"},
		{"apple", 5, true, types.EntryTypePut, 5, "red"},
		{"apple", 4, true, types.EntryTypePut, 2, "green"}, // never newer than the read sequence
		{"apple", 1, false, 0, 0, ""},
		{"banana", 10, true, types.EntryTypeDelete, 4, ""}, // the tombstone is returned
		{"cherry", 10, true, types.EntryTypePut, 3, "dark"},
		{"aardvark", 10, false, 0, 0, ""},  // below the smallest key
		{"blueberry", 10, false, 0, 0, ""}, // between keys
		{"zebra", 10, false, 0, 0, ""},     // above the largest key
	}
	for _, test := range tests {
		t.Run(fmt.Sprintf("%s@%d", test.key, test.readSequence), func(t *testing.T) {
			entry, found, err := Get(fsys, path, table, []byte(test.key), test.readSequence)
			if err != nil {
				t.Fatalf("Get: %v", err)
			}
			if found != test.wantFound {
				t.Fatalf("found = %v, want %v", found, test.wantFound)
			}
			if found && (entry.Type != test.wantType || entry.Sequence != test.wantSequence || string(entry.Value) != test.wantValue) {
				t.Fatalf("entry = {%s seq %d %q}, want {%s seq %d %q}", entry.Type, entry.Sequence, entry.Value, test.wantType, test.wantSequence, test.wantValue)
			}
		})
	}
}

func TestGetFindsEveryKeyAcrossManyBlocks(t *testing.T) {
	fsys, dir := newTestSSTableDir(t)
	var entries []Entry
	for i := 1; i <= 300; i++ {
		entries = append(entries, putEntry(types.Sequence(i), fmt.Sprintf("key-%05d", i*2), strings.Repeat("v", 100)+fmt.Sprint(i)))
	}
	table := mustCreateTable(t, fsys, dir, 2, 1, entries)
	path := finalTablePath(t, dir, 2)
	if blocks := len(parseTestIndex(t, readTestFile(t, fsys, path))); blocks < 3 {
		t.Fatalf("test table has %d data blocks, want at least 3", blocks)
	}

	for _, want := range entries {
		entry, found, err := Get(fsys, path, table, want.Key, 1000)
		if err != nil || !found || !bytes.Equal(entry.Value, want.Value) {
			t.Fatalf("Get(%s) = %q, %v, %v; want %q", want.Key, entry.Value, found, err, want.Value)
		}
		// The odd keys between them are absent.
		missing := fmt.Sprintf("key-%05d", want.Sequence*2+1)
		if _, found, err := Get(fsys, path, table, []byte(missing), 1000); err != nil || found {
			t.Fatalf("Get(%s) = %v, %v; want not found", missing, found, err)
		}
	}
}

func TestGetRejectsCorruption(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(t *testing.T, data []byte) []byte
	}{
		{"data block byte", func(t *testing.T, data []byte) []byte {
			// The first key byte of the first entry.
			data[headerSize+frameLengthSize+entryFixedSize] ^= 0xFF
			return data
		}},
		{"index byte", func(t *testing.T, data []byte) []byte {
			footer := mustDecodeFooter(t, data)
			data[footer.IndexOffset+frameLengthSize+indexFixedSize] ^= 0xFF
			return data
		}},
		{"footer byte", func(t *testing.T, data []byte) []byte {
			data[len(data)-1] ^= 0xFF
			return data
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fsys, dir := newTestSSTableDir(t)
			table := mustCreateTable(t, fsys, dir, 1, 1, []Entry{putEntry(1, "apple", "red")})
			path := finalTablePath(t, dir, 1)
			overwriteTestFile(t, fsys, path, test.mutate(t, readTestFile(t, fsys, path)))

			if _, _, err := Get(fsys, path, table, []byte("apple"), 10); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("Get = %v, want ErrCorrupt", err)
			}
		})
	}
}

func TestGetRejectsSizeMismatchAndMissingFile(t *testing.T) {
	fsys, dir := newTestSSTableDir(t)
	table := mustCreateTable(t, fsys, dir, 1, 1, []Entry{putEntry(1, "apple", "red")})
	path := finalTablePath(t, dir, 1)

	wrongSize := table
	wrongSize.FileSize++
	if _, _, err := Get(fsys, path, wrongSize, []byte("apple"), 10); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Get(wrong size) = %v, want ErrCorrupt", err)
	}

	if err := fsys.Remove(path); err != nil {
		t.Fatal(err)
	}
	if _, _, err := Get(fsys, path, table, []byte("apple"), 10); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Get(missing file) = %v, want fs.ErrNotExist", err)
	}
}
