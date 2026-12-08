package sstable

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/vedantsahu06/raftkv/internal/types"
)

func requireEntries(t *testing.T, got, want []Entry) {
	t.Helper()

	if len(got) != len(want) {
		t.Fatalf("got %d entries, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].Type != want[i].Type || got[i].Sequence != want[i].Sequence ||
			!bytes.Equal(got[i].Key, want[i].Key) || !bytes.Equal(got[i].Value, want[i].Value) {
			t.Fatalf("entry %d = {%s seq %d key %q value %q}, want {%s seq %d key %q value %q}", i,
				got[i].Type, got[i].Sequence, got[i].Key, got[i].Value,
				want[i].Type, want[i].Sequence, want[i].Key, want[i].Value)
		}
	}
}

func TestReadEntriesRoundTrip(t *testing.T) {
	fsys, dir := newTestSSTableDir(t)
	entries := []Entry{
		putEntry(5, "apple", "red"),
		putEntry(2, "apple", "green"),
		deleteEntry(4, "banana"),
		putEntry(3, "cherry", ""),
		putEntry(1, "date", "brown"),
	}
	created := mustCreateTable(t, fsys, dir, 1, 7, entries)

	metadata, got, err := ReadEntries(fsys, finalTablePath(t, dir, 1))
	if err != nil {
		t.Fatalf("ReadEntries: %v", err)
	}
	if !metadata.Equal(created) {
		t.Fatalf("metadata = %+v, want %+v", metadata, created)
	}
	requireEntries(t, got, entries)
}

// TestReadEntriesSpansManyBlocks uses enough data for several 4 KiB data
// blocks, so the block-to-block walk is exercised.
func TestReadEntriesSpansManyBlocks(t *testing.T) {
	fsys, dir := newTestSSTableDir(t)
	var entries []Entry
	for i := 1; i <= 300; i++ {
		entries = append(entries, putEntry(types.Sequence(i), fmt.Sprintf("key-%05d", i), strings.Repeat("v", 100)))
	}
	mustCreateTable(t, fsys, dir, 2, 1, entries)

	data := readTestFile(t, fsys, finalTablePath(t, dir, 2))
	if blocks := len(parseTestIndex(t, data)); blocks < 3 {
		t.Fatalf("test table has %d data blocks, want at least 3", blocks)
	}

	_, got, err := ReadEntries(fsys, finalTablePath(t, dir, 2))
	if err != nil {
		t.Fatalf("ReadEntries: %v", err)
	}
	requireEntries(t, got, entries)
}

func TestReadEntriesRejectsCorruptTable(t *testing.T) {
	fsys, dir := newTestSSTableDir(t)
	mustCreateTable(t, fsys, dir, 1, 1, []Entry{putEntry(1, "key", "value")})
	path := finalTablePath(t, dir, 1)

	data := readTestFile(t, fsys, path)
	data[headerSize+frameLengthSize+entryFixedSize] ^= 0xFF // first key byte
	overwriteTestFile(t, fsys, path, data)

	_, _, err := ReadEntries(fsys, path)
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("ReadEntries error = %v, want ErrCorrupt", err)
	}
}

func TestReadEntriesRejectsTemporaryName(t *testing.T) {
	fsys, dir := newTestSSTableDir(t)

	_, _, err := ReadEntries(fsys, tempTablePath(t, dir, 1))
	if !errors.Is(err, ErrInvalidName) {
		t.Fatalf("ReadEntries error = %v, want ErrInvalidName", err)
	}
}
