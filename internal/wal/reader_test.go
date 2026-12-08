package wal

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"slices"
	"testing"

	"github.com/vedantsahu06/raftkv/internal/filesystem"
	"github.com/vedantsahu06/raftkv/internal/kverr"
	"github.com/vedantsahu06/raftkv/internal/types"
)

func encodeTestRecord(t *testing.T, entryType types.EntryType, sequence types.Sequence, key, value string) []byte {
	t.Helper()

	frame, err := EncodeRecord(Record{Type: entryType, Sequence: sequence, Key: []byte(key), Value: []byte(value)})
	if err != nil {
		t.Fatalf("EncodeRecord(seq %d): %v", sequence, err)
	}
	return frame
}

func testSegmentBytes(t *testing.T, id types.SegmentID, frames ...[]byte) []byte {
	t.Helper()

	header, err := EncodeSegmentHeader(id)
	if err != nil {
		t.Fatalf("EncodeSegmentHeader(%d): %v", id, err)
	}
	contents := slices.Clone(header)
	for _, frame := range frames {
		contents = append(contents, frame...)
	}
	return contents
}

func writeTestSegment(t *testing.T, fsys filesystem.FS, dir string, id types.SegmentID, contents []byte) string {
	t.Helper()

	name, err := SegmentFileName(id)
	if err != nil {
		t.Fatalf("SegmentFileName(%d): %v", id, err)
	}
	path := filepath.Join(dir, name)
	writeTestFile(t, fsys, path, contents)
	return path
}

func requireRecord(t *testing.T, got Record, entryType types.EntryType, sequence types.Sequence, key, value string) {
	t.Helper()

	if got.Type != entryType || got.Sequence != sequence || !bytes.Equal(got.Key, []byte(key)) || !bytes.Equal(got.Value, []byte(value)) {
		t.Fatalf("record = {%s seq %d key %q value %q}, want {%s seq %d key %q value %q}",
			got.Type, got.Sequence, got.Key, got.Value, entryType, sequence, key, value)
	}
}

func TestReadSegmentHeaderOnly(t *testing.T) {
	fsys, dir := newTestWALDir(t)
	path := writeTestSegment(t, fsys, dir, 1, testSegmentBytes(t, 1))

	contents, err := ReadSegment(fsys, path)
	if err != nil {
		t.Fatalf("ReadSegment: %v", err)
	}
	if contents.ID != 1 || len(contents.Records) != 0 || contents.IncompleteTail {
		t.Fatalf("contents = %+v, want ID 1, no records, no tail", contents)
	}
	if contents.ValidLength != types.WALSegmentHeaderSize {
		t.Fatalf("ValidLength = %d, want %d", contents.ValidLength, types.WALSegmentHeaderSize)
	}
}

func TestReadSegmentRecords(t *testing.T) {
	fsys, dir := newTestWALDir(t)
	data := testSegmentBytes(t, 7,
		encodeTestRecord(t, types.EntryTypePut, 5, "alpha", "one"),
		encodeTestRecord(t, types.EntryTypeDelete, 6, "beta", ""),
		encodeTestRecord(t, types.EntryTypePut, 7, "gamma", ""),
	)
	path := writeTestSegment(t, fsys, dir, 7, data)

	contents, err := ReadSegment(fsys, path)
	if err != nil {
		t.Fatalf("ReadSegment: %v", err)
	}
	if contents.ID != 7 || contents.IncompleteTail {
		t.Fatalf("ID = %d, IncompleteTail = %v; want 7, false", contents.ID, contents.IncompleteTail)
	}
	if contents.ValidLength != int64(len(data)) {
		t.Fatalf("ValidLength = %d, want %d", contents.ValidLength, len(data))
	}
	if len(contents.Records) != 3 {
		t.Fatalf("got %d records, want 3", len(contents.Records))
	}
	requireRecord(t, contents.Records[0], types.EntryTypePut, 5, "alpha", "one")
	requireRecord(t, contents.Records[1], types.EntryTypeDelete, 6, "beta", "")
	requireRecord(t, contents.Records[2], types.EntryTypePut, 7, "gamma", "")
}

// TestReadSegmentIncompleteTailAtEveryBoundary cuts the final record at every
// possible byte. Each cut is an incomplete tail: the complete prefix is returned
// and ValidLength points at the start of the cut record.
func TestReadSegmentIncompleteTailAtEveryBoundary(t *testing.T) {
	fsys, dir := newTestWALDir(t)
	first := encodeTestRecord(t, types.EntryTypePut, 1, "key-1", "value-1")
	second := encodeTestRecord(t, types.EntryTypePut, 2, "key-2", "value-2")

	for _, complete := range [][]byte{nil, first} {
		for cut := 1; cut < len(second); cut++ {
			id := types.SegmentID(len(complete)*1000 + cut)
			data := testSegmentBytes(t, id, complete, second[:cut])
			path := writeTestSegment(t, fsys, dir, id, data)

			contents, err := ReadSegment(fsys, path)
			if err != nil {
				t.Fatalf("complete prefix %d bytes, cut %d: ReadSegment: %v", len(complete), cut, err)
			}
			if !contents.IncompleteTail {
				t.Fatalf("complete prefix %d bytes, cut %d: IncompleteTail = false, want true", len(complete), cut)
			}
			wantValid := int64(types.WALSegmentHeaderSize + len(complete))
			if contents.ValidLength != wantValid {
				t.Fatalf("complete prefix %d bytes, cut %d: ValidLength = %d, want %d", len(complete), cut, contents.ValidLength, wantValid)
			}
			wantRecords := 0
			if complete != nil {
				wantRecords = 1
			}
			if len(contents.Records) != wantRecords {
				t.Fatalf("complete prefix %d bytes, cut %d: got %d records, want %d", len(complete), cut, len(contents.Records), wantRecords)
			}
		}
	}
}

// TestReadSegmentCorruptRecordIsFatal checks that every damaged complete record
// is corruption, not an incomplete tail. The damaged record is the last one in
// the file, which is exactly where confusing the two would silently truncate a
// possibly acknowledged write.
func TestReadSegmentCorruptRecordIsFatal(t *testing.T) {
	putUint32 := func(offset int, value uint32) func([]byte) {
		return func(frame []byte) { binary.LittleEndian.PutUint32(frame[offset:], value) }
	}

	tests := []struct {
		name   string
		mutate func(frame []byte)
	}{
		{"bad checksum", func(frame []byte) { frame[len(frame)-1] ^= 0xFF }},
		{"bad value byte", func(frame []byte) { frame[len(frame)-5] ^= 0xFF }},
		{"unknown type", func(frame []byte) { frame[recordTypeOffset] = 9 }},
		{"nonzero flags", func(frame []byte) { frame[recordFlagsOffset] = 1 }},
		{"nonzero reserved", func(frame []byte) { frame[recordReservedOffset+1] = 1 }},
		{"zero sequence", func(frame []byte) { binary.LittleEndian.PutUint64(frame[recordSequenceOffset:], 0) }},
		{"key length mismatch", putUint32(recordKeyLenOffset, 4)},
		{"value length mismatch", putUint32(recordValueLenOffset, 100)},
		{"length below overhead", putUint32(recordLengthOffset, types.WALRecordOverhead-1)},
		{"length zero", putUint32(recordLengthOffset, 0)},
		{"length above maximum", putUint32(recordLengthOffset, types.MaxRecordSize+1)},
		{"length one short", func(frame []byte) {
			binary.LittleEndian.PutUint32(frame, uint32(len(frame)-1))
		}},
	}

	fsys, dir := newTestWALDir(t)
	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			frame := encodeTestRecord(t, types.EntryTypePut, 2, "key", "value")
			tt.mutate(frame)
			id := types.SegmentID(i + 1)
			path := writeTestSegment(t, fsys, dir, id, testSegmentBytes(t, id,
				encodeTestRecord(t, types.EntryTypePut, 1, "first", "value"),
				frame,
			))

			_, err := ReadSegment(fsys, path)
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("ReadSegment error = %v, want ErrCorrupt", err)
			}
		})
	}
}

func TestReadSegmentMiddleCorruptionIsFatal(t *testing.T) {
	fsys, dir := newTestWALDir(t)
	middle := encodeTestRecord(t, types.EntryTypePut, 2, "middle", "value")
	middle[len(middle)-1] ^= 0xFF
	path := writeTestSegment(t, fsys, dir, 1, testSegmentBytes(t, 1,
		encodeTestRecord(t, types.EntryTypePut, 1, "first", "value"),
		middle,
		encodeTestRecord(t, types.EntryTypePut, 3, "last", "value"),
	))

	_, err := ReadSegment(fsys, path)
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("ReadSegment error = %v, want ErrCorrupt", err)
	}
}

func TestReadSegmentSequenceOrder(t *testing.T) {
	tests := []struct {
		name      string
		sequences []types.Sequence
	}{
		{"gap", []types.Sequence{5, 7}},
		{"duplicate", []types.Sequence{5, 5}},
		{"decrease", []types.Sequence{6, 5}},
	}

	fsys, dir := newTestWALDir(t)
	for i, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var frames [][]byte
			for _, sequence := range tt.sequences {
				frames = append(frames, encodeTestRecord(t, types.EntryTypePut, sequence, "key", "value"))
			}
			id := types.SegmentID(i + 1)
			path := writeTestSegment(t, fsys, dir, id, testSegmentBytes(t, id, frames...))

			_, err := ReadSegment(fsys, path)
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("ReadSegment error = %v, want ErrCorrupt", err)
			}
		})
	}
}

func TestReadSegmentInvalidHeader(t *testing.T) {
	validHeader := testSegmentBytes(t, 1)
	badMagic := slices.Clone(validHeader)
	badMagic[0] = 'X'
	otherID := testSegmentBytes(t, 3)

	tests := []struct {
		name     string
		contents []byte
	}{
		{"empty file", nil},
		{"short header", validHeader[:types.WALSegmentHeaderSize-1]},
		{"bad magic", badMagic},
		{"header ID differs from filename", otherID},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fsys, dir := newTestWALDir(t)
			path := writeTestSegment(t, fsys, dir, 1, tt.contents)

			_, err := ReadSegment(fsys, path)
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("ReadSegment error = %v, want ErrCorrupt", err)
			}
		})
	}
}

func TestReadSegmentRejectsNonFinalName(t *testing.T) {
	fsys, dir := newTestWALDir(t)
	tempName, err := SegmentTempFileName(1)
	if err != nil {
		t.Fatal(err)
	}

	_, err = ReadSegment(fsys, filepath.Join(dir, tempName))
	if !errors.Is(err, ErrInvalidSegmentName) {
		t.Fatalf("ReadSegment error = %v, want ErrInvalidSegmentName", err)
	}
}

func TestReadSegmentMissingFileIsNotCorruption(t *testing.T) {
	fsys, dir := newTestWALDir(t)
	name, err := SegmentFileName(1)
	if err != nil {
		t.Fatal(err)
	}

	_, err = ReadSegment(fsys, filepath.Join(dir, name))
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("ReadSegment error = %v, want fs.ErrNotExist", err)
	}
	if errors.Is(err, ErrCorrupt) {
		t.Fatalf("ReadSegment error = %v, must not be classified as corruption", err)
	}
}

func TestReadSegmentDoesNotModifyFile(t *testing.T) {
	fsys, dir := newTestWALDir(t)
	second := encodeTestRecord(t, types.EntryTypePut, 2, "key", "value")
	data := testSegmentBytes(t, 1, encodeTestRecord(t, types.EntryTypePut, 1, "key", "value"), second[:10])
	path := writeTestSegment(t, fsys, dir, 1, data)

	if _, err := ReadSegment(fsys, path); err != nil {
		t.Fatalf("ReadSegment: %v", err)
	}
	if got := readTestFile(t, fsys, path); !bytes.Equal(got, data) {
		t.Fatal("ReadSegment changed the segment file")
	}
}

// writeTailSegment writes a segment with one complete record followed by a cut
// record and returns its path, its complete prefix and its ValidLength.
func writeTailSegment(t *testing.T, fsys filesystem.FS, dir string) (string, []byte, int64) {
	t.Helper()

	complete := testSegmentBytes(t, 1, encodeTestRecord(t, types.EntryTypePut, 1, "key", "value"))
	second := encodeTestRecord(t, types.EntryTypePut, 2, "key", "value")
	path := writeTestSegment(t, fsys, dir, 1, append(slices.Clone(complete), second[:10]...))

	contents, err := ReadSegment(fsys, path)
	if err != nil {
		t.Fatalf("ReadSegment: %v", err)
	}
	if !contents.IncompleteTail {
		t.Fatal("test segment has no incomplete tail")
	}
	return path, complete, contents.ValidLength
}

func TestTruncateTail(t *testing.T) {
	realFS, dir := newTestWALDir(t)
	path, complete, validLength := writeTailSegment(t, realFS, dir)
	fsys := &faultFS{FS: realFS}

	if err := TruncateTail(fsys, path, validLength); err != nil {
		t.Fatalf("TruncateTail: %v", err)
	}

	wantCalls := []string{"openfile", "file.truncate", "file.sync", "file.close"}
	if !slices.Equal(fsys.calls, wantCalls) {
		t.Fatalf("calls = %v, want %v", fsys.calls, wantCalls)
	}
	if got := readTestFile(t, realFS, path); !bytes.Equal(got, complete) {
		t.Fatalf("file after truncation has %d bytes, want the %d-byte complete prefix", len(got), len(complete))
	}

	contents, err := ReadSegment(realFS, path)
	if err != nil {
		t.Fatalf("ReadSegment after truncation: %v", err)
	}
	if contents.IncompleteTail || len(contents.Records) != 1 {
		t.Fatalf("after truncation: IncompleteTail = %v, records = %d; want false, 1", contents.IncompleteTail, len(contents.Records))
	}
}

func TestTruncateTailRejectsInvalidLength(t *testing.T) {
	realFS, dir := newTestWALDir(t)
	path, _, _ := writeTailSegment(t, realFS, dir)
	before := readTestFile(t, realFS, path)
	size := int64(len(before))

	for _, length := range []int64{-1, 0, types.WALSegmentHeaderSize - 1, size, size + 1} {
		t.Run(fmt.Sprintf("length %d", length), func(t *testing.T) {
			err := TruncateTail(realFS, path, length)
			if !errors.Is(err, kverr.ErrInvalidArgument) {
				t.Fatalf("TruncateTail error = %v, want ErrInvalidArgument", err)
			}
			if got := readTestFile(t, realFS, path); !bytes.Equal(got, before) {
				t.Fatal("rejected TruncateTail changed the file")
			}
		})
	}
}

func TestTruncateTailFailures(t *testing.T) {
	injected := errors.New("injected failure")

	tests := []struct {
		name      string
		configure func(*faultFS)
		wantCalls []string
		unchanged bool
	}{
		{
			name:      "open fails",
			configure: func(f *faultFS) { f.openErr = injected },
			wantCalls: []string{"openfile"},
			unchanged: true,
		},
		{
			name:      "truncate fails",
			configure: func(f *faultFS) { f.truncateErr = injected },
			wantCalls: []string{"openfile", "file.truncate", "file.close"},
			unchanged: true,
		},
		{
			// The truncation may or may not be durable. The error tells
			// recovery that it must not report success.
			name:      "sync fails",
			configure: func(f *faultFS) { f.syncErr = injected },
			wantCalls: []string{"openfile", "file.truncate", "file.sync", "file.close"},
		},
		{
			name:      "close fails",
			configure: func(f *faultFS) { f.closeErr = injected },
			wantCalls: []string{"openfile", "file.truncate", "file.sync", "file.close"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			realFS, dir := newTestWALDir(t)
			path, _, validLength := writeTailSegment(t, realFS, dir)
			before := readTestFile(t, realFS, path)
			fsys := &faultFS{FS: realFS}
			tt.configure(fsys)

			err := TruncateTail(fsys, path, validLength)
			if !errors.Is(err, injected) {
				t.Fatalf("TruncateTail error = %v, want the injected failure", err)
			}
			if !slices.Equal(fsys.calls, tt.wantCalls) {
				t.Fatalf("calls = %v, want %v", fsys.calls, tt.wantCalls)
			}
			if tt.unchanged {
				if got := readTestFile(t, realFS, path); !bytes.Equal(got, before) {
					t.Fatal("failed TruncateTail changed the file")
				}
			}
		})
	}
}

func TestListSegments(t *testing.T) {
	fsys, dir := newTestWALDir(t)
	for _, id := range []types.SegmentID{3, 1, 2} {
		writeTestSegment(t, fsys, dir, id, testSegmentBytes(t, id))
	}
	tempName, err := SegmentTempFileName(4)
	if err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, fsys, filepath.Join(dir, tempName), testSegmentBytes(t, 4))
	writeTestFile(t, fsys, filepath.Join(dir, "notes.txt"), []byte("not a WAL artifact"))

	ids, err := ListSegments(fsys, dir)
	if err != nil {
		t.Fatalf("ListSegments: %v", err)
	}
	if want := []types.SegmentID{1, 2, 3}; !slices.Equal(ids, want) {
		t.Fatalf("ListSegments = %v, want %v", ids, want)
	}
}

func TestListSegmentsEmpty(t *testing.T) {
	fsys, dir := newTestWALDir(t)

	ids, err := ListSegments(fsys, dir)
	if err != nil {
		t.Fatalf("ListSegments: %v", err)
	}
	if len(ids) != 0 {
		t.Fatalf("ListSegments = %v, want none", ids)
	}
}

func TestListSegmentsRejectsUnexplainedWALEntries(t *testing.T) {
	finalName, err := SegmentFileName(1)
	if err != nil {
		t.Fatal(err)
	}
	tempName, err := SegmentTempFileName(1)
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name  string
		entry string
		isDir bool
	}{
		{"short ID", "wal-1.wal", false},
		{"wrong suffix", "wal-00000000000000000001.log", false},
		{"zero ID", "wal-00000000000000000000.wal", false},
		{"directory with final name", finalName, true},
		{"directory with temp name", tempName, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fsys, dir := newTestWALDir(t)
			path := filepath.Join(dir, tt.entry)
			if tt.isDir {
				if err := fsys.Mkdir(path, 0o700); err != nil {
					t.Fatalf("Mkdir(%q): %v", path, err)
				}
			} else {
				writeTestFile(t, fsys, path, []byte("x"))
			}

			_, err := ListSegments(fsys, dir)
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("ListSegments error = %v, want ErrCorrupt", err)
			}
		})
	}
}
