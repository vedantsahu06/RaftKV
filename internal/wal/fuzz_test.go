package wal

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/vedantsahu06/raftkv/internal/platform"
	"github.com/vedantsahu06/raftkv/internal/types"
)

// The fuzz tests feed arbitrary bytes to the WAL parsers. A parser must never
// panic, and whatever it accepts must be exactly what the encoder produces:
// the on-disk format has one encoding for each record.
//
// Without -fuzz they run only the seeds, as normal tests. To fuzz, run e.g.
//
//	go test ./internal/wal -run '^$' -fuzz FuzzDecodeRecord -fuzztime 60s

func fuzzRecordSeeds() [][]byte {
	records := []Record{
		{Type: types.EntryTypePut, Sequence: 1, Key: []byte("k"), Value: []byte("v")},
		{Type: types.EntryTypePut, Sequence: 2, Key: []byte("key"), Value: nil},
		{Type: types.EntryTypeDelete, Sequence: 3, Key: []byte("gone")},
		{Type: types.EntryTypePut, Sequence: 1 << 40, Key: bytes.Repeat([]byte("x"), 300), Value: bytes.Repeat([]byte("y"), 1000)},
	}
	var seeds [][]byte
	for _, record := range records {
		frame, err := EncodeRecord(record)
		if err != nil {
			panic(err)
		}
		seeds = append(seeds, frame)
	}
	return seeds
}

func FuzzDecodeRecord(f *testing.F) {
	for _, seed := range fuzzRecordSeeds() {
		f.Add(seed)
	}
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, frame []byte) {
		record, err := DecodeRecord(frame)
		if err != nil {
			return
		}
		encoded, err := EncodeRecord(record)
		if err != nil {
			t.Fatalf("DecodeRecord accepted a record EncodeRecord rejects: %v", err)
		}
		if !bytes.Equal(encoded, frame) {
			t.Fatalf("decode/encode round trip changed the frame:\n got %x\nwant %x", encoded, frame)
		}
	})
}

func FuzzDecodeSegmentHeader(f *testing.F) {
	for _, id := range []types.SegmentID{1, 2, 1 << 50} {
		header, err := EncodeSegmentHeader(id)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(header)
	}
	f.Fuzz(func(t *testing.T, header []byte) {
		id, err := DecodeSegmentHeader(header)
		if err != nil {
			return
		}
		encoded, err := EncodeSegmentHeader(id)
		if err != nil {
			t.Fatalf("DecodeSegmentHeader accepted ID %d that EncodeSegmentHeader rejects: %v", id, err)
		}
		if !bytes.Equal(encoded, header) {
			t.Fatalf("round trip changed the header:\n got %x\nwant %x", encoded, header)
		}
	})
}

// FuzzReadSegment reads arbitrary contents of segment file 1. What it returns
// as valid must be the header followed by exactly the returned records.
func FuzzReadSegment(f *testing.F) {
	header, err := EncodeSegmentHeader(1)
	if err != nil {
		f.Fatal(err)
	}
	segment := bytes.Clone(header)
	for _, frame := range fuzzRecordSeeds()[:3] {
		segment = append(segment, frame...)
	}
	f.Add(header)
	f.Add(segment)
	f.Add(segment[:len(segment)-5]) // torn final record

	root := filepath.Join(f.TempDir(), "db")
	if err := os.Mkdir(root, 0o700); err != nil {
		f.Fatal(err)
	}
	fsys, err := platform.New(root)
	if err != nil {
		f.Skipf("test environment is not supported: %v", err)
	}
	name, err := SegmentFileName(1)
	if err != nil {
		f.Fatal(err)
	}
	path := filepath.Join(root, name)

	f.Fuzz(func(t *testing.T, contents []byte) {
		if err := os.WriteFile(path, contents, 0o600); err != nil {
			t.Fatal(err)
		}
		result, err := ReadSegment(fsys, path)
		if err != nil {
			return
		}
		if result.ValidLength < int64(len(header)) || result.ValidLength > int64(len(contents)) {
			t.Fatalf("ValidLength %d outside [%d, %d]", result.ValidLength, len(header), len(contents))
		}
		rebuilt := bytes.Clone(header)
		for _, record := range result.Records {
			frame, err := EncodeRecord(record)
			if err != nil {
				t.Fatalf("ReadSegment returned a record EncodeRecord rejects: %v", err)
			}
			rebuilt = append(rebuilt, frame...)
		}
		if !bytes.Equal(rebuilt, contents[:result.ValidLength]) {
			t.Fatalf("the returned records do not match the valid prefix of the file")
		}
	})
}
