package sstable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"testing"

	"github.com/vedantsahu06/raftkv/internal/kverr"
	"github.com/vedantsahu06/raftkv/internal/types"
)

func TestValidateFileExpectedMetadata(t *testing.T) {
	fsys, dir := newTestSSTableDir(t)
	metadata := mustCreateTable(t, fsys, dir, 17, 3, []Entry{
		putEntry(5, "b", "one"),
		deleteEntry(2, "b"),
		putEntry(4, "c", "two"),
	})
	path := finalTablePath(t, dir, 17)

	if _, err := ValidateFile(fsys, path, &metadata); err != nil {
		t.Fatalf("ValidateFile: %v", err)
	}

	tests := []struct {
		name   string
		mutate func(*Metadata)
	}{
		{name: "ID", mutate: func(m *Metadata) {
			m.ID = 18
			m.Filename = "sstable-000018.sst"
		}},
		{name: "checksum", mutate: func(m *Metadata) { m.Checksum++ }},
		{name: "file size", mutate: func(m *Metadata) { m.FileSize++ }},
		{name: "smallest key", mutate: func(m *Metadata) { m.SmallestKey = []byte("a") }},
		{name: "largest key", mutate: func(m *Metadata) { m.LargestKey = []byte("d") }},
		{name: "minimum sequence", mutate: func(m *Metadata) { m.MinSequence = 1 }},
		{name: "maximum sequence", mutate: func(m *Metadata) { m.MaxSequence = 6 }},
		{name: "source WAL", mutate: func(m *Metadata) { m.SourceWALSegmentID = 4 }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			expected := metadata.Clone()
			tt.mutate(&expected)
			if err := expected.Validate(); err != nil {
				t.Fatalf("mutated expected metadata is not schema-valid: %v", err)
			}
			if _, err := ValidateFile(fsys, path, &expected); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("ValidateFile(%s) = %v, want ErrCorrupt", tt.name, err)
			}
		})
	}

	t.Run("invalid expected metadata", func(t *testing.T) {
		expected := metadata.Clone()
		expected.Level = 1
		if _, err := ValidateFile(fsys, path, &expected); !errors.Is(err, kverr.ErrInvalidArgument) {
			t.Fatalf("ValidateFile(invalid expected) = %v, want ErrInvalidArgument", err)
		}
	})
}

func TestValidateFileRejectsCorruption(t *testing.T) {
	fsys, dir := newTestSSTableDir(t)
	metadata := mustCreateTable(t, fsys, dir, 17, 3, []Entry{
		putEntry(2, "a", "one"),
		putEntry(1, "b", "two"),
	})
	path := finalTablePath(t, dir, 17)
	valid := readTestFile(t, fsys, path)
	footer := mustDecodeFooter(t, valid)
	index := parseTestIndex(t, valid)
	firstBlock := index[0]
	firstBlockPayloadLength := binary.LittleEndian.Uint32(valid[firstBlock.BlockOffset : firstBlock.BlockOffset+frameLengthSize])

	tests := []struct {
		name   string
		mutate func([]byte)
	}{
		{name: "header magic", mutate: func(data []byte) { data[headerMagicOffset] = 'X' }},
		{name: "header checksum", mutate: func(data []byte) { data[headerCRCOffset] ^= 0xff }},
		{name: "data payload", mutate: func(data []byte) { data[firstBlock.BlockOffset+frameLengthSize] ^= 0xff }},
		{name: "data block checksum", mutate: func(data []byte) {
			crcOffset := firstBlock.BlockOffset + frameLengthSize + uint64(firstBlockPayloadLength)
			data[crcOffset] ^= 0xff
		}},
		{name: "data block length", mutate: func(data []byte) {
			binary.LittleEndian.PutUint32(data[firstBlock.BlockOffset:], firstBlockPayloadLength+1)
		}},
		{name: "index payload", mutate: func(data []byte) {
			data[footer.IndexOffset+frameLengthSize] ^= 0xff
		}},
		{name: "index frame checksum", mutate: func(data []byte) {
			crcOffset := footer.IndexOffset + uint64(footer.IndexLength) - frameCRCSize
			data[crcOffset] ^= 0xff
		}},
		{name: "metadata payload", mutate: func(data []byte) {
			data[footer.MetadataOffset+frameLengthSize] ^= 0xff
		}},
		{name: "metadata frame checksum", mutate: func(data []byte) {
			crcOffset := footer.MetadataOffset + uint64(footer.MetadataLength) - frameCRCSize
			data[crcOffset] ^= 0xff
		}},
		{name: "footer magic", mutate: func(data []byte) { data[len(data)-footerSize] = 'X' }},
		{name: "footer checksum", mutate: func(data []byte) { data[len(data)-footerCRCSize] ^= 0xff }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mutated := bytes.Clone(valid)
			tt.mutate(mutated)
			overwriteTestFile(t, fsys, path, mutated)
			if _, err := ValidateFile(fsys, path, &metadata); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("ValidateFile(%s) = %v, want ErrCorrupt", tt.name, err)
			}
		})
	}
}

func TestValidateFileFooterLayout(t *testing.T) {
	fsys, dir := newTestSSTableDir(t)
	mustCreateTable(t, fsys, dir, 17, 3, []Entry{putEntry(1, "a", "x")})
	path := finalTablePath(t, dir, 17)
	valid := readTestFile(t, fsys, path)
	footer := mustDecodeFooter(t, valid)

	tests := []struct {
		name   string
		mutate func(*footerFields)
	}{
		{name: "index offset inside header", mutate: func(f *footerFields) { f.IndexOffset = headerSize - 1 }},
		{name: "no data block space", mutate: func(f *footerFields) { f.IndexOffset = headerSize }},
		{name: "index length zero", mutate: func(f *footerFields) { f.IndexLength = 0 }},
		{name: "metadata gap", mutate: func(f *footerFields) { f.MetadataOffset++ }},
		{name: "metadata length zero", mutate: func(f *footerFields) { f.MetadataLength = 0 }},
		{name: "metadata length too large", mutate: func(f *footerFields) { f.MetadataLength++ }},
		{name: "metadata overlaps index", mutate: func(f *footerFields) { f.MetadataOffset-- }},
		{name: "reserved nonzero", mutate: func(f *footerFields) {
			// Reserved is not part of footerFields; it is mutated separately below.
			f.MetadataOffset = footer.MetadataOffset
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.name == "reserved nonzero" {
				mutated := bytes.Clone(valid)
				binary.LittleEndian.PutUint32(mutated[len(mutated)-footerSize+footerReservedOffset:], 1)
				checksum := crc32Checksum(mutated[len(mutated)-footerSize : len(mutated)-footerCRCSize])
				binary.LittleEndian.PutUint32(mutated[len(mutated)-footerCRCSize:], checksum)
				overwriteTestFile(t, fsys, path, mutated)
			} else {
				mutated := rewriteFooter(t, valid, tt.mutate)
				overwriteTestFile(t, fsys, path, mutated)
			}
			if _, err := ValidateFile(fsys, path, nil); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("ValidateFile(%s) = %v, want ErrCorrupt", tt.name, err)
			}
		})
	}
}

func TestValidateFileIndexProblems(t *testing.T) {
	fsys, dir := newTestSSTableDir(t)
	large := bytes.Repeat([]byte("v"), 3000)
	entries := []Entry{
		{Type: types.EntryTypePut, Sequence: 4, Key: []byte("a"), Value: bytes.Clone(large)},
		{Type: types.EntryTypePut, Sequence: 3, Key: []byte("b"), Value: bytes.Clone(large)},
		{Type: types.EntryTypePut, Sequence: 2, Key: []byte("c"), Value: bytes.Clone(large)},
		{Type: types.EntryTypePut, Sequence: 1, Key: []byte("d"), Value: bytes.Clone(large)},
	}
	mustCreateTable(t, fsys, dir, 18, 4, entries)
	path := finalTablePath(t, dir, 18)
	valid := readTestFile(t, fsys, path)
	index := parseTestIndex(t, valid)
	if len(index) != 4 {
		t.Fatalf("index has %d entries, want 4", len(index))
	}

	tests := []struct {
		name   string
		mutate func([]byte)
	}{
		{name: "first block offset", mutate: func(payload []byte) {
			binary.LittleEndian.PutUint64(payload[indexBlockOffsetOffset:], index[0].BlockOffset+1)
		}},
		{name: "second block offset", mutate: func(payload []byte) {
			secondEntry := indexFixedSize + len(index[0].FirstKey)
			binary.LittleEndian.PutUint64(payload[secondEntry+indexBlockOffsetOffset:], index[1].BlockOffset+1)
		}},
		{name: "first block length", mutate: func(payload []byte) {
			binary.LittleEndian.PutUint32(payload[indexBlockTotalLenOffset:], index[0].BlockTotalLen+1)
		}},
		{name: "first key mismatch", mutate: func(payload []byte) {
			payload[indexFixedSize] = 'z'
		}},
		{name: "first keys not increasing", mutate: func(payload []byte) {
			secondEntry := indexFixedSize + len(index[0].FirstKey)
			payload[secondEntry+indexFixedSize] = 'a'
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mutated := rewriteIndexPayload(t, valid, tt.mutate)
			overwriteTestFile(t, fsys, path, mutated)
			if _, err := ValidateFile(fsys, path, nil); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("ValidateFile(%s) = %v, want ErrCorrupt", tt.name, err)
			}
		})
	}
}

func TestValidateFileMetadataProblems(t *testing.T) {
	fsys, dir := newTestSSTableDir(t)
	mustCreateTable(t, fsys, dir, 17, 3, []Entry{
		putEntry(5, "a", "one"),
		putEntry(3, "a", "two"),
		putEntry(4, "b", "bee"),
	})
	path := finalTablePath(t, dir, 17)
	valid := readTestFile(t, fsys, path)

	tests := []struct {
		name   string
		mutate func([]byte)
	}{
		{name: "version", mutate: func(payload []byte) {
			binary.LittleEndian.PutUint16(payload[metadataVersionOffset:], 2)
		}},
		{name: "flags", mutate: func(payload []byte) {
			binary.LittleEndian.PutUint16(payload[metadataFlagsOffset:], 1)
		}},
		{name: "ID", mutate: func(payload []byte) {
			binary.LittleEndian.PutUint64(payload[metadataIDOffset:], 18)
		}},
		{name: "source generation", mutate: func(payload []byte) {
			binary.LittleEndian.PutUint64(payload[metadataSourceGenerationOffset:], 4)
			binary.LittleEndian.PutUint64(payload[metadataSourceWALOffset:], 4)
		}},
		{name: "entry count", mutate: func(payload []byte) {
			binary.LittleEndian.PutUint64(payload[metadataEntryCountOffset:], 4)
		}},
		{name: "block count", mutate: func(payload []byte) {
			binary.LittleEndian.PutUint32(payload[metadataDataBlockCountOffset:], 2)
			binary.LittleEndian.PutUint32(payload[metadataIndexEntryCountOffset:], 2)
		}},
		{name: "index count", mutate: func(payload []byte) {
			binary.LittleEndian.PutUint32(payload[metadataIndexEntryCountOffset:], 2)
		}},
		{name: "sequence bounds", mutate: func(payload []byte) {
			binary.LittleEndian.PutUint64(payload[metadataSmallestSequenceOffset:], 6)
			binary.LittleEndian.PutUint64(payload[metadataLargestSequenceOffset:], 5)
		}},
		{name: "smallest sequence mismatch", mutate: func(payload []byte) {
			binary.LittleEndian.PutUint64(payload[metadataSmallestSequenceOffset:], 2)
		}},
		{name: "largest sequence mismatch", mutate: func(payload []byte) {
			binary.LittleEndian.PutUint64(payload[metadataLargestSequenceOffset:], 6)
		}},
		{name: "smallest key mismatch", mutate: func(payload []byte) {
			payload[metadataPrefixSize] = 'b'
		}},
		{name: "largest key mismatch", mutate: func(payload []byte) {
			payload[metadataPrefixSize+1] = 'z'
		}},
		{name: "smallest key length", mutate: func(payload []byte) {
			binary.LittleEndian.PutUint32(payload[metadataSmallestKeyLenOffset:], 2)
		}},
		{name: "largest key length", mutate: func(payload []byte) {
			binary.LittleEndian.PutUint32(payload[metadataLargestKeyLenOffset:], 2)
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mutated := rewriteMetadataPayload(t, valid, tt.mutate)
			overwriteTestFile(t, fsys, path, mutated)
			if _, err := ValidateFile(fsys, path, nil); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("ValidateFile(%s) = %v, want ErrCorrupt", tt.name, err)
			}
		})
	}
}

func TestValidateFileWholeFileChecksum(t *testing.T) {
	fsys, dir := newTestSSTableDir(t)
	metadata := mustCreateTable(t, fsys, dir, 17, 3, []Entry{
		putEntry(1, "a", "one"),
	})
	path := finalTablePath(t, dir, 17)
	contents := readTestFile(t, fsys, path)

	actual, err := ValidateFile(fsys, path, nil)
	if err != nil {
		t.Fatalf("ValidateFile: %v", err)
	}
	wantChecksum := crc32.Checksum(contents, castagnoliTable)
	if actual.Checksum != wantChecksum {
		t.Fatalf("whole-file checksum %#08x, want CRC32C over the file bytes %#08x", actual.Checksum, wantChecksum)
	}

	// A checksum that does not describe the actual file must be rejected even
	// when every other expected field matches.
	expected := metadata.Clone()
	expected.Checksum ^= 0xff
	if err := expected.Validate(); err != nil {
		t.Fatalf("mutated expected metadata is not schema-valid: %v", err)
	}
	if _, err := ValidateFile(fsys, path, &expected); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("ValidateFile(wrong checksum) = %v, want ErrCorrupt", err)
	}
}

func TestValidateFileRejectsTemporaryName(t *testing.T) {
	fsys, dir := newTestSSTableDir(t)
	mustCreateTable(t, fsys, dir, 17, 3, []Entry{putEntry(1, "a", "x")})
	finalPath := finalTablePath(t, dir, 17)
	tempPath := tempTablePath(t, dir, 17)
	writeTestFile(t, fsys, tempPath, readTestFile(t, fsys, finalPath))

	if _, err := ValidateFile(fsys, tempPath, nil); !errors.Is(err, ErrInvalidName) {
		t.Fatalf("ValidateFile(temp name) = %v, want ErrInvalidName", err)
	}

	scan, err := ScanIDs(fsys, dir)
	if err != nil {
		t.Fatalf("ScanIDs: %v", err)
	}
	if scan.Highest != 17 {
		t.Fatalf("ScanIDs highest %d, want 17", scan.Highest)
	}
}

func TestValidateFileRejectsKeySplitAcrossBlocks(t *testing.T) {
	fsys, dir := newTestSSTableDir(t)
	blockOne := encodeRawEntryPayload(
		putEntry(2, "a", "x"),
		putEntry(1, "b", "y"),
	)
	blockTwo := encodeRawEntryPayload(
		putEntry(1, "b", "z"),
	)
	metadataPayload, err := encodeMetadataPayload(metadataBlock{
		ID:                 30,
		SourceGenerationID: 9,
		SourceWALSegmentID: 9,
		EntryCount:         3,
		DataBlockCount:     2,
		IndexEntryCount:    2,
		SmallestSequence:   1,
		LargestSequence:    2,
		SmallestKey:        []byte("a"),
		LargestKey:         []byte("b"),
	})
	if err != nil {
		t.Fatalf("encodeMetadataPayload: %v", err)
	}
	path, _ := writeRawSSTable(t, fsys, dir, rawSSTableSpec{
		ID:                 30,
		SourceWALSegmentID: 9,
		BlockPayloads:      [][]byte{blockOne, blockTwo},
		FirstKeys:          [][]byte{[]byte("a"), []byte("b")},
		MetadataPayload:    metadataPayload,
	})

	if _, err := ValidateFile(fsys, path, nil); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("ValidateFile(key split) = %v, want ErrCorrupt", err)
	}
}

func TestValidateFileRejectsIndexFirstKeyMismatch(t *testing.T) {
	fsys, dir := newTestSSTableDir(t)
	block := encodeRawEntryPayload(putEntry(1, "a", "x"))
	metadataPayload, err := encodeMetadataPayload(metadataBlock{
		ID:                 31,
		SourceGenerationID: 9,
		SourceWALSegmentID: 9,
		EntryCount:         1,
		DataBlockCount:     1,
		IndexEntryCount:    1,
		SmallestSequence:   1,
		LargestSequence:    1,
		SmallestKey:        []byte("a"),
		LargestKey:         []byte("a"),
	})
	if err != nil {
		t.Fatalf("encodeMetadataPayload: %v", err)
	}
	path, _ := writeRawSSTable(t, fsys, dir, rawSSTableSpec{
		ID:                 31,
		SourceWALSegmentID: 9,
		BlockPayloads:      [][]byte{block},
		FirstKeys:          [][]byte{[]byte("b")},
		MetadataPayload:    metadataPayload,
	})

	if _, err := ValidateFile(fsys, path, nil); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("ValidateFile(index first key) = %v, want ErrCorrupt", err)
	}
}

func TestValidateFileRejectsInvalidRawEntries(t *testing.T) {
	tests := []struct {
		name  string
		entry Entry
	}{
		{name: "invalid type", entry: Entry{Type: types.EntryType(3), Sequence: 1, Key: []byte("a")}},
		{name: "delete with value", entry: testEntry(types.EntryTypeDelete, 1, "a", "x")},
		{name: "zero sequence", entry: putEntry(0, "a", "x")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fsys, dir := newTestSSTableDir(t)
			block := encodeRawEntryPayload(tt.entry)
			metadataPayload, err := encodeMetadataPayload(metadataBlock{
				ID:                 32,
				SourceGenerationID: 9,
				SourceWALSegmentID: 9,
				EntryCount:         1,
				DataBlockCount:     1,
				IndexEntryCount:    1,
				SmallestSequence:   1,
				LargestSequence:    1,
				SmallestKey:        []byte("a"),
				LargestKey:         []byte("a"),
			})
			if err != nil {
				t.Fatalf("encodeMetadataPayload: %v", err)
			}
			path, _ := writeRawSSTable(t, fsys, dir, rawSSTableSpec{
				ID:                 32,
				SourceWALSegmentID: 9,
				BlockPayloads:      [][]byte{block},
				FirstKeys:          [][]byte{[]byte("a")},
				MetadataPayload:    metadataPayload,
			})
			if _, err := ValidateFile(fsys, path, nil); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("ValidateFile(%s) = %v, want ErrCorrupt", tt.name, err)
			}
		})
	}
}

func TestValidateFileRejectsRawKeyOrdering(t *testing.T) {
	fsys, dir := newTestSSTableDir(t)
	block := encodeRawEntryPayload(
		putEntry(1, "a", "x"),
		putEntry(2, "a", "y"),
	)
	metadataPayload, err := encodeMetadataPayload(metadataBlock{
		ID:                 33,
		SourceGenerationID: 9,
		SourceWALSegmentID: 9,
		EntryCount:         2,
		DataBlockCount:     1,
		IndexEntryCount:    1,
		SmallestSequence:   1,
		LargestSequence:    2,
		SmallestKey:        []byte("a"),
		LargestKey:         []byte("a"),
	})
	if err != nil {
		t.Fatalf("encodeMetadataPayload: %v", err)
	}
	path, _ := writeRawSSTable(t, fsys, dir, rawSSTableSpec{
		ID:                 33,
		SourceWALSegmentID: 9,
		BlockPayloads:      [][]byte{block},
		FirstKeys:          [][]byte{[]byte("a")},
		MetadataPayload:    metadataPayload,
	})
	if _, err := ValidateFile(fsys, path, nil); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("ValidateFile(key ordering) = %v, want ErrCorrupt", err)
	}
}

func TestValidateFileChecksEveryDataBlock(t *testing.T) {
	fsys, dir := newTestSSTableDir(t)
	large := bytes.Repeat([]byte("v"), 3000)
	entries := []Entry{
		{Type: types.EntryTypePut, Sequence: 4, Key: []byte("a"), Value: bytes.Clone(large)},
		{Type: types.EntryTypePut, Sequence: 3, Key: []byte("b"), Value: bytes.Clone(large)},
		{Type: types.EntryTypePut, Sequence: 2, Key: []byte("c"), Value: bytes.Clone(large)},
		{Type: types.EntryTypePut, Sequence: 1, Key: []byte("d"), Value: bytes.Clone(large)},
	}
	mustCreateTable(t, fsys, dir, 18, 4, entries)
	path := finalTablePath(t, dir, 18)
	valid := readTestFile(t, fsys, path)
	index := parseTestIndex(t, valid)
	if len(index) != 4 {
		t.Fatalf("index has %d entries, want 4", len(index))
	}

	for blockNumber, entry := range index {
		mutated := bytes.Clone(valid)
		mutated[entry.BlockOffset+frameLengthSize] ^= 0xff
		overwriteTestFile(t, fsys, path, mutated)
		if _, err := ValidateFile(fsys, path, nil); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("ValidateFile(corrupt block %d) = %v, want ErrCorrupt", blockNumber, err)
		}
	}
}

func TestValidateFileRejectsTrailingGarbage(t *testing.T) {
	fsys, dir := newTestSSTableDir(t)
	mustCreateTable(t, fsys, dir, 17, 3, []Entry{putEntry(1, "a", "x")})
	path := finalTablePath(t, dir, 17)
	contents := readTestFile(t, fsys, path)
	overwriteTestFile(t, fsys, path, append(contents, 0))

	if _, err := ValidateFile(fsys, path, nil); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("ValidateFile(trailing garbage) = %v, want ErrCorrupt", err)
	}
}

func crc32Checksum(data []byte) uint32 {
	return crc32.Checksum(data, castagnoliTable)
}
