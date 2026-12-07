package sstable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"sync"
	"testing"

	"github.com/vedantsahu06/raftkv/internal/kverr"
	"github.com/vedantsahu06/raftkv/internal/types"
)

func TestCreateAndValidate(t *testing.T) {
	fsys, dir := newTestSSTableDir(t)
	entries := []Entry{
		putEntry(5, "a", "one"),
		putEntry(3, "a", "two"),
		deleteEntry(2, "a"),
		putEntry(4, "b", "bee"),
		putEntry(1, "c", ""),
	}

	metadata := mustCreateTable(t, fsys, dir, 17, 3, entries)
	if metadata.ID != 17 {
		t.Fatalf("metadata ID %d, want 17", metadata.ID)
	}
	if metadata.Filename != "sstable-000017.sst" {
		t.Fatalf("metadata filename %q", metadata.Filename)
	}
	if metadata.Level != LevelZero {
		t.Fatalf("metadata level %d, want 0", metadata.Level)
	}
	if metadata.SourceWALSegmentID != 3 {
		t.Fatalf("metadata source WAL %d, want 3", metadata.SourceWALSegmentID)
	}
	if !bytes.Equal(metadata.SmallestKey, []byte("a")) || !bytes.Equal(metadata.LargestKey, []byte("c")) {
		t.Fatalf("metadata key bounds %q..%q", metadata.SmallestKey, metadata.LargestKey)
	}
	if metadata.MinSequence != 1 || metadata.MaxSequence != 5 {
		t.Fatalf("metadata sequence bounds %d..%d, want 1..5", metadata.MinSequence, metadata.MaxSequence)
	}
	if metadata.FileSize == 0 {
		t.Fatal("metadata file size is zero")
	}

	finalPath := finalTablePath(t, dir, 17)
	requireNotExist(t, fsys, tempTablePath(t, dir, 17))
	requireExists(t, fsys, finalPath)

	contents := readTestFile(t, fsys, finalPath)
	wantChecksum := crc32.Checksum(contents, castagnoliTable)
	if metadata.Checksum != wantChecksum {
		t.Fatalf("metadata checksum %#08x, want %#08x", metadata.Checksum, wantChecksum)
	}

	validated, err := ValidateFile(fsys, finalPath, &metadata)
	if err != nil {
		t.Fatalf("ValidateFile with expected metadata: %v", err)
	}
	if !validated.Equal(metadata) {
		t.Fatalf("validated metadata %+v does not equal created metadata %+v", validated, metadata)
	}

	withoutExpected, err := ValidateFile(fsys, finalPath, nil)
	if err != nil {
		t.Fatalf("ValidateFile without expected metadata: %v", err)
	}
	if !withoutExpected.Equal(metadata) {
		t.Fatalf("validated metadata %+v does not equal created metadata %+v", withoutExpected, metadata)
	}
}

func TestCreateExactLayout(t *testing.T) {
	fsys, dir := newTestSSTableDir(t)
	entries := []Entry{
		putEntry(2, "a", "x"),
		putEntry(1, "b", "y"),
	}
	metadata := mustCreateTable(t, fsys, dir, 17, 3, entries)
	contents := readTestFile(t, fsys, finalTablePath(t, dir, 17))

	if len(contents) != int(metadata.FileSize) {
		t.Fatalf("file length %d, metadata file_size %d", len(contents), metadata.FileSize)
	}

	// Header: magic, version, flags, IDs, CRC.
	if string(contents[headerMagicOffset:headerVersionOffset]) != headerMagic {
		t.Fatalf("header magic %q", contents[headerMagicOffset:headerVersionOffset])
	}
	if got := binary.LittleEndian.Uint16(contents[headerVersionOffset:headerFlagsOffset]); got != formatVersion {
		t.Fatalf("header version %d", got)
	}
	if got := binary.LittleEndian.Uint16(contents[headerFlagsOffset:headerIDOffset]); got != 0 {
		t.Fatalf("header flags %#x", got)
	}
	if got := binary.LittleEndian.Uint64(contents[headerIDOffset:headerSourceGenerationOffset]); got != 17 {
		t.Fatalf("header ID %d", got)
	}
	if got := binary.LittleEndian.Uint64(contents[headerSourceGenerationOffset:headerSourceWALOffset]); got != 3 {
		t.Fatalf("header source generation %d", got)
	}
	if got := binary.LittleEndian.Uint64(contents[headerSourceWALOffset:headerCRCOffset]); got != 3 {
		t.Fatalf("header source WAL %d", got)
	}
	headerChecksum := crc32.Checksum(contents[:headerCRCOffset], castagnoliTable)
	if got := binary.LittleEndian.Uint32(contents[headerCRCOffset:headerSize]); got != headerChecksum {
		t.Fatalf("header CRC %#08x, want %#08x", got, headerChecksum)
	}

	// The first data block starts immediately after the header.
	blockOffset := uint64(headerSize)
	blockLength := binary.LittleEndian.Uint32(contents[blockOffset : blockOffset+frameLengthSize])
	blockTotalLength := blockLength + frameOverhead
	blockEntries := parseTestDataBlock(t, contents, blockOffset, blockTotalLength)
	if len(blockEntries) != 2 {
		t.Fatalf("first block has %d entries, want 2", len(blockEntries))
	}
	if string(blockEntries[0].key) != "a" || blockEntries[0].sequence != 2 || blockEntries[0].entryType != types.EntryTypePut ||
		string(blockEntries[0].value) != "x" {
		t.Fatalf("first entry %+v", blockEntries[0])
	}
	if string(blockEntries[1].key) != "b" || blockEntries[1].sequence != 1 || blockEntries[1].entryType != types.EntryTypePut ||
		string(blockEntries[1].value) != "y" {
		t.Fatalf("second entry %+v", blockEntries[1])
	}

	footer := mustDecodeFooter(t, contents)
	if footer.IndexOffset != blockOffset+uint64(blockTotalLength) {
		t.Fatalf("index offset %d, want %d", footer.IndexOffset, blockOffset+uint64(blockTotalLength))
	}
	if footer.IndexOffset != uint64(headerSize+int(blockTotalLength)) {
		t.Fatalf("index offset %d does not follow the last data block", footer.IndexOffset)
	}
	indexEntries := parseTestIndex(t, contents)
	if len(indexEntries) != 1 {
		t.Fatalf("index has %d entries, want 1", len(indexEntries))
	}
	if string(indexEntries[0].FirstKey) != "a" {
		t.Fatalf("index first key %q, want a", indexEntries[0].FirstKey)
	}
	if indexEntries[0].BlockOffset != blockOffset || indexEntries[0].BlockTotalLen != blockTotalLength {
		t.Fatalf("index entry %+v, want offset %d length %d", indexEntries[0], blockOffset, blockTotalLength)
	}
	indexFrameEnd := footer.IndexOffset + uint64(footer.IndexLength)
	if indexFrameEnd != footer.MetadataOffset {
		t.Fatalf("index ends at %d, metadata offset %d", indexFrameEnd, footer.MetadataOffset)
	}

	// Metadata prefix fields.
	metadataPayloadStart := int(footer.MetadataOffset) + frameLengthSize
	metadataPayloadLength := int(footer.MetadataLength) - frameOverhead
	if metadataPayloadLength != metadataPrefixSize+1+1 {
		t.Fatalf("metadata payload length %d", metadataPayloadLength)
	}
	payload := contents[metadataPayloadStart : metadataPayloadStart+metadataPayloadLength]
	if got := binary.LittleEndian.Uint16(payload[metadataVersionOffset:metadataFlagsOffset]); got != formatVersion {
		t.Fatalf("metadata version %d", got)
	}
	if got := binary.LittleEndian.Uint16(payload[metadataFlagsOffset:metadataIDOffset]); got != 0 {
		t.Fatalf("metadata flags %#x", got)
	}
	if got := binary.LittleEndian.Uint64(payload[metadataIDOffset:metadataSourceGenerationOffset]); got != 17 {
		t.Fatalf("metadata ID %d", got)
	}
	if got := binary.LittleEndian.Uint64(payload[metadataEntryCountOffset:metadataDataBlockCountOffset]); got != 2 {
		t.Fatalf("metadata entry count %d", got)
	}
	if got := binary.LittleEndian.Uint32(payload[metadataDataBlockCountOffset:metadataIndexEntryCountOffset]); got != 1 {
		t.Fatalf("metadata block count %d", got)
	}
	if got := binary.LittleEndian.Uint32(payload[metadataIndexEntryCountOffset:metadataSmallestSequenceOffset]); got != 1 {
		t.Fatalf("metadata index count %d", got)
	}
	if got := binary.LittleEndian.Uint64(payload[metadataSmallestSequenceOffset:metadataLargestSequenceOffset]); got != 1 {
		t.Fatalf("metadata smallest sequence %d", got)
	}
	if got := binary.LittleEndian.Uint64(payload[metadataLargestSequenceOffset:metadataSmallestKeyLenOffset]); got != 2 {
		t.Fatalf("metadata largest sequence %d", got)
	}
	if got := binary.LittleEndian.Uint32(payload[metadataSmallestKeyLenOffset:metadataLargestKeyLenOffset]); got != 1 {
		t.Fatalf("metadata smallest key length %d", got)
	}
	if got := binary.LittleEndian.Uint32(payload[metadataLargestKeyLenOffset:metadataPrefixSize]); got != 1 {
		t.Fatalf("metadata largest key length %d", got)
	}
	if string(payload[metadataPrefixSize:metadataPrefixSize+1]) != "a" {
		t.Fatalf("metadata smallest key %q", payload[metadataPrefixSize:metadataPrefixSize+1])
	}
	if string(payload[metadataPrefixSize+1:]) != "b" {
		t.Fatalf("metadata largest key %q", payload[metadataPrefixSize+1:])
	}

	// Footer is the last 40 bytes.
	footerOffset := len(contents) - footerSize
	if string(contents[footerOffset:footerOffset+4]) != footerMagic {
		t.Fatalf("footer magic %q", contents[footerOffset:footerOffset+4])
	}
	if got := binary.LittleEndian.Uint16(contents[footerOffset+footerVersionOffset:]); got != formatVersion {
		t.Fatalf("footer version %d", got)
	}
	if got := binary.LittleEndian.Uint32(contents[footerOffset+footerReservedOffset:]); got != 0 {
		t.Fatalf("footer reserved %#x", got)
	}
	if uint64(footer.MetadataOffset)+uint64(footer.MetadataLength) != uint64(footerOffset) {
		t.Fatalf("metadata ends at %d, footer starts at %d", uint64(footer.MetadataOffset)+uint64(footer.MetadataLength), footerOffset)
	}
	footerChecksum := crc32.Checksum(contents[footerOffset:footerOffset+footerCRCOffset], castagnoliTable)
	if got := binary.LittleEndian.Uint32(contents[footerOffset+footerCRCOffset:]); got != footerChecksum {
		t.Fatalf("footer CRC %#08x, want %#08x", got, footerChecksum)
	}

	wantFileChecksum := crc32.Checksum(contents, castagnoliTable)
	if metadata.Checksum != wantFileChecksum {
		t.Fatalf("whole-file checksum %#08x, want %#08x", metadata.Checksum, wantFileChecksum)
	}
}

func TestCreateBlockConstruction(t *testing.T) {
	fsys, dir := newTestSSTableDir(t)
	largeValue := bytes.Repeat([]byte("v"), 3000)
	entries := []Entry{
		{Type: types.EntryTypePut, Sequence: 6, Key: []byte("a"), Value: bytes.Clone(largeValue)},
		{Type: types.EntryTypePut, Sequence: 5, Key: []byte("a"), Value: bytes.Clone(largeValue)},
		{Type: types.EntryTypePut, Sequence: 4, Key: []byte("a"), Value: bytes.Clone(largeValue)},
		{Type: types.EntryTypePut, Sequence: 3, Key: []byte("b"), Value: bytes.Clone(largeValue)},
		{Type: types.EntryTypePut, Sequence: 2, Key: []byte("c"), Value: bytes.Clone(largeValue)},
		{Type: types.EntryTypePut, Sequence: 1, Key: []byte("d"), Value: []byte("small")},
	}
	metadata := mustCreateTable(t, fsys, dir, 18, 4, entries)
	contents := readTestFile(t, fsys, finalTablePath(t, dir, 18))

	index := parseTestIndex(t, contents)
	if len(index) != 3 {
		t.Fatalf("index has %d blocks, want 3", len(index))
	}

	var previousFirstKey []byte
	for i, indexEntry := range index {
		blockEntries := parseTestDataBlock(t, contents, indexEntry.BlockOffset, indexEntry.BlockTotalLen)
		if len(blockEntries) == 0 {
			t.Fatalf("block %d is empty", i)
		}
		if !bytes.Equal(blockEntries[0].key, indexEntry.FirstKey) {
			t.Fatalf("block %d first key %q, index says %q", i, blockEntries[0].key, indexEntry.FirstKey)
		}
		if previousFirstKey != nil && bytes.Compare(previousFirstKey, indexEntry.FirstKey) >= 0 {
			t.Fatalf("index first keys are not strictly increasing: %q after %q", indexEntry.FirstKey, previousFirstKey)
		}
		previousFirstKey = indexEntry.FirstKey

		payloadLength := int(indexEntry.BlockTotalLen) - frameOverhead
		distinctKeys := make(map[string]struct{})
		for _, entry := range blockEntries {
			distinctKeys[string(entry.key)] = struct{}{}
		}

		switch i {
		case 0:
			if len(blockEntries) != 3 {
				t.Fatalf("block 0 has %d entries, want 3 versions of a", len(blockEntries))
			}
			for _, entry := range blockEntries {
				if string(entry.key) != "a" {
					t.Fatalf("block 0 contains key %q", entry.key)
				}
			}
			if payloadLength <= dataBlockTargetSize {
				t.Fatalf("block 0 payload %d should exceed the target because all a versions stay together", payloadLength)
			}
		case 1:
			if len(blockEntries) != 1 || string(blockEntries[0].key) != "b" {
				t.Fatalf("block 1 entries %+v, want only b", blockEntries)
			}
		case 2:
			if len(blockEntries) != 2 || string(blockEntries[0].key) != "c" || string(blockEntries[1].key) != "d" {
				t.Fatalf("block 2 entries %+v, want c then d", blockEntries)
			}
			if payloadLength > dataBlockTargetSize {
				t.Fatalf("multi-key block 2 payload %d exceeds target %d", payloadLength, dataBlockTargetSize)
			}
		}

		if len(distinctKeys) > 1 && payloadLength > dataBlockTargetSize {
			t.Fatalf("block %d has multiple keys but payload %d exceeds target", i, payloadLength)
		}
	}

	if _, err := ValidateFile(fsys, finalTablePath(t, dir, 18), &metadata); err != nil {
		t.Fatalf("ValidateFile: %v", err)
	}
}

func TestCreateSingleOversizedEntry(t *testing.T) {
	fsys, dir := newTestSSTableDir(t)
	value := bytes.Repeat([]byte("x"), 5000)
	metadata := mustCreateTable(t, fsys, dir, 19, 5, []Entry{
		{Type: types.EntryTypePut, Sequence: 1, Key: []byte("key"), Value: value},
	})
	contents := readTestFile(t, fsys, finalTablePath(t, dir, 19))

	index := parseTestIndex(t, contents)
	if len(index) != 1 {
		t.Fatalf("index has %d blocks, want 1", len(index))
	}
	payloadLength := int(index[0].BlockTotalLen) - frameOverhead
	if payloadLength <= dataBlockTargetSize {
		t.Fatalf("oversized entry payload %d does not exceed target", payloadLength)
	}
	entries := parseTestDataBlock(t, contents, index[0].BlockOffset, index[0].BlockTotalLen)
	if len(entries) != 1 || !bytes.Equal(entries[0].value, value) {
		t.Fatalf("oversized entry was not preserved")
	}
	if _, err := ValidateFile(fsys, finalTablePath(t, dir, 19), &metadata); err != nil {
		t.Fatalf("ValidateFile: %v", err)
	}
}

func TestCreateMaximumKeySize(t *testing.T) {
	fsys, dir := newTestSSTableDir(t)
	key := bytes.Repeat([]byte("k"), types.MaxKeySize)
	metadata := mustCreateTable(t, fsys, dir, 20, 6, []Entry{
		{Type: types.EntryTypePut, Sequence: 1, Key: key},
	})
	if len(metadata.SmallestKey) != types.MaxKeySize || len(metadata.LargestKey) != types.MaxKeySize {
		t.Fatalf("metadata key lengths %d and %d, want %d", len(metadata.SmallestKey), len(metadata.LargestKey), types.MaxKeySize)
	}
	if _, err := ValidateFile(fsys, finalTablePath(t, dir, 20), &metadata); err != nil {
		t.Fatalf("ValidateFile: %v", err)
	}
}

func TestCreateMaximumValueForKey(t *testing.T) {
	fsys, dir := newTestSSTableDir(t)
	maxValueLength, ok := types.MaxValueSizeForKey(1)
	if !ok {
		t.Fatal("MaxValueSizeForKey(1) is not valid")
	}
	value := bytes.Repeat([]byte("v"), maxValueLength)
	metadata := mustCreateTable(t, fsys, dir, 21, 7, []Entry{
		{Type: types.EntryTypePut, Sequence: 1, Key: []byte("k"), Value: value},
	})
	if metadata.FileSize < uint64(maxValueLength) {
		t.Fatalf("metadata file_size %d is smaller than the value length %d", metadata.FileSize, maxValueLength)
	}
	if _, err := ValidateFile(fsys, finalTablePath(t, dir, 21), &metadata); err != nil {
		t.Fatalf("ValidateFile: %v", err)
	}
}

func TestCreateEmptyTable(t *testing.T) {
	fsys, dir := newTestSSTableDir(t)
	_, err := Create(fsys, dir, CreationOptions{ID: 17, SourceWALSegmentID: 3}, sliceEntries(nil))
	if !errors.Is(err, ErrEmptyTable) {
		t.Fatalf("Create(empty) = %v, want ErrEmptyTable", err)
	}
	requireNotExist(t, fsys, tempTablePath(t, dir, 17))
	requireNotExist(t, fsys, finalTablePath(t, dir, 17))
}

func TestCreateInvalidFirstEntry(t *testing.T) {
	tooLargeValue, ok := types.MaxValueSizeForKey(1)
	if !ok {
		t.Fatal("MaxValueSizeForKey(1) is not valid")
	}

	tests := []struct {
		name  string
		entry Entry
	}{
		{name: "empty key", entry: putEntry(1, "", "value")},
		{name: "oversized key", entry: Entry{Type: types.EntryTypePut, Sequence: 1, Key: make([]byte, types.MaxKeySize+1)}},
		{name: "zero sequence", entry: putEntry(0, "k", "value")},
		{name: "invalid type", entry: Entry{Type: types.EntryType(3), Sequence: 1, Key: []byte("k")}},
		{name: "delete with value", entry: testEntry(types.EntryTypeDelete, 1, "k", "value")},
		{name: "oversized value", entry: Entry{Type: types.EntryTypePut, Sequence: 1, Key: []byte("k"), Value: make([]byte, tooLargeValue+1)}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fsys, dir := newTestSSTableDir(t)
			_, err := Create(
				fsys,
				dir,
				CreationOptions{ID: 17, SourceWALSegmentID: 3},
				sliceEntries([]Entry{tt.entry}),
			)
			if !errors.Is(err, ErrInvalidEntry) {
				t.Fatalf("Create(%s) = %v, want ErrInvalidEntry", tt.name, err)
			}
			requireNotExist(t, fsys, tempTablePath(t, dir, 17))
			requireNotExist(t, fsys, finalTablePath(t, dir, 17))
		})
	}
}

func TestCreateInvalidOrderingRetainsTemp(t *testing.T) {
	tests := []struct {
		name    string
		entries []Entry
	}{
		{name: "descending key", entries: []Entry{putEntry(2, "b", "x"), putEntry(1, "a", "y")}},
		{name: "same key same sequence", entries: []Entry{putEntry(2, "a", "x"), putEntry(2, "a", "y")}},
		{name: "same key ascending sequence", entries: []Entry{putEntry(1, "a", "x"), putEntry(2, "a", "y")}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fsys, dir := newTestSSTableDir(t)
			_, err := Create(
				fsys,
				dir,
				CreationOptions{ID: 17, SourceWALSegmentID: 3},
				sliceEntries(tt.entries),
			)
			if !errors.Is(err, ErrInvalidEntry) {
				t.Fatalf("Create(%s) = %v, want ErrInvalidEntry", tt.name, err)
			}
			requireExists(t, fsys, tempTablePath(t, dir, 17))
			requireNotExist(t, fsys, finalTablePath(t, dir, 17))
		})
	}
}

func TestCreateIteratorError(t *testing.T) {
	fsys, dir := newTestSSTableDir(t)
	wantErr := errors.New("source read failed")
	first := putEntry(1, "a", "x")
	calls := 0
	next := func() (Entry, bool, error) {
		calls++
		if calls == 1 {
			return first, false, nil
		}
		return Entry{}, false, wantErr
	}

	_, err := Create(fsys, dir, CreationOptions{ID: 17, SourceWALSegmentID: 3}, next)
	if !errors.Is(err, wantErr) {
		t.Fatalf("Create(iterator error) = %v, want %v", err, wantErr)
	}
	requireExists(t, fsys, tempTablePath(t, dir, 17))
	requireNotExist(t, fsys, finalTablePath(t, dir, 17))

	// An error before the first entry creates no file at all.
	fsys2, dir2 := newTestSSTableDir(t)
	_, err = Create(fsys2, dir2, CreationOptions{ID: 17, SourceWALSegmentID: 3}, func() (Entry, bool, error) {
		return Entry{}, false, wantErr
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("Create(first iterator error) = %v, want %v", err, wantErr)
	}
	requireNotExist(t, fsys2, tempTablePath(t, dir2, 17))
	requireNotExist(t, fsys2, finalTablePath(t, dir2, 17))
}

func TestCreateInvalidArguments(t *testing.T) {
	fsys, dir := newTestSSTableDir(t)
	entries := []Entry{putEntry(1, "a", "x")}

	if _, err := Create(nil, dir, CreationOptions{ID: 17, SourceWALSegmentID: 3}, sliceEntries(entries)); !errors.Is(err, kverr.ErrInvalidArgument) {
		t.Fatalf("Create(nil fs) = %v, want ErrInvalidArgument", err)
	}
	if _, err := Create(fsys, "", CreationOptions{ID: 17, SourceWALSegmentID: 3}, sliceEntries(entries)); !errors.Is(err, kverr.ErrInvalidArgument) {
		t.Fatalf("Create(empty dir) = %v, want ErrInvalidArgument", err)
	}
	if _, err := Create(fsys, dir, CreationOptions{ID: 17, SourceWALSegmentID: 3}, nil); !errors.Is(err, kverr.ErrInvalidArgument) {
		t.Fatalf("Create(nil iterator) = %v, want ErrInvalidArgument", err)
	}
	if _, err := Create(fsys, dir, CreationOptions{ID: 0, SourceWALSegmentID: 3}, sliceEntries(entries)); !errors.Is(err, kverr.ErrInvalidArgument) {
		t.Fatalf("Create(zero ID) = %v, want ErrInvalidArgument", err)
	}
	if _, err := Create(fsys, dir, CreationOptions{ID: 17, SourceWALSegmentID: 0}, sliceEntries(entries)); !errors.Is(err, kverr.ErrInvalidArgument) {
		t.Fatalf("Create(zero source) = %v, want ErrInvalidArgument", err)
	}

	notDirectory := tempTablePath(t, dir, 99)
	writeTestFile(t, fsys, notDirectory, []byte("not a directory"))
	if _, err := Create(fsys, notDirectory, CreationOptions{ID: 17, SourceWALSegmentID: 3}, sliceEntries(entries)); !errors.Is(err, kverr.ErrInvalidArgument) {
		t.Fatalf("Create(file as dir) = %v, want ErrInvalidArgument", err)
	}
}

func TestCreateDoesNotOverwriteExistingFinalName(t *testing.T) {
	fsys, dir := newTestSSTableDir(t)
	finalPath := finalTablePath(t, dir, 17)
	original := []byte("existing final artifact")
	writeTestFile(t, fsys, finalPath, original)

	_, err := Create(
		fsys,
		dir,
		CreationOptions{ID: 17, SourceWALSegmentID: 3},
		sliceEntries([]Entry{putEntry(1, "a", "x")}),
	)
	if err == nil {
		t.Fatal("Create with an existing final name succeeded, want rename failure")
	}
	if got := readTestFile(t, fsys, finalPath); !bytes.Equal(got, original) {
		t.Fatalf("existing final file changed to %q", got)
	}
	requireExists(t, fsys, tempTablePath(t, dir, 17))
}

func TestCreateDoesNotOverwriteExistingTempName(t *testing.T) {
	fsys, dir := newTestSSTableDir(t)
	tempPath := tempTablePath(t, dir, 17)
	original := []byte("existing temporary artifact")
	writeTestFile(t, fsys, tempPath, original)

	_, err := Create(
		fsys,
		dir,
		CreationOptions{ID: 17, SourceWALSegmentID: 3},
		sliceEntries([]Entry{putEntry(1, "a", "x")}),
	)
	if err == nil {
		t.Fatal("Create with an existing temporary name succeeded, want create failure")
	}
	if got := readTestFile(t, fsys, tempPath); !bytes.Equal(got, original) {
		t.Fatalf("existing temporary file changed to %q", got)
	}
	requireNotExist(t, fsys, finalTablePath(t, dir, 17))
}

func TestCreateDoesNotPublish(t *testing.T) {
	fsys, layout := newTestDatabase(t)
	metadata := mustCreateTable(t, fsys, layout.SSTables, 17, 3, []Entry{putEntry(1, "a", "x")})

	if _, err := ValidateFile(fsys, finalTablePath(t, layout.SSTables, 17), &metadata); err != nil {
		t.Fatalf("ValidateFile: %v", err)
	}
	entries, err := fsys.ReadDir(layout.Manifest)
	if err != nil {
		t.Fatalf("ReadDir(%q): %v", layout.Manifest, err)
	}
	if len(entries) != 0 {
		t.Fatalf("Manifest directory contains %d entries after Create; Create must not publish", len(entries))
	}
}

func TestCreateConcurrentDistinctIDs(t *testing.T) {
	fsys, dir := newTestSSTableDir(t)
	const count = 4

	var wait sync.WaitGroup
	errs := make(chan error, count)
	for i := 0; i < count; i++ {
		wait.Add(1)
		go func(id types.SSTableID) {
			defer wait.Done()
			entries := []Entry{putEntry(1, fmt.Sprintf("key-%d", id), "value")}
			_, err := Create(
				fsys,
				dir,
				CreationOptions{ID: id, SourceWALSegmentID: types.SegmentID(id)},
				sliceEntries(entries),
			)
			errs <- err
		}(types.SSTableID(i + 1))
	}
	wait.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent Create: %v", err)
		}
	}
	for id := types.SSTableID(1); id <= count; id++ {
		path := finalTablePath(t, dir, id)
		metadata, err := ValidateFile(fsys, path, nil)
		if err != nil {
			t.Fatalf("ValidateFile(%q): %v", path, err)
		}
		if metadata.ID != id {
			t.Fatalf("validated ID %d, want %d", metadata.ID, id)
		}
	}
}

func TestCreateConcurrentSameID(t *testing.T) {
	fsys, dir := newTestSSTableDir(t)
	entries := []Entry{putEntry(1, "a", "x")}

	var wait sync.WaitGroup
	results := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			_, err := Create(
				fsys,
				dir,
				CreationOptions{ID: 17, SourceWALSegmentID: 3},
				sliceEntries(entries),
			)
			results <- err
		}()
	}
	wait.Wait()
	close(results)

	successes := 0
	for err := range results {
		if err == nil {
			successes++
		}
	}
	if successes != 1 {
		t.Fatalf("concurrent Create with the same ID reported %d successes, want 1", successes)
	}

	metadata, err := ValidateFile(fsys, finalTablePath(t, dir, 17), nil)
	if err != nil {
		t.Fatalf("ValidateFile after concurrent same-ID Create: %v", err)
	}
	if metadata.ID != 17 {
		t.Fatalf("validated ID %d, want 17", metadata.ID)
	}
}
