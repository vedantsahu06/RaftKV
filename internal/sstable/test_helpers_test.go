package sstable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"io/fs"
	"path/filepath"
	"testing"

	"github.com/vedantsahu06/raftkv/internal/dbdir"
	"github.com/vedantsahu06/raftkv/internal/filesystem"
	"github.com/vedantsahu06/raftkv/internal/kverr"
	"github.com/vedantsahu06/raftkv/internal/platform"
	"github.com/vedantsahu06/raftkv/internal/types"
)

func newTestDatabase(t *testing.T) (filesystem.FS, dbdir.Layout) {
	t.Helper()

	root := filepath.Join(t.TempDir(), "db")
	fsys, err := platform.New(root)
	if err != nil {
		if errors.Is(err, kverr.ErrUnsupported) || errors.Is(err, kverr.ErrUnsupportedVolume) {
			t.Skipf("test environment is not supported: %v", err)
		}
		t.Fatalf("platform.New(%q): %v", root, err)
	}
	layout, err := dbdir.Initialize(fsys, root)
	if err != nil {
		t.Fatalf("dbdir.Initialize(%q): %v", root, err)
	}
	return fsys, layout
}

func newTestSSTableDir(t *testing.T) (filesystem.FS, string) {
	t.Helper()

	fsys, layout := newTestDatabase(t)
	return fsys, layout.SSTables
}

func testEntry(entryType types.EntryType, sequence types.Sequence, key, value string) Entry {
	return Entry{
		Type:     entryType,
		Sequence: sequence,
		Key:      []byte(key),
		Value:    []byte(value),
	}
}

func putEntry(sequence types.Sequence, key, value string) Entry {
	return testEntry(types.EntryTypePut, sequence, key, value)
}

func deleteEntry(sequence types.Sequence, key string) Entry {
	return testEntry(types.EntryTypeDelete, sequence, key, "")
}

func sliceEntries(entries []Entry) NextEntry {
	index := 0
	return func() (Entry, bool, error) {
		if index >= len(entries) {
			return Entry{}, true, nil
		}
		entry := entries[index]
		index++
		return entry, false, nil
	}
}

func mustCreateTable(t *testing.T, fsys filesystem.FS, dir string, id types.SSTableID, source types.SegmentID, entries []Entry) Metadata {
	t.Helper()

	metadata, err := Create(fsys, dir, CreationOptions{ID: id, SourceWALSegmentID: source}, sliceEntries(entries))
	if err != nil {
		t.Fatalf("Create(id=%d): %v", id, err)
	}
	return metadata
}

func finalTablePath(t *testing.T, dir string, id types.SSTableID) string {
	t.Helper()

	name, err := FileName(id)
	if err != nil {
		t.Fatalf("FileName(%d): %v", id, err)
	}
	return filepath.Join(dir, name)
}

func tempTablePath(t *testing.T, dir string, id types.SSTableID) string {
	t.Helper()

	name, err := TempFileName(id)
	if err != nil {
		t.Fatalf("TempFileName(%d): %v", id, err)
	}
	return filepath.Join(dir, name)
}

func readTestFile(t *testing.T, fsys filesystem.FS, path string) []byte {
	t.Helper()

	file, err := fsys.Open(path)
	if err != nil {
		t.Fatalf("Open(%q): %v", path, err)
	}
	contents, readErr := io.ReadAll(file)
	closeErr := file.Close()
	if readErr != nil {
		t.Fatalf("ReadAll(%q): %v", path, readErr)
	}
	if closeErr != nil {
		t.Fatalf("Close(%q): %v", path, closeErr)
	}
	return contents
}

func writeTestFile(t *testing.T, fsys filesystem.FS, path string, contents []byte) {
	t.Helper()

	file, err := fsys.CreateExclusive(path)
	if err != nil {
		t.Fatalf("CreateExclusive(%q): %v", path, err)
	}
	written, writeErr := file.Write(contents)
	if writeErr != nil {
		file.Close()
		t.Fatalf("Write(%q): %v", path, writeErr)
	}
	if written != len(contents) {
		file.Close()
		t.Fatalf("Write(%q) wrote %d bytes, want %d", path, written, len(contents))
	}
	if err := file.Sync(); err != nil {
		file.Close()
		t.Fatalf("Sync(%q): %v", path, err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("Close(%q): %v", path, err)
	}
}

func overwriteTestFile(t *testing.T, fsys filesystem.FS, path string, contents []byte) {
	t.Helper()

	if err := fsys.Remove(path); err != nil {
		t.Fatalf("Remove(%q): %v", path, err)
	}
	writeTestFile(t, fsys, path, contents)
}

func requireExists(t *testing.T, fsys filesystem.FS, path string) fs.FileInfo {
	t.Helper()

	info, err := fsys.Stat(path)
	if err != nil {
		t.Fatalf("Stat(%q) = %v, want an existing path", path, err)
	}
	return info
}

func requireNotExist(t *testing.T, fsys filesystem.FS, path string) {
	t.Helper()

	_, err := fsys.Stat(path)
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Stat(%q) = %v, want fs.ErrNotExist", path, err)
	}
}

func mustDecodeFooter(t *testing.T, data []byte) footerFields {
	t.Helper()

	footer, err := decodeFooter(data[len(data)-footerSize:])
	if err != nil {
		t.Fatalf("decodeFooter: %v", err)
	}
	return footer
}

func parseTestIndex(t *testing.T, data []byte) []indexEntry {
	t.Helper()

	footer := mustDecodeFooter(t, data)
	payloadStart := int(footer.IndexOffset) + frameLengthSize
	payloadEnd := int(footer.IndexOffset+uint64(footer.IndexLength)) - frameCRCSize
	payload := data[payloadStart:payloadEnd]

	var entries []indexEntry
	for len(payload) > 0 {
		if len(payload) < indexFixedSize {
			t.Fatalf("test index has %d trailing bytes", len(payload))
		}
		keyLength := binary.LittleEndian.Uint32(payload[indexKeyLenOffset:indexBlockOffsetOffset])
		blockOffset := binary.LittleEndian.Uint64(payload[indexBlockOffsetOffset:indexBlockTotalLenOffset])
		blockTotalLength := binary.LittleEndian.Uint32(payload[indexBlockTotalLenOffset:indexFixedSize])
		entrySize := indexFixedSize + int(keyLength)
		if len(payload) < entrySize {
			t.Fatalf("test index entry size %d exceeds %d remaining bytes", entrySize, len(payload))
		}
		entries = append(entries, indexEntry{
			FirstKey:      bytes.Clone(payload[indexFixedSize:entrySize]),
			BlockOffset:   blockOffset,
			BlockTotalLen: blockTotalLength,
		})
		payload = payload[entrySize:]
	}
	return entries
}

type testBlockEntry struct {
	entryType types.EntryType
	sequence  types.Sequence
	key       []byte
	value     []byte
}

func parseTestDataBlock(t *testing.T, data []byte, blockOffset uint64, blockTotalLength uint32) []testBlockEntry {
	t.Helper()

	start := int(blockOffset) + frameLengthSize
	end := int(blockOffset+uint64(blockTotalLength)) - frameCRCSize
	payload := data[start:end]

	var entries []testBlockEntry
	for len(payload) > 0 {
		if len(payload) < entryFixedSize {
			t.Fatalf("test data block has %d trailing bytes", len(payload))
		}
		keyLength := binary.LittleEndian.Uint32(payload[entryKeyLenOffset:entryValueLenOffset])
		valueLength := binary.LittleEndian.Uint32(payload[entryValueLenOffset:entrySequenceOffset])
		entrySize := entryFixedSize + int(keyLength) + int(valueLength)
		if len(payload) < entrySize {
			t.Fatalf("test entry size %d exceeds %d remaining bytes", entrySize, len(payload))
		}
		entries = append(entries, testBlockEntry{
			entryType: types.EntryType(payload[entryTypeOffset]),
			sequence:  types.Sequence(binary.LittleEndian.Uint64(payload[entrySequenceOffset:entryTypeOffset])),
			key:       bytes.Clone(payload[entryFixedSize : entryFixedSize+int(keyLength)]),
			value:     bytes.Clone(payload[entryFixedSize+int(keyLength) : entrySize]),
		})
		payload = payload[entrySize:]
	}
	return entries
}

func recomputeFrameCRC(data []byte, frameOffset int64) {
	payloadLength := binary.LittleEndian.Uint32(data[frameOffset : frameOffset+frameLengthSize])
	payloadEnd := frameOffset + frameLengthSize + int64(payloadLength)
	checksum := crc32.Checksum(data[frameOffset:payloadEnd], castagnoliTable)
	binary.LittleEndian.PutUint32(data[payloadEnd:payloadEnd+frameCRCSize], checksum)
}

func rewriteMetadataPayload(t *testing.T, data []byte, mutate func([]byte)) []byte {
	t.Helper()

	rewritten := bytes.Clone(data)
	footer := mustDecodeFooter(t, rewritten)
	payloadStart := int(footer.MetadataOffset) + frameLengthSize
	payloadLength := int(footer.MetadataLength) - frameOverhead
	payload := bytes.Clone(rewritten[payloadStart : payloadStart+payloadLength])
	mutate(payload)

	frame, err := encodeFrame(payload)
	if err != nil {
		t.Fatalf("encodeFrame(metadata): %v", err)
	}
	if len(frame) != int(footer.MetadataLength) {
		t.Fatalf("mutated metadata frame length %d, want %d", len(frame), footer.MetadataLength)
	}
	copy(rewritten[int(footer.MetadataOffset):], frame)
	return rewritten
}

func rewriteIndexPayload(t *testing.T, data []byte, mutate func([]byte)) []byte {
	t.Helper()

	rewritten := bytes.Clone(data)
	footer := mustDecodeFooter(t, rewritten)
	payloadStart := int(footer.IndexOffset) + frameLengthSize
	payloadLength := int(footer.IndexLength) - frameOverhead
	payload := bytes.Clone(rewritten[payloadStart : payloadStart+payloadLength])
	mutate(payload)

	frame, err := encodeFrame(payload)
	if err != nil {
		t.Fatalf("encodeFrame(index): %v", err)
	}
	if len(frame) != int(footer.IndexLength) {
		t.Fatalf("mutated index frame length %d, want %d", len(frame), footer.IndexLength)
	}
	copy(rewritten[int(footer.IndexOffset):], frame)
	return rewritten
}

func rewriteFooter(t *testing.T, data []byte, mutate func(*footerFields)) []byte {
	t.Helper()

	rewritten := bytes.Clone(data)
	footer := mustDecodeFooter(t, rewritten)
	mutate(&footer)
	encoded, err := encodeFooter(footer)
	if err != nil {
		t.Fatalf("encodeFooter: %v", err)
	}
	copy(rewritten[len(rewritten)-footerSize:], encoded)
	return rewritten
}

func encodeRawEntryPayload(entries ...Entry) []byte {
	var buffer bytes.Buffer
	for _, entry := range entries {
		var fixed [entryFixedSize]byte
		binary.LittleEndian.PutUint32(fixed[entryKeyLenOffset:entryValueLenOffset], uint32(len(entry.Key)))
		binary.LittleEndian.PutUint32(fixed[entryValueLenOffset:entrySequenceOffset], uint32(len(entry.Value)))
		binary.LittleEndian.PutUint64(fixed[entrySequenceOffset:entryTypeOffset], uint64(entry.Sequence))
		fixed[entryTypeOffset] = byte(entry.Type)
		buffer.Write(fixed[:])
		buffer.Write(entry.Key)
		buffer.Write(entry.Value)
	}
	return buffer.Bytes()
}

type rawSSTableSpec struct {
	ID                 types.SSTableID
	SourceWALSegmentID types.SegmentID
	BlockPayloads      [][]byte
	FirstKeys          [][]byte
	MetadataPayload    []byte
}

// writeRawSSTable writes a correctly framed file whose entries and metadata are
// supplied without builder validation. Tests use it to construct corruption that
// the builder must never produce.
func writeRawSSTable(t *testing.T, fsys filesystem.FS, dir string, spec rawSSTableSpec) (string, []byte) {
	t.Helper()

	if len(spec.BlockPayloads) != len(spec.FirstKeys) {
		t.Fatalf("raw table has %d blocks but %d first keys", len(spec.BlockPayloads), len(spec.FirstKeys))
	}
	name, err := FileName(spec.ID)
	if err != nil {
		t.Fatalf("FileName(%d): %v", spec.ID, err)
	}
	header, err := encodeHeader(spec.ID, spec.SourceWALSegmentID)
	if err != nil {
		t.Fatalf("encodeHeader: %v", err)
	}

	var file bytes.Buffer
	file.Write(header)
	indexEntries := make([]indexEntry, len(spec.BlockPayloads))
	for i, payload := range spec.BlockPayloads {
		frame, err := encodeFrame(payload)
		if err != nil {
			t.Fatalf("encodeFrame(block %d): %v", i, err)
		}
		indexEntries[i] = indexEntry{
			FirstKey:      spec.FirstKeys[i],
			BlockOffset:   uint64(file.Len()),
			BlockTotalLen: uint32(len(frame)),
		}
		file.Write(frame)
	}

	indexPayload, err := encodeIndexPayload(indexEntries)
	if err != nil {
		t.Fatalf("encodeIndexPayload: %v", err)
	}
	indexFrame, err := encodeFrame(indexPayload)
	if err != nil {
		t.Fatalf("encodeFrame(index): %v", err)
	}
	indexOffset := file.Len()
	file.Write(indexFrame)

	metadataFrame, err := encodeFrame(spec.MetadataPayload)
	if err != nil {
		t.Fatalf("encodeFrame(metadata): %v", err)
	}
	metadataOffset := file.Len()
	file.Write(metadataFrame)

	footer, err := encodeFooter(footerFields{
		IndexOffset:    uint64(indexOffset),
		IndexLength:    uint32(len(indexFrame)),
		MetadataOffset: uint64(metadataOffset),
		MetadataLength: uint32(len(metadataFrame)),
	})
	if err != nil {
		t.Fatalf("encodeFooter: %v", err)
	}
	file.Write(footer)

	data := bytes.Clone(file.Bytes())
	path := filepath.Join(dir, name)
	writeTestFile(t, fsys, path, data)
	return path, data
}
