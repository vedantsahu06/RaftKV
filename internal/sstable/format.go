package sstable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"

	"github.com/vedantsahu06/raftkv/internal/types"
)

const (
	// headerSize is the exact fixed v1 file-header size.
	headerSize = 36

	// footerSize is the exact fixed v1 footer size.
	footerSize = 40

	// metadataPrefixSize is the exact fixed prefix of the metadata block payload.
	metadataPrefixSize = 68

	// dataBlockTargetSize is the preferred data-block payload size. It is a
	// construction target, not a hard maximum.
	dataBlockTargetSize = 4096

	formatVersion uint16 = 1
	formatFlags   uint16 = 0

	headerMagic = "RKST"
	footerMagic = "RKFT"
)

const (
	headerMagicOffset            = 0
	headerVersionOffset          = 4
	headerFlagsOffset            = 6
	headerIDOffset               = 8
	headerSourceGenerationOffset = 16
	headerSourceWALOffset        = 24
	headerCRCOffset              = 32
)

const (
	footerMagicOffset          = 0
	footerVersionOffset        = 4
	footerFlagsOffset          = 6
	footerIndexOffsetOffset    = 8
	footerIndexLengthOffset    = 16
	footerMetadataOffsetOffset = 20
	footerMetadataLengthOffset = 28
	footerReservedOffset       = 32
	footerCRCOffset            = 36
	footerCRCSize              = footerSize - footerCRCOffset
)

const (
	metadataVersionOffset          = 0
	metadataFlagsOffset            = 2
	metadataIDOffset               = 4
	metadataSourceGenerationOffset = 12
	metadataSourceWALOffset        = 20
	metadataEntryCountOffset       = 28
	metadataDataBlockCountOffset   = 36
	metadataIndexEntryCountOffset  = 40
	metadataSmallestSequenceOffset = 44
	metadataLargestSequenceOffset  = 52
	metadataSmallestKeyLenOffset   = 60
	metadataLargestKeyLenOffset    = 64
)

const (
	entryKeyLenOffset   = 0
	entryValueLenOffset = 4
	entrySequenceOffset = 8
	entryTypeOffset     = 16
	entryFixedSize      = 17
)

const (
	indexKeyLenOffset        = 0
	indexBlockOffsetOffset   = 4
	indexBlockTotalLenOffset = 12
	indexFixedSize           = 16
)

const (
	frameLengthSize = 4
	frameCRCSize    = 4
	frameOverhead   = frameLengthSize + frameCRCSize

	// A data block must contain at least one complete entry. The smallest entry
	// has a one-byte key and a zero-byte value.
	minDataBlockFrameSize = frameOverhead + entryFixedSize + 1

	// The smallest index payload has one entry with a one-byte first key.
	minIndexFrameSize = frameOverhead + indexFixedSize + 1

	// The smallest metadata payload has one-byte smallest and largest keys.
	minMetadataFrameSize = frameOverhead + metadataPrefixSize + 1 + 1
)

// castagnoliTable is the CRC32C table required by the SSTable format contract.
var castagnoliTable = crc32.MakeTable(crc32.Castagnoli)

var (
	// ErrCorrupt reports SSTable bytes that do not satisfy the v1 format and
	// validation contract.
	ErrCorrupt = errors.New("raftkv: corrupt SSTable data")

	// ErrInvalidEntry reports builder input that cannot be written as a valid
	// v1 entry.
	ErrInvalidEntry = errors.New("raftkv: invalid SSTable entry")

	// ErrEmptyTable reports a creation attempt with no source entries. An empty
	// Memtable generation produces no SSTable.
	ErrEmptyTable = errors.New("raftkv: cannot create an SSTable from zero entries")
)

// Entry is one mutation supplied to the SSTable builder.
//
// Entries must arrive in SSTable order: user key ascending and, for one user
// key, sequence descending. The builder copies any bytes it retains, so Key and
// Value may be reused by the source after the iterator call returns.
type Entry struct {
	Type     types.EntryType
	Sequence types.Sequence
	Key      []byte
	Value    []byte
}

// encodedSize returns the complete encoded entry size in bytes.
func (e Entry) encodedSize() int {
	return entryFixedSize + len(e.Key) + len(e.Value)
}

// headerFields is the decoded content of the fixed 36-byte file header.
type headerFields struct {
	ID                 types.SSTableID
	SourceGenerationID types.SegmentID
	SourceWALSegmentID types.SegmentID
}

// encodeHeader returns the exact 36-byte v1 header.
func encodeHeader(id types.SSTableID, source types.SegmentID) ([]byte, error) {
	if id == 0 {
		return nil, fmt.Errorf("%w: SSTable ID must be at least 1", ErrInvalidEntry)
	}
	if source == 0 {
		return nil, fmt.Errorf("%w: source WAL segment ID must be at least 1", ErrInvalidEntry)
	}

	header := make([]byte, headerSize)
	copy(header[headerMagicOffset:headerVersionOffset], headerMagic)
	binary.LittleEndian.PutUint16(header[headerVersionOffset:headerFlagsOffset], formatVersion)
	binary.LittleEndian.PutUint16(header[headerFlagsOffset:headerIDOffset], formatFlags)
	binary.LittleEndian.PutUint64(header[headerIDOffset:headerSourceGenerationOffset], uint64(id))
	binary.LittleEndian.PutUint64(header[headerSourceGenerationOffset:headerSourceWALOffset], uint64(source))
	binary.LittleEndian.PutUint64(header[headerSourceWALOffset:headerCRCOffset], uint64(source))

	checksum := crc32.Checksum(header[:headerCRCOffset], castagnoliTable)
	binary.LittleEndian.PutUint32(header[headerCRCOffset:], checksum)
	return header, nil
}

// decodeHeader validates an exact v1 file header.
func decodeHeader(header []byte) (headerFields, error) {
	if len(header) != headerSize {
		return headerFields{}, corruptf("header length %d, want %d", len(header), headerSize)
	}
	if string(header[headerMagicOffset:headerVersionOffset]) != headerMagic {
		return headerFields{}, corruptf("header magic %q, want %q", header[headerMagicOffset:headerVersionOffset], headerMagic)
	}

	version := binary.LittleEndian.Uint16(header[headerVersionOffset:headerFlagsOffset])
	if version != formatVersion {
		return headerFields{}, corruptf("unsupported header format version %d", version)
	}
	flags := binary.LittleEndian.Uint16(header[headerFlagsOffset:headerIDOffset])
	if flags != formatFlags {
		return headerFields{}, corruptf("unsupported header flags %#x", flags)
	}

	fields := headerFields{
		ID:                 types.SSTableID(binary.LittleEndian.Uint64(header[headerIDOffset:headerSourceGenerationOffset])),
		SourceGenerationID: types.SegmentID(binary.LittleEndian.Uint64(header[headerSourceGenerationOffset:headerSourceWALOffset])),
		SourceWALSegmentID: types.SegmentID(binary.LittleEndian.Uint64(header[headerSourceWALOffset:headerCRCOffset])),
	}
	if fields.ID == 0 {
		return headerFields{}, corruptf("header SSTable ID must be at least 1")
	}
	if fields.SourceGenerationID == 0 {
		return headerFields{}, corruptf("header source generation ID must be at least 1")
	}
	if fields.SourceGenerationID != fields.SourceWALSegmentID {
		return headerFields{}, corruptf(
			"header source generation ID %d does not equal source WAL segment ID %d",
			fields.SourceGenerationID,
			fields.SourceWALSegmentID,
		)
	}

	wantChecksum := binary.LittleEndian.Uint32(header[headerCRCOffset:])
	gotChecksum := crc32.Checksum(header[:headerCRCOffset], castagnoliTable)
	if gotChecksum != wantChecksum {
		return headerFields{}, corruptf("header checksum %#08x, want %#08x", gotChecksum, wantChecksum)
	}
	return fields, nil
}

// footerFields is the decoded content of the fixed 40-byte footer.
type footerFields struct {
	IndexOffset    uint64
	IndexLength    uint32
	MetadataOffset uint64
	MetadataLength uint32
}

// encodeFooter returns the exact 40-byte v1 footer.
func encodeFooter(footer footerFields) ([]byte, error) {
	encoded := make([]byte, footerSize)
	copy(encoded[footerMagicOffset:footerVersionOffset], footerMagic)
	binary.LittleEndian.PutUint16(encoded[footerVersionOffset:footerFlagsOffset], formatVersion)
	binary.LittleEndian.PutUint16(encoded[footerFlagsOffset:footerIndexOffsetOffset], formatFlags)
	binary.LittleEndian.PutUint64(encoded[footerIndexOffsetOffset:footerIndexLengthOffset], footer.IndexOffset)
	binary.LittleEndian.PutUint32(encoded[footerIndexLengthOffset:footerMetadataOffsetOffset], footer.IndexLength)
	binary.LittleEndian.PutUint64(encoded[footerMetadataOffsetOffset:footerMetadataLengthOffset], footer.MetadataOffset)
	binary.LittleEndian.PutUint32(encoded[footerMetadataLengthOffset:footerReservedOffset], footer.MetadataLength)
	// The reserved field remains zero.

	checksum := crc32.Checksum(encoded[:footerCRCOffset], castagnoliTable)
	binary.LittleEndian.PutUint32(encoded[footerCRCOffset:], checksum)
	return encoded, nil
}

// decodeFooter validates an exact v1 footer.
func decodeFooter(encoded []byte) (footerFields, error) {
	if len(encoded) != footerSize {
		return footerFields{}, corruptf("footer length %d, want %d", len(encoded), footerSize)
	}
	if string(encoded[footerMagicOffset:footerVersionOffset]) != footerMagic {
		return footerFields{}, corruptf("footer magic %q, want %q", encoded[footerMagicOffset:footerVersionOffset], footerMagic)
	}

	version := binary.LittleEndian.Uint16(encoded[footerVersionOffset:footerFlagsOffset])
	if version != formatVersion {
		return footerFields{}, corruptf("unsupported footer format version %d", version)
	}
	flags := binary.LittleEndian.Uint16(encoded[footerFlagsOffset:footerIndexOffsetOffset])
	if flags != formatFlags {
		return footerFields{}, corruptf("unsupported footer flags %#x", flags)
	}
	reserved := binary.LittleEndian.Uint32(encoded[footerReservedOffset:footerCRCOffset])
	if reserved != 0 {
		return footerFields{}, corruptf("footer reserved field is nonzero (%#x)", reserved)
	}

	wantChecksum := binary.LittleEndian.Uint32(encoded[footerCRCOffset:])
	gotChecksum := crc32.Checksum(encoded[:footerCRCOffset], castagnoliTable)
	if gotChecksum != wantChecksum {
		return footerFields{}, corruptf("footer checksum %#08x, want %#08x", gotChecksum, wantChecksum)
	}

	return footerFields{
		IndexOffset:    binary.LittleEndian.Uint64(encoded[footerIndexOffsetOffset:footerIndexLengthOffset]),
		IndexLength:    binary.LittleEndian.Uint32(encoded[footerIndexLengthOffset:footerMetadataOffsetOffset]),
		MetadataOffset: binary.LittleEndian.Uint64(encoded[footerMetadataOffsetOffset:footerMetadataLengthOffset]),
		MetadataLength: binary.LittleEndian.Uint32(encoded[footerMetadataLengthOffset:footerReservedOffset]),
	}, nil
}

// indexEntry is one sparse-index record for a data block.
type indexEntry struct {
	FirstKey      []byte
	BlockOffset   uint64
	BlockTotalLen uint32
}

// encodeIndexPayload returns the exact sparse-index block payload.
func encodeIndexPayload(entries []indexEntry) ([]byte, error) {
	total := 0
	for _, entry := range entries {
		if len(entry.FirstKey) == 0 {
			return nil, fmt.Errorf("%w: index first_key must not be empty", ErrInvalidEntry)
		}
		if len(entry.FirstKey) > types.MaxKeySize {
			return nil, fmt.Errorf("%w: index first_key length %d exceeds maximum %d", ErrInvalidEntry, len(entry.FirstKey), types.MaxKeySize)
		}
		if entry.BlockTotalLen < minDataBlockFrameSize {
			return nil, fmt.Errorf("%w: index block_total_len %d is smaller than %d", ErrInvalidEntry, entry.BlockTotalLen, minDataBlockFrameSize)
		}
		entrySize := indexFixedSize + len(entry.FirstKey)
		if total > math.MaxInt-entrySize {
			return nil, fmt.Errorf("%w: index payload size overflows int", ErrInvalidEntry)
		}
		total += entrySize
	}

	payload := make([]byte, total)
	offset := 0
	for _, entry := range entries {
		binary.LittleEndian.PutUint32(payload[offset+indexKeyLenOffset:offset+indexBlockOffsetOffset], uint32(len(entry.FirstKey)))
		binary.LittleEndian.PutUint64(payload[offset+indexBlockOffsetOffset:offset+indexBlockTotalLenOffset], entry.BlockOffset)
		binary.LittleEndian.PutUint32(payload[offset+indexBlockTotalLenOffset:offset+indexFixedSize], entry.BlockTotalLen)
		copy(payload[offset+indexFixedSize:], entry.FirstKey)
		offset += indexFixedSize + len(entry.FirstKey)
	}
	return payload, nil
}

// metadataBlock is the decoded content of the metadata block payload.
type metadataBlock struct {
	ID                 types.SSTableID
	SourceGenerationID types.SegmentID
	SourceWALSegmentID types.SegmentID
	EntryCount         uint64
	DataBlockCount     uint32
	IndexEntryCount    uint32
	SmallestSequence   types.Sequence
	LargestSequence    types.Sequence
	SmallestKey        []byte
	LargestKey         []byte
}

// encodeMetadataPayload returns the exact metadata block payload.
func encodeMetadataPayload(metadata metadataBlock) ([]byte, error) {
	if err := validateMetadataBlock(metadata); err != nil {
		return nil, err
	}

	payload := make([]byte, metadataPrefixSize+len(metadata.SmallestKey)+len(metadata.LargestKey))
	binary.LittleEndian.PutUint16(payload[metadataVersionOffset:metadataFlagsOffset], formatVersion)
	binary.LittleEndian.PutUint16(payload[metadataFlagsOffset:metadataIDOffset], formatFlags)
	binary.LittleEndian.PutUint64(payload[metadataIDOffset:metadataSourceGenerationOffset], uint64(metadata.ID))
	binary.LittleEndian.PutUint64(payload[metadataSourceGenerationOffset:metadataSourceWALOffset], uint64(metadata.SourceGenerationID))
	binary.LittleEndian.PutUint64(payload[metadataSourceWALOffset:metadataEntryCountOffset], uint64(metadata.SourceWALSegmentID))
	binary.LittleEndian.PutUint64(payload[metadataEntryCountOffset:metadataDataBlockCountOffset], metadata.EntryCount)
	binary.LittleEndian.PutUint32(payload[metadataDataBlockCountOffset:metadataIndexEntryCountOffset], metadata.DataBlockCount)
	binary.LittleEndian.PutUint32(payload[metadataIndexEntryCountOffset:metadataSmallestSequenceOffset], metadata.IndexEntryCount)
	binary.LittleEndian.PutUint64(payload[metadataSmallestSequenceOffset:metadataLargestSequenceOffset], uint64(metadata.SmallestSequence))
	binary.LittleEndian.PutUint64(payload[metadataLargestSequenceOffset:metadataSmallestKeyLenOffset], uint64(metadata.LargestSequence))
	binary.LittleEndian.PutUint32(payload[metadataSmallestKeyLenOffset:metadataLargestKeyLenOffset], uint32(len(metadata.SmallestKey)))
	binary.LittleEndian.PutUint32(payload[metadataLargestKeyLenOffset:metadataPrefixSize], uint32(len(metadata.LargestKey)))

	copy(payload[metadataPrefixSize:], metadata.SmallestKey)
	copy(payload[metadataPrefixSize+len(metadata.SmallestKey):], metadata.LargestKey)
	return payload, nil
}

// decodeMetadataPayload validates and decodes one complete metadata payload.
func decodeMetadataPayload(payload []byte) (metadataBlock, error) {
	if len(payload) < metadataPrefixSize {
		return metadataBlock{}, corruptf("metadata payload length %d is smaller than the %d-byte prefix", len(payload), metadataPrefixSize)
	}

	version := binary.LittleEndian.Uint16(payload[metadataVersionOffset:metadataFlagsOffset])
	if version != formatVersion {
		return metadataBlock{}, corruptf("unsupported metadata version %d", version)
	}
	flags := binary.LittleEndian.Uint16(payload[metadataFlagsOffset:metadataIDOffset])
	if flags != formatFlags {
		return metadataBlock{}, corruptf("unsupported metadata flags %#x", flags)
	}

	metadata := metadataBlock{
		ID:                 types.SSTableID(binary.LittleEndian.Uint64(payload[metadataIDOffset:metadataSourceGenerationOffset])),
		SourceGenerationID: types.SegmentID(binary.LittleEndian.Uint64(payload[metadataSourceGenerationOffset:metadataSourceWALOffset])),
		SourceWALSegmentID: types.SegmentID(binary.LittleEndian.Uint64(payload[metadataSourceWALOffset:metadataEntryCountOffset])),
		EntryCount:         binary.LittleEndian.Uint64(payload[metadataEntryCountOffset:metadataDataBlockCountOffset]),
		DataBlockCount:     binary.LittleEndian.Uint32(payload[metadataDataBlockCountOffset:metadataIndexEntryCountOffset]),
		IndexEntryCount:    binary.LittleEndian.Uint32(payload[metadataIndexEntryCountOffset:metadataSmallestSequenceOffset]),
		SmallestSequence:   types.Sequence(binary.LittleEndian.Uint64(payload[metadataSmallestSequenceOffset:metadataLargestSequenceOffset])),
		LargestSequence:    types.Sequence(binary.LittleEndian.Uint64(payload[metadataLargestSequenceOffset:metadataSmallestKeyLenOffset])),
	}

	smallestKeyLen := binary.LittleEndian.Uint32(payload[metadataSmallestKeyLenOffset:metadataLargestKeyLenOffset])
	largestKeyLen := binary.LittleEndian.Uint32(payload[metadataLargestKeyLenOffset:metadataPrefixSize])

	// The lengths are validated before they are converted to int or used as
	// slice bounds, so a corrupt file cannot force an oversized allocation or a
	// slice panic.
	if smallestKeyLen == 0 || smallestKeyLen > types.MaxKeySize {
		return metadataBlock{}, corruptf("metadata smallest key length %d is outside 1..%d", smallestKeyLen, types.MaxKeySize)
	}
	if largestKeyLen == 0 || largestKeyLen > types.MaxKeySize {
		return metadataBlock{}, corruptf("metadata largest key length %d is outside 1..%d", largestKeyLen, types.MaxKeySize)
	}

	expectedLen := uint64(metadataPrefixSize) + uint64(smallestKeyLen) + uint64(largestKeyLen)
	if expectedLen != uint64(len(payload)) {
		return metadataBlock{}, corruptf(
			"metadata payload length %d does not equal prefix plus key lengths %d",
			len(payload),
			expectedLen,
		)
	}

	smallestEnd := metadataPrefixSize + int(smallestKeyLen)
	metadata.SmallestKey = payload[metadataPrefixSize:smallestEnd]
	metadata.LargestKey = payload[smallestEnd:]

	if err := validateMetadataBlock(metadata); err != nil {
		return metadataBlock{}, corruptf("metadata fields: %v", err)
	}
	return metadata, nil
}

// validateMetadataBlock checks the metadata rules that do not require scanning
// the data blocks. Cross-checks against the header and complete data scan are
// performed by the full-file validator.
func validateMetadataBlock(metadata metadataBlock) error {
	if metadata.ID < MinID || metadata.ID > MaxID {
		return fmt.Errorf("sstable_id %d is outside %d..%d", metadata.ID, MinID, MaxID)
	}
	if metadata.SourceGenerationID == 0 {
		return errors.New("source_generation_id must be greater than zero")
	}
	if metadata.SourceGenerationID != metadata.SourceWALSegmentID {
		return fmt.Errorf(
			"source_generation_id %d does not equal source_wal_segment_id %d",
			metadata.SourceGenerationID,
			metadata.SourceWALSegmentID,
		)
	}
	if metadata.EntryCount == 0 {
		return errors.New("entry_count must be greater than zero")
	}
	if metadata.DataBlockCount == 0 {
		return errors.New("data_block_count must be greater than zero")
	}
	if metadata.IndexEntryCount != metadata.DataBlockCount {
		return fmt.Errorf(
			"index_entry_count %d does not equal data_block_count %d",
			metadata.IndexEntryCount,
			metadata.DataBlockCount,
		)
	}
	if metadata.SmallestSequence == 0 {
		return errors.New("smallest_sequence must be greater than zero")
	}
	if metadata.LargestSequence < metadata.SmallestSequence {
		return fmt.Errorf(
			"largest_sequence %d is less than smallest_sequence %d",
			metadata.LargestSequence,
			metadata.SmallestSequence,
		)
	}
	if len(metadata.SmallestKey) == 0 {
		return errors.New("smallest_key must not be empty")
	}
	if len(metadata.SmallestKey) > types.MaxKeySize {
		return fmt.Errorf("smallest_key length %d exceeds maximum %d", len(metadata.SmallestKey), types.MaxKeySize)
	}
	if len(metadata.LargestKey) == 0 {
		return errors.New("largest_key must not be empty")
	}
	if len(metadata.LargestKey) > types.MaxKeySize {
		return fmt.Errorf("largest_key length %d exceeds maximum %d", len(metadata.LargestKey), types.MaxKeySize)
	}
	if bytes.Compare(metadata.SmallestKey, metadata.LargestKey) > 0 {
		return errors.New("smallest_key is greater than largest_key")
	}
	return nil
}

// encodeFrame returns one complete framed block: length, payload and CRC32C.
// The checksum covers the four-byte length field and the payload.
func encodeFrame(payload []byte) ([]byte, error) {
	if uint64(len(payload)) > math.MaxUint32 {
		return nil, fmt.Errorf("%w: framed payload length %d exceeds %d", ErrInvalidEntry, len(payload), uint64(math.MaxUint32))
	}

	frame := make([]byte, frameOverhead+len(payload))
	binary.LittleEndian.PutUint32(frame[0:frameLengthSize], uint32(len(payload)))
	copy(frame[frameLengthSize:frameLengthSize+len(payload)], payload)

	checksum := crc32.Checksum(frame[:frameLengthSize+len(payload)], castagnoliTable)
	binary.LittleEndian.PutUint32(frame[frameLengthSize+len(payload):], checksum)
	return frame, nil
}

func corruptf(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrCorrupt, fmt.Sprintf(format, args...))
}
