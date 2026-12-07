package sstable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"math"
	"path/filepath"

	"github.com/vedantsahu06/raftkv/internal/filesystem"
	"github.com/vedantsahu06/raftkv/internal/kverr"
	"github.com/vedantsahu06/raftkv/internal/types"
)

// ValidateFile fully validates one final-named SSTable file.
//
// It checks the header, footer, metadata, sparse index, every data block, every
// block CRC, whole-file CRC, identities, counts, ordering and bounds. When
// expected is non-nil, every Manifest-facing field must also match exactly.
// Validation never publishes the file: a valid orphan remains an orphan.
func ValidateFile(fsys filesystem.FS, path string, expected *Metadata) (Metadata, error) {
	if fsys == nil {
		return Metadata{}, fmt.Errorf("%w: filesystem must not be nil", kverr.ErrInvalidArgument)
	}
	if path == "" {
		return Metadata{}, fmt.Errorf("%w: SSTable path must not be empty", kverr.ErrInvalidArgument)
	}

	name := filepath.Base(path)
	filenameID, err := ParseFileName(name)
	if err != nil {
		return Metadata{}, fmt.Errorf("validate SSTable filename %q: %w", name, err)
	}
	return validateSSTableFile(fsys, path, filenameID, expected)
}

// validateSSTableFile validates any path. The caller supplies the filename ID so
// creation can validate its temporary file before the final rename.
func validateSSTableFile(fsys filesystem.FS, path string, filenameID types.SSTableID, expected *Metadata) (Metadata, error) {
	if expected != nil {
		if err := expected.Validate(); err != nil {
			return Metadata{}, fmt.Errorf("%w: expected metadata: %w", kverr.ErrInvalidArgument, err)
		}
	}

	info, err := fsys.Stat(path)
	if err != nil {
		return Metadata{}, fmt.Errorf("stat SSTable %q: %w", path, err)
	}
	if !info.Mode().IsRegular() {
		return Metadata{}, corruptf("SSTable path %q is not a regular file", path)
	}
	if info.Size() < 0 {
		return Metadata{}, corruptf("SSTable %q has negative size %d", path, info.Size())
	}
	fileSize := uint64(info.Size())
	if fileSize < headerSize+footerSize {
		return Metadata{}, corruptf("SSTable %q size %d is smaller than header plus footer", path, fileSize)
	}

	file, err := fsys.Open(path)
	if err != nil {
		return Metadata{}, fmt.Errorf("open SSTable %q: %w", path, err)
	}

	actual, validationErr := validateOpenFile(file, filenameID, fileSize)
	closeErr := file.Close()
	if validationErr != nil {
		if closeErr != nil {
			return Metadata{}, errors.Join(
				validationErr,
				fmt.Errorf("close SSTable %q after validation failure: %w", path, closeErr),
			)
		}
		return Metadata{}, validationErr
	}
	if closeErr != nil {
		return Metadata{}, fmt.Errorf("close SSTable %q: %w", path, closeErr)
	}

	if expected != nil {
		if err := compareMetadata(*expected, actual); err != nil {
			return Metadata{}, err
		}
	}
	return actual, nil
}

// validateOpenFile performs all checks against the actual file bytes. It does
// not close the file.
func validateOpenFile(file filesystem.File, filenameID types.SSTableID, fileSize uint64) (Metadata, error) {
	headerBytes := make([]byte, headerSize)
	if err := readAtFull(file, 0, headerBytes); err != nil {
		return Metadata{}, err
	}
	header, err := decodeHeader(headerBytes)
	if err != nil {
		return Metadata{}, err
	}
	if header.ID != filenameID {
		return Metadata{}, corruptf(
			"header sstable_id %d does not match filename sstable_id %d",
			header.ID,
			filenameID,
		)
	}

	footerOffset := fileSize - footerSize
	footerBytes := make([]byte, footerSize)
	if err := readAtFull(file, int64(footerOffset), footerBytes); err != nil {
		return Metadata{}, err
	}
	footer, err := decodeFooter(footerBytes)
	if err != nil {
		return Metadata{}, err
	}
	if err := validateLayout(footer, fileSize); err != nil {
		return Metadata{}, err
	}

	indexOffset := int64(footer.IndexOffset)
	metadataOffset := int64(footer.MetadataOffset)

	stats, err := validateIndexAndData(file, indexOffset, footer.IndexLength, metadataOffset)
	if err != nil {
		return Metadata{}, err
	}

	metadata, err := readMetadataFrame(file, metadataOffset, footer.MetadataLength, int64(footerOffset))
	if err != nil {
		return Metadata{}, err
	}
	if err := crossCheckMetadata(header, metadata, stats); err != nil {
		return Metadata{}, err
	}

	checksum, err := computeFileChecksum(file, fileSize)
	if err != nil {
		return Metadata{}, err
	}

	filename, err := FileName(header.ID)
	if err != nil {
		return Metadata{}, corruptf("header sstable_id %d: %v", header.ID, err)
	}
	actual := Metadata{
		ID:                 header.ID,
		Filename:           filename,
		Level:              LevelZero,
		FileSize:           fileSize,
		SmallestKey:        stats.smallestKey,
		LargestKey:         stats.largestKey,
		MinSequence:        stats.minSequence,
		MaxSequence:        stats.maxSequence,
		Checksum:           checksum,
		SourceWALSegmentID: header.SourceWALSegmentID,
	}
	if err := actual.Validate(); err != nil {
		return Metadata{}, corruptf("validated metadata: %v", err)
	}
	return actual, nil
}

// validateLayout checks the footer's absolute offsets and the no-gap,
// no-overlap relationship between the last data block, index, metadata and
// footer.
func validateLayout(footer footerFields, fileSize uint64) error {
	if footer.IndexOffset < headerSize {
		return corruptf("index offset %d is inside the %d-byte header", footer.IndexOffset, headerSize)
	}
	if footer.IndexOffset == headerSize {
		return corruptf("index offset %d leaves no room for a data block", footer.IndexOffset)
	}
	if footer.IndexLength < minIndexFrameSize {
		return corruptf("index length %d is smaller than %d", footer.IndexLength, minIndexFrameSize)
	}
	if footer.MetadataLength < minMetadataFrameSize {
		return corruptf("metadata length %d is smaller than %d", footer.MetadataLength, minMetadataFrameSize)
	}

	indexEnd := footer.IndexOffset + uint64(footer.IndexLength)
	if indexEnd < footer.IndexOffset {
		return corruptf("index offset plus length overflows")
	}
	if indexEnd != footer.MetadataOffset {
		return corruptf(
			"index ends at offset %d but metadata_offset is %d",
			indexEnd,
			footer.MetadataOffset,
		)
	}

	metadataEnd := footer.MetadataOffset + uint64(footer.MetadataLength)
	if metadataEnd < footer.MetadataOffset {
		return corruptf("metadata offset plus length overflows")
	}
	if metadataEnd != fileSize-footerSize {
		return corruptf(
			"metadata ends at offset %d but footer starts at offset %d",
			metadataEnd,
			fileSize-footerSize,
		)
	}
	if footer.IndexOffset > math.MaxInt64 {
		return corruptf("index offset %d exceeds the supported file size", footer.IndexOffset)
	}
	if footer.MetadataOffset > math.MaxInt64 {
		return corruptf("metadata offset %d exceeds the supported file size", footer.MetadataOffset)
	}
	return nil
}

// dataStats is the complete result of scanning every data block.
type dataStats struct {
	entryCount  uint64
	blockCount  uint32
	minSequence types.Sequence
	maxSequence types.Sequence
	smallestKey []byte
	largestKey  []byte
}

// blockStats is the result of scanning one data block.
type blockStats struct {
	entryCount  uint64
	minSequence types.Sequence
	maxSequence types.Sequence
	lastKey     []byte
}

// validateIndexAndData walks the sparse index and validates each referenced
// data block immediately. Index entries are not retained, so a corrupted file
// cannot force memory proportional to an arbitrarily large index.
func validateIndexAndData(file filesystem.File, indexOffset int64, indexLength uint32, indexFrameLimit int64) (dataStats, error) {
	indexFrame, err := openFramePayload(file, indexOffset, indexFrameLimit)
	if err != nil {
		return dataStats{}, err
	}
	if indexFrame.totalLength() != uint64(indexLength) {
		return dataStats{}, corruptf(
			"index frame length %d does not match footer index_length %d",
			indexFrame.totalLength(),
			indexLength,
		)
	}

	var stats dataStats
	var previousIndexKey []byte
	var previousBlockLastKey []byte
	var currentIndexKey []byte
	expectedBlockOffset := uint64(headerSize)
	var indexCount uint32

	for indexFrame.limited.N > 0 {
		if indexFrame.limited.N < indexFixedSize {
			return dataStats{}, corruptf(
				"index payload has %d trailing bytes, smaller than an index entry",
				indexFrame.limited.N,
			)
		}

		var fixed [indexFixedSize]byte
		if err := indexFrame.readFull(fixed[:]); err != nil {
			return dataStats{}, err
		}
		keyLength := binary.LittleEndian.Uint32(fixed[indexKeyLenOffset:indexBlockOffsetOffset])
		blockOffset := binary.LittleEndian.Uint64(fixed[indexBlockOffsetOffset:indexBlockTotalLenOffset])
		blockTotalLength := binary.LittleEndian.Uint32(fixed[indexBlockTotalLenOffset:indexFixedSize])

		if keyLength == 0 || keyLength > types.MaxKeySize {
			return dataStats{}, corruptf("index first_key length %d is outside 1..%d", keyLength, types.MaxKeySize)
		}
		// The fixed index header has already been consumed, so only the key
		// bytes remain to be checked against the payload limit.
		if uint64(keyLength) > uint64(indexFrame.limited.N) {
			return dataStats{}, corruptf(
				"index first_key length %d exceeds %d remaining payload bytes",
				keyLength,
				indexFrame.limited.N,
			)
		}

		currentIndexKey = resizeBytes(currentIndexKey, int(keyLength))
		if err := indexFrame.readFull(currentIndexKey); err != nil {
			return dataStats{}, err
		}

		if previousIndexKey != nil && bytes.Compare(previousIndexKey, currentIndexKey) >= 0 {
			return dataStats{}, corruptf(
				"index first keys are not strictly increasing: %q after %q",
				currentIndexKey,
				previousIndexKey,
			)
		}
		if blockOffset != expectedBlockOffset {
			return dataStats{}, corruptf(
				"data block at offset %d is not contiguous; expected offset %d",
				blockOffset,
				expectedBlockOffset,
			)
		}
		if blockOffset < headerSize || blockOffset >= uint64(indexOffset) {
			return dataStats{}, corruptf("data block offset %d is outside the data region", blockOffset)
		}
		if blockTotalLength < minDataBlockFrameSize {
			return dataStats{}, corruptf("data block total length %d is smaller than %d", blockTotalLength, minDataBlockFrameSize)
		}
		if uint64(blockTotalLength) > uint64(indexOffset)-blockOffset {
			return dataStats{}, corruptf(
				"data block at offset %d with length %d exceeds index offset %d",
				blockOffset,
				blockTotalLength,
				indexOffset,
			)
		}

		block, err := validateDataBlock(file, int64(blockOffset), blockTotalLength, currentIndexKey, indexOffset)
		if err != nil {
			return dataStats{}, fmt.Errorf("data block at offset %d: %w", blockOffset, err)
		}

		// All versions of one key must be in the same block. Index first keys
		// increase, but a block could still repeat or overlap the previous
		// block's last key.
		if previousBlockLastKey != nil && bytes.Compare(previousBlockLastKey, currentIndexKey) >= 0 {
			return dataStats{}, corruptf(
				"key %q is split or out of order across data blocks",
				currentIndexKey,
			)
		}

		if stats.blockCount == 0 {
			stats.smallestKey = bytes.Clone(currentIndexKey)
			stats.minSequence = block.minSequence
			stats.maxSequence = block.maxSequence
		} else {
			if block.minSequence < stats.minSequence {
				stats.minSequence = block.minSequence
			}
			if block.maxSequence > stats.maxSequence {
				stats.maxSequence = block.maxSequence
			}
		}
		if stats.entryCount > math.MaxUint64-block.entryCount {
			return dataStats{}, corruptf("entry count overflows")
		}
		stats.entryCount += block.entryCount
		stats.largestKey = block.lastKey
		if indexCount == math.MaxUint32 {
			return dataStats{}, corruptf("data block count overflows")
		}
		indexCount++
		stats.blockCount = indexCount

		expectedBlockOffset = blockOffset + uint64(blockTotalLength)
		previousIndexKey = append(previousIndexKey[:0], currentIndexKey...)
		previousBlockLastKey = block.lastKey
	}

	if indexFrame.limited.N != 0 {
		return dataStats{}, corruptf("index frame has %d unread payload bytes", indexFrame.limited.N)
	}
	if err := indexFrame.finish(file); err != nil {
		return dataStats{}, err
	}
	if indexCount == 0 {
		return dataStats{}, corruptf("sparse index is empty")
	}
	if expectedBlockOffset != uint64(indexOffset) {
		return dataStats{}, corruptf(
			"data blocks end at offset %d but index starts at offset %d",
			expectedBlockOffset,
			indexOffset,
		)
	}
	return stats, nil
}

// validateDataBlock streams one framed data block and validates every entry.
func validateDataBlock(file filesystem.File, blockOffset int64, blockTotalLength uint32, expectedFirstKey []byte, limit int64) (blockStats, error) {
	frame, err := openFramePayload(file, blockOffset, limit)
	if err != nil {
		return blockStats{}, err
	}
	if frame.totalLength() != uint64(blockTotalLength) {
		return blockStats{}, corruptf(
			"data block frame length %d does not match index block_total_len %d",
			frame.totalLength(),
			blockTotalLength,
		)
	}

	var stats blockStats
	var previousKey []byte
	var currentKey []byte
	var previousSequence types.Sequence
	first := true

	for frame.limited.N > 0 {
		if frame.limited.N < entryFixedSize {
			return blockStats{}, corruptf(
				"data block has %d trailing bytes, smaller than an entry header",
				frame.limited.N,
			)
		}

		var fixed [entryFixedSize]byte
		if err := frame.readFull(fixed[:]); err != nil {
			return blockStats{}, err
		}
		keyLength := binary.LittleEndian.Uint32(fixed[entryKeyLenOffset:entryValueLenOffset])
		valueLength := binary.LittleEndian.Uint32(fixed[entryValueLenOffset:entrySequenceOffset])
		sequence := types.Sequence(binary.LittleEndian.Uint64(fixed[entrySequenceOffset:entryTypeOffset]))
		entryType := types.EntryType(fixed[entryTypeOffset])

		if keyLength == 0 || keyLength > types.MaxKeySize {
			return blockStats{}, corruptf("entry key length %d is outside 1..%d", keyLength, types.MaxKeySize)
		}
		if sequence == 0 {
			return blockStats{}, corruptf("entry sequence number must be at least 1")
		}
		if !entryType.Valid() {
			return blockStats{}, corruptf("unknown entry type %d", uint8(entryType))
		}
		if entryType == types.EntryTypeDelete && valueLength != 0 {
			return blockStats{}, corruptf("delete entry has a %d-byte value", valueLength)
		}
		maxValueLength, ok := types.MaxValueSizeForKey(int(keyLength))
		if !ok {
			return blockStats{}, corruptf("entry key length %d is outside the valid range", keyLength)
		}
		if uint64(valueLength) > uint64(maxValueLength) {
			return blockStats{}, corruptf(
				"entry value length %d exceeds maximum %d for a %d-byte key",
				valueLength,
				maxValueLength,
				keyLength,
			)
		}

		// The fixed entry header has already been consumed. Only the key and
		// value bytes remain to be checked against the payload limit.
		if uint64(keyLength)+uint64(valueLength) > uint64(frame.limited.N) {
			return blockStats{}, corruptf(
				"entry key plus value length %d exceeds %d remaining block bytes",
				uint64(keyLength)+uint64(valueLength),
				frame.limited.N,
			)
		}

		currentKey = resizeBytes(currentKey, int(keyLength))
		if err := frame.readFull(currentKey); err != nil {
			return blockStats{}, err
		}
		// Values are covered by the block CRC but are not needed for structural
		// validation. Skipping them avoids allocating storage for large values.
		if err := frame.skip(uint64(valueLength)); err != nil {
			return blockStats{}, err
		}

		if first {
			if !bytes.Equal(currentKey, expectedFirstKey) {
				return blockStats{}, corruptf(
					"first entry key %q does not match index first_key %q",
					currentKey,
					expectedFirstKey,
				)
			}
			stats.minSequence = sequence
			stats.maxSequence = sequence
			first = false
		} else {
			comparison := bytes.Compare(previousKey, currentKey)
			if comparison > 0 {
				return blockStats{}, corruptf(
					"entry key %q is smaller than previous key %q",
					currentKey,
					previousKey,
				)
			}
			if comparison == 0 && sequence >= previousSequence {
				return blockStats{}, corruptf(
					"sequences for key %q must be strictly descending, got %d after %d",
					currentKey,
					sequence,
					previousSequence,
				)
			}
			if sequence < stats.minSequence {
				stats.minSequence = sequence
			}
			if sequence > stats.maxSequence {
				stats.maxSequence = sequence
			}
		}

		previousKey = append(previousKey[:0], currentKey...)
		previousSequence = sequence
		if stats.entryCount == math.MaxUint64 {
			return blockStats{}, corruptf("entry count overflows")
		}
		stats.entryCount++
	}

	if first {
		return blockStats{}, corruptf("data block contains no entries")
	}
	if err := frame.finish(file); err != nil {
		return blockStats{}, err
	}
	stats.lastKey = bytes.Clone(previousKey)
	return stats, nil
}

// readMetadataFrame reads and validates the complete metadata block.
func readMetadataFrame(file filesystem.File, offset int64, length uint32, limit int64) (metadataBlock, error) {
	frame, err := openFramePayload(file, offset, limit)
	if err != nil {
		return metadataBlock{}, err
	}
	if frame.totalLength() != uint64(length) {
		return metadataBlock{}, corruptf(
			"metadata frame length %d does not match footer metadata_length %d",
			frame.totalLength(),
			length,
		)
	}

	maxPayloadLength := metadataPrefixSize + 2*types.MaxKeySize
	if frame.payloadLength > uint32(maxPayloadLength) {
		return metadataBlock{}, corruptf(
			"metadata payload length %d exceeds maximum %d",
			frame.payloadLength,
			maxPayloadLength,
		)
	}
	if frame.payloadLength < metadataPrefixSize+2 {
		return metadataBlock{}, corruptf(
			"metadata payload length %d is smaller than %d",
			frame.payloadLength,
			metadataPrefixSize+2,
		)
	}

	payload := make([]byte, frame.payloadLength)
	if err := frame.readFull(payload); err != nil {
		return metadataBlock{}, err
	}
	if frame.limited.N != 0 {
		return metadataBlock{}, corruptf("metadata frame has %d unread payload bytes", frame.limited.N)
	}
	if err := frame.finish(file); err != nil {
		return metadataBlock{}, err
	}

	metadata, err := decodeMetadataPayload(payload)
	if err != nil {
		return metadataBlock{}, fmt.Errorf("metadata block: %w", err)
	}
	return metadata, nil
}

// crossCheckMetadata compares the metadata block with the header and the
// complete data scan.
func crossCheckMetadata(header headerFields, metadata metadataBlock, stats dataStats) error {
	if metadata.ID != header.ID {
		return corruptf("metadata sstable_id %d does not match header sstable_id %d", metadata.ID, header.ID)
	}
	if metadata.SourceGenerationID != header.SourceGenerationID {
		return corruptf(
			"metadata source_generation_id %d does not match header source_generation_id %d",
			metadata.SourceGenerationID,
			header.SourceGenerationID,
		)
	}
	if metadata.SourceWALSegmentID != header.SourceWALSegmentID {
		return corruptf(
			"metadata source_wal_segment_id %d does not match header source_wal_segment_id %d",
			metadata.SourceWALSegmentID,
			header.SourceWALSegmentID,
		)
	}
	if metadata.EntryCount != stats.entryCount {
		return corruptf("metadata entry_count %d does not match scanned entry count %d", metadata.EntryCount, stats.entryCount)
	}
	if metadata.DataBlockCount != stats.blockCount {
		return corruptf(
			"metadata data_block_count %d does not match scanned block count %d",
			metadata.DataBlockCount,
			stats.blockCount,
		)
	}
	if metadata.IndexEntryCount != stats.blockCount {
		return corruptf(
			"metadata index_entry_count %d does not match scanned block count %d",
			metadata.IndexEntryCount,
			stats.blockCount,
		)
	}
	if metadata.SmallestSequence != stats.minSequence {
		return corruptf(
			"metadata smallest_sequence %d does not match scanned smallest sequence %d",
			metadata.SmallestSequence,
			stats.minSequence,
		)
	}
	if metadata.LargestSequence != stats.maxSequence {
		return corruptf(
			"metadata largest_sequence %d does not match scanned largest sequence %d",
			metadata.LargestSequence,
			stats.maxSequence,
		)
	}
	if !bytes.Equal(metadata.SmallestKey, stats.smallestKey) {
		return corruptf("metadata smallest_key %q does not match scanned smallest key %q", metadata.SmallestKey, stats.smallestKey)
	}
	if !bytes.Equal(metadata.LargestKey, stats.largestKey) {
		return corruptf("metadata largest_key %q does not match scanned largest key %q", metadata.LargestKey, stats.largestKey)
	}
	return nil
}

// compareMetadata requires one Manifest-facing metadata value to match another
// exactly.
func compareMetadata(expected, actual Metadata) error {
	switch {
	case expected.ID != actual.ID:
		return corruptf("sstable_id %d does not match expected %d", actual.ID, expected.ID)
	case expected.Filename != actual.Filename:
		return corruptf("filename %q does not match expected %q", actual.Filename, expected.Filename)
	case expected.Level != actual.Level:
		return corruptf("level %d does not match expected %d", actual.Level, expected.Level)
	case expected.FileSize != actual.FileSize:
		return corruptf("file_size %d does not match expected %d", actual.FileSize, expected.FileSize)
	case !bytes.Equal(expected.SmallestKey, actual.SmallestKey):
		return corruptf("smallest_key %q does not match expected %q", actual.SmallestKey, expected.SmallestKey)
	case !bytes.Equal(expected.LargestKey, actual.LargestKey):
		return corruptf("largest_key %q does not match expected %q", actual.LargestKey, expected.LargestKey)
	case expected.MinSequence != actual.MinSequence:
		return corruptf("min_sequence %d does not match expected %d", actual.MinSequence, expected.MinSequence)
	case expected.MaxSequence != actual.MaxSequence:
		return corruptf("max_sequence %d does not match expected %d", actual.MaxSequence, expected.MaxSequence)
	case expected.Checksum != actual.Checksum:
		return corruptf("checksum %#08x does not match expected %#08x", actual.Checksum, expected.Checksum)
	case expected.SourceWALSegmentID != actual.SourceWALSegmentID:
		return corruptf(
			"source_wal_segment_id %d does not match expected %d",
			actual.SourceWALSegmentID,
			expected.SourceWALSegmentID,
		)
	}
	return nil
}

// framePayload is a streaming reader over one framed block payload. Every byte
// read also updates the frame CRC.
type framePayload struct {
	reader          io.Reader
	limited         *io.LimitedReader
	checksum        hash.Hash32
	storedCRCOffset int64
	payloadLength   uint32
}

// openFramePayload reads one frame length field and prepares a limited payload
// reader. limit is the exclusive file offset at which this frame must end.
func openFramePayload(file filesystem.File, frameOffset int64, limit int64) (*framePayload, error) {
	if frameOffset < 0 || limit < 0 || frameOffset > limit || limit-frameOffset < frameLengthSize {
		return nil, corruptf("frame offset %d is outside its %d-byte region", frameOffset, limit)
	}

	var lengthBytes [frameLengthSize]byte
	if err := readAtFull(file, frameOffset, lengthBytes[:]); err != nil {
		return nil, err
	}
	payloadLength := binary.LittleEndian.Uint32(lengthBytes[:])
	totalLength := uint64(frameOverhead) + uint64(payloadLength)
	if uint64(frameOffset)+totalLength > uint64(limit) {
		return nil, corruptf(
			"frame at offset %d with payload length %d exceeds region ending at %d",
			frameOffset,
			payloadLength,
			limit,
		)
	}

	checksum := crc32.New(castagnoliTable)
	checksum.Write(lengthBytes[:])
	limited := &io.LimitedReader{
		R: io.NewSectionReader(file, frameOffset+frameLengthSize, int64(payloadLength)),
		N: int64(payloadLength),
	}
	return &framePayload{
		reader:          io.TeeReader(limited, checksum),
		limited:         limited,
		checksum:        checksum,
		storedCRCOffset: frameOffset + frameLengthSize + int64(payloadLength),
		payloadLength:   payloadLength,
	}, nil
}

func (f *framePayload) totalLength() uint64 {
	return uint64(frameOverhead) + uint64(f.payloadLength)
}

func (f *framePayload) readFull(buffer []byte) error {
	if int64(len(buffer)) > f.limited.N {
		return corruptf(
			"framed block has %d payload bytes remaining, need %d",
			f.limited.N,
			len(buffer),
		)
	}
	if _, err := io.ReadFull(f.reader, buffer); err != nil {
		return corruptf("read framed block payload: %v", err)
	}
	return nil
}

func (f *framePayload) skip(count uint64) error {
	if count > uint64(f.limited.N) {
		return corruptf(
			"framed block has %d payload bytes remaining, need to skip %d",
			f.limited.N,
			count,
		)
	}
	if _, err := io.CopyN(io.Discard, f.reader, int64(count)); err != nil {
		return corruptf("skip framed block value: %v", err)
	}
	return nil
}

func (f *framePayload) finish(file filesystem.File) error {
	if f.limited.N != 0 {
		return corruptf("framed block has %d unread payload bytes", f.limited.N)
	}
	var storedBytes [frameCRCSize]byte
	if err := readAtFull(file, f.storedCRCOffset, storedBytes[:]); err != nil {
		return err
	}
	expected := binary.LittleEndian.Uint32(storedBytes[:])
	actual := f.checksum.Sum32()
	if actual != expected {
		return corruptf("framed block checksum %#08x, want %#08x", actual, expected)
	}
	return nil
}

// readAtFull reads exactly len(buffer) bytes at offset.
func readAtFull(file filesystem.File, offset int64, buffer []byte) error {
	if offset < 0 {
		return corruptf("negative read offset %d", offset)
	}
	read, err := file.ReadAt(buffer, offset)
	if read != len(buffer) {
		if err == nil {
			err = io.ErrUnexpectedEOF
		}
		return corruptf("read %d bytes at offset %d: %v", len(buffer), offset, err)
	}
	return nil
}

// resizeBytes returns a slice of exactly size bytes, reusing buffer capacity
// when possible.
func resizeBytes(buffer []byte, size int) []byte {
	if cap(buffer) >= size {
		return buffer[:size]
	}
	return make([]byte, size)
}

// computeFileChecksum returns CRC32C over every byte of the SSTable file.
func computeFileChecksum(file filesystem.File, fileSize uint64) (uint32, error) {
	checksum := crc32.New(castagnoliTable)
	reader := io.NewSectionReader(file, 0, int64(fileSize))
	buffer := make([]byte, 32*1024)
	if _, err := io.CopyBuffer(checksum, reader, buffer); err != nil {
		return 0, fmt.Errorf("compute SSTable whole-file checksum: %w", err)
	}
	return checksum.Sum32(), nil
}
