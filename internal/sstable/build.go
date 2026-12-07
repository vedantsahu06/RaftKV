package sstable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"path/filepath"

	"github.com/vedantsahu06/raftkv/internal/filesystem"
	"github.com/vedantsahu06/raftkv/internal/kverr"
	"github.com/vedantsahu06/raftkv/internal/types"
)

// CreationOptions identifies the table to create and the generation that
// produced it.
type CreationOptions struct {
	// ID is the stable SSTable ID allocated by the caller. The caller must not
	// reuse an observed ID.
	ID types.SSTableID

	// SourceWALSegmentID is both the source generation ID and the source WAL
	// segment ID in v1.
	SourceWALSegmentID types.SegmentID
}

// NextEntry returns the next entry in SSTable order. It returns done=true after
// the last entry. An error stops creation and leaves the source and any
// temporary file in place.
//
// The builder validates every returned entry. Callers should still iterate the
// immutable Memtable in user-key ascending and sequence-descending order; the
// builder rejects any other order rather than writing an invalid table.
type NextEntry func() (entry Entry, done bool, err error)

// Create writes, fully validates and durably names one SSTable file.
//
// Create does not publish the table. The returned Metadata describes a
// completely written, synced, read-back-validated and directory-durable file,
// but the table becomes part of the database only when a later Manifest
// publication durably references it.
//
// Protocol:
//
//  1. create an exclusive temporary file;
//  2. write the header, data blocks, sparse index, metadata and footer;
//  3. Sync the temporary file;
//  4. reopen it and fully validate the actual bytes;
//  5. close it and rename without replacing an existing final file;
//  6. make the SSTable directory entry durable.
//
// A failure after the temporary file exists leaves it in place for diagnosis.
// A failure after the rename leaves the final-named file in place as an
// unconfirmed orphan. Create never deletes or overwrites either artifact.
func Create(fsys filesystem.FS, dir string, options CreationOptions, next NextEntry) (Metadata, error) {
	if fsys == nil {
		return Metadata{}, fmt.Errorf("%w: filesystem must not be nil", kverr.ErrInvalidArgument)
	}
	if dir == "" {
		return Metadata{}, fmt.Errorf("%w: SSTable directory must not be empty", kverr.ErrInvalidArgument)
	}
	if next == nil {
		return Metadata{}, fmt.Errorf("%w: SSTable entry iterator must not be nil", kverr.ErrInvalidArgument)
	}
	if options.SourceWALSegmentID == 0 {
		return Metadata{}, fmt.Errorf("%w: source WAL segment ID must be at least 1", kverr.ErrInvalidArgument)
	}

	dir = filepath.Clean(dir)
	info, err := fsys.Stat(dir)
	if err != nil {
		return Metadata{}, fmt.Errorf("stat SSTable directory %q: %w", dir, err)
	}
	if !info.IsDir() {
		return Metadata{}, fmt.Errorf("%w: SSTable path %q is not a directory", kverr.ErrInvalidArgument, dir)
	}

	finalName, err := FileName(options.ID)
	if err != nil {
		return Metadata{}, err
	}
	tempName, err := TempFileName(options.ID)
	if err != nil {
		return Metadata{}, err
	}
	finalPath := filepath.Join(dir, finalName)
	tempPath := filepath.Join(dir, tempName)

	// Read and validate the first entry before creating any file. An empty
	// generation must produce no SSTable at all, and an invalid first entry
	// should not leave a header-only temporary file.
	first, done, err := next()
	if err != nil {
		return Metadata{}, fmt.Errorf("read first SSTable entry: %w", err)
	}
	if done {
		return Metadata{}, ErrEmptyTable
	}
	if _, err := validateEntry(first); err != nil {
		return Metadata{}, err
	}

	header, err := encodeHeader(options.ID, options.SourceWALSegmentID)
	if err != nil {
		return Metadata{}, err
	}

	tempFile, err := fsys.CreateExclusive(tempPath)
	if err != nil {
		return Metadata{}, fmt.Errorf("create temporary SSTable %q: %w", tempPath, err)
	}

	builder := &tableBuilder{
		file:       tempFile,
		path:       tempPath,
		options:    options,
		copyBuffer: make([]byte, 32*1024),
	}
	if err := builder.write(header); err != nil {
		return Metadata{}, builder.fail(fmt.Errorf("write SSTable header to %q: %w", tempPath, err))
	}
	if err := builder.addEntry(first); err != nil {
		return Metadata{}, builder.fail(err)
	}

	for {
		entry, done, err := next()
		if err != nil {
			return Metadata{}, builder.fail(fmt.Errorf("read SSTable entry: %w", err))
		}
		if done {
			break
		}
		if err := builder.addEntry(entry); err != nil {
			return Metadata{}, builder.fail(err)
		}
	}

	if err := builder.finish(); err != nil {
		return Metadata{}, builder.fail(err)
	}
	checksum, err := builder.computeChecksum()
	if err != nil {
		return Metadata{}, builder.fail(fmt.Errorf("compute checksum of temporary SSTable %q: %w", tempPath, err))
	}
	if err := builder.file.Sync(); err != nil {
		return Metadata{}, builder.fail(fmt.Errorf("sync temporary SSTable %q: %w", tempPath, err))
	}

	// The write handle is still open. Validation opens a separate read handle so
	// it checks the actual file bytes, not builder state.
	actual, err := validateSSTableFile(fsys, tempPath, options.ID, nil)
	if err != nil {
		return Metadata{}, builder.fail(fmt.Errorf("validate temporary SSTable %q: %w", tempPath, err))
	}

	// The validated file must match what the builder intended to write. The
	// builder checksum and validator checksum are computed independently from
	// the same bytes, so this also detects a checksum implementation mistake.
	expected := builder.metadata(finalName, checksum)
	if err := compareMetadata(expected, actual); err != nil {
		return Metadata{}, builder.fail(fmt.Errorf("created SSTable %q does not match its source entries: %w", tempPath, err))
	}

	// Close the temporary file before the namespace operation. The Windows
	// backend opens files without delete sharing, so an open handle can prevent
	// the rename.
	if err := builder.file.Close(); err != nil {
		builder.file = nil
		return Metadata{}, fmt.Errorf("close temporary SSTable %q before rename: %w", tempPath, err)
	}
	builder.file = nil

	if err := fsys.RenameNoReplace(tempPath, finalPath); err != nil {
		return Metadata{}, fmt.Errorf("publish SSTable %q as %q: %w", tempPath, finalPath, err)
	}

	// A successful file Sync does not make the new directory entry durable. Do
	// not report creation success before this platform operation succeeds. The
	// final-named file is retained even on failure because it is now an
	// unconfirmed orphan, not a temporary file that can be safely removed.
	if err := fsys.SyncDir(dir); err != nil {
		return Metadata{}, fmt.Errorf("make SSTable directory entry for %q durable: %w", finalPath, err)
	}

	return actual, nil
}

// tableBuilder writes one SSTable sequentially. It deliberately owns no
// concurrency: the flush path hands it one immutable, ordered source.
type tableBuilder struct {
	file    filesystem.File
	path    string
	options CreationOptions

	// offset is the current end of the file.
	offset int64

	entryCount uint64
	blockCount uint32

	blockOpen          bool
	blockStart         int64
	blockPayloadLength uint64
	blockFirstKey      []byte

	indexEntries []indexEntry

	smallestKey []byte
	minSequence types.Sequence
	maxSequence types.Sequence
	haveEntries bool

	// lastKey and lastSequence hold the previous input entry for ordering
	// checks. lastKey is reused to avoid retaining one key per entry.
	lastKey      []byte
	lastSequence types.Sequence
	haveLast     bool

	copyBuffer []byte
}

// validateEntry checks one builder input entry and returns its encoded size.
func validateEntry(entry Entry) (int, error) {
	if !entry.Type.Valid() {
		return 0, fmt.Errorf("%w: unknown entry type %d", ErrInvalidEntry, uint8(entry.Type))
	}
	if entry.Sequence == 0 {
		return 0, fmt.Errorf("%w: sequence number must be at least 1", ErrInvalidEntry)
	}
	if len(entry.Key) == 0 {
		return 0, fmt.Errorf("%w: key must not be empty", ErrInvalidEntry)
	}
	if len(entry.Key) > types.MaxKeySize {
		return 0, fmt.Errorf("%w: key length %d exceeds maximum %d", ErrInvalidEntry, len(entry.Key), types.MaxKeySize)
	}

	maxValueLength, ok := types.MaxValueSizeForKey(len(entry.Key))
	if !ok {
		return 0, fmt.Errorf("%w: key length %d is outside the valid range", ErrInvalidEntry, len(entry.Key))
	}
	if len(entry.Value) > maxValueLength {
		return 0, fmt.Errorf(
			"%w: value length %d exceeds maximum %d for a %d-byte key",
			ErrInvalidEntry,
			len(entry.Value),
			maxValueLength,
			len(entry.Key),
		)
	}
	if entry.Type == types.EntryTypeDelete && len(entry.Value) != 0 {
		return 0, fmt.Errorf("%w: delete entry must have an empty value, got %d bytes", ErrInvalidEntry, len(entry.Value))
	}
	return entry.encodedSize(), nil
}

// addEntry validates ordering and appends one entry to the current data block.
func (b *tableBuilder) addEntry(entry Entry) error {
	size, err := validateEntry(entry)
	if err != nil {
		return err
	}

	if b.haveLast {
		comparison := bytes.Compare(entry.Key, b.lastKey)
		if comparison < 0 {
			return fmt.Errorf("%w: key %q is smaller than previous key %q", ErrInvalidEntry, entry.Key, b.lastKey)
		}
		if comparison == 0 && entry.Sequence >= b.lastSequence {
			return fmt.Errorf(
				"%w: sequences for key %q must be strictly descending, got %d after %d",
				ErrInvalidEntry,
				entry.Key,
				entry.Sequence,
				b.lastSequence,
			)
		}
	}

	if !b.blockOpen {
		if err := b.startBlock(entry.Key); err != nil {
			return err
		}
	} else if !bytes.Equal(entry.Key, b.lastKey) && b.blockPayloadLength+uint64(size) > dataBlockTargetSize {
		// A key change is the only safe block boundary. If adding this new key
		// would exceed the target, close the block now. All versions of the
		// previous key stay together.
		if err := b.finalizeBlock(); err != nil {
			return err
		}
		if err := b.startBlock(entry.Key); err != nil {
			return err
		}
	}

	var fixed [entryFixedSize]byte
	binary.LittleEndian.PutUint32(fixed[entryKeyLenOffset:entryValueLenOffset], uint32(len(entry.Key)))
	binary.LittleEndian.PutUint32(fixed[entryValueLenOffset:entrySequenceOffset], uint32(len(entry.Value)))
	binary.LittleEndian.PutUint64(fixed[entrySequenceOffset:entryTypeOffset], uint64(entry.Sequence))
	fixed[entryTypeOffset] = byte(entry.Type)

	if err := b.write(fixed[:]); err != nil {
		return fmt.Errorf("write SSTable entry header: %w", err)
	}
	if err := b.write(entry.Key); err != nil {
		return fmt.Errorf("write SSTable entry key: %w", err)
	}
	if err := b.write(entry.Value); err != nil {
		return fmt.Errorf("write SSTable entry value: %w", err)
	}
	b.blockPayloadLength += uint64(size)

	if !b.haveEntries {
		b.smallestKey = bytes.Clone(entry.Key)
		b.minSequence = entry.Sequence
		b.maxSequence = entry.Sequence
		b.haveEntries = true
	} else {
		if entry.Sequence < b.minSequence {
			b.minSequence = entry.Sequence
		}
		if entry.Sequence > b.maxSequence {
			b.maxSequence = entry.Sequence
		}
	}

	b.lastKey = append(b.lastKey[:0], entry.Key...)
	b.lastSequence = entry.Sequence
	b.haveLast = true
	b.entryCount++
	return nil
}

// startBlock writes the four-byte length placeholder for a new data block.
func (b *tableBuilder) startBlock(firstKey []byte) error {
	b.blockStart = b.offset
	var placeholder [frameLengthSize]byte
	if err := b.write(placeholder[:]); err != nil {
		return fmt.Errorf("write SSTable data block placeholder: %w", err)
	}
	b.blockPayloadLength = 0
	b.blockFirstKey = bytes.Clone(firstKey)
	b.blockOpen = true
	return nil
}

// finalizeBlock computes the block CRC from the bytes on disk, writes the
// length and CRC fields, and appends the sparse-index entry.
func (b *tableBuilder) finalizeBlock() error {
	if !b.blockOpen {
		return errors.New("raftkv: internal error: no open SSTable data block")
	}
	if b.blockPayloadLength == 0 {
		return errors.New("raftkv: internal error: empty SSTable data block")
	}
	if b.blockPayloadLength > math.MaxUint32 {
		return fmt.Errorf("%w: data block payload length %d exceeds %d", ErrInvalidEntry, b.blockPayloadLength, uint64(math.MaxUint32))
	}

	payloadLength := uint32(b.blockPayloadLength)
	totalLength := uint64(frameOverhead) + uint64(payloadLength)
	if totalLength > math.MaxUint32 {
		return fmt.Errorf("%w: framed data block length %d exceeds %d", ErrInvalidEntry, totalLength, uint64(math.MaxUint32))
	}

	var lengthBytes [frameLengthSize]byte
	binary.LittleEndian.PutUint32(lengthBytes[:], payloadLength)

	// The block checksum covers the length field followed by the payload. The
	// length is not known until the block closes, so the payload is read back
	// from the file with a streaming CRC. This avoids buffering an arbitrarily
	// large group of versions for one key.
	checksum := crc32.New(castagnoliTable)
	checksum.Write(lengthBytes[:])
	payloadReader := io.NewSectionReader(b.file, b.blockStart+frameLengthSize, int64(payloadLength))
	if _, err := io.CopyBuffer(checksum, payloadReader, b.copyBuffer); err != nil {
		return fmt.Errorf("read SSTable data block for checksum: %w", err)
	}

	var checksumBytes [frameCRCSize]byte
	binary.LittleEndian.PutUint32(checksumBytes[:], checksum.Sum32())

	if err := writeAtAll(b.file, lengthBytes[:], b.blockStart); err != nil {
		return fmt.Errorf("write SSTable data block length: %w", err)
	}
	if err := writeAtAll(b.file, checksumBytes[:], b.blockStart+frameLengthSize+int64(payloadLength)); err != nil {
		return fmt.Errorf("write SSTable data block checksum: %w", err)
	}

	b.offset = b.blockStart + int64(totalLength)
	if _, err := b.file.Seek(b.offset, io.SeekStart); err != nil {
		return fmt.Errorf("seek to end of SSTable data block: %w", err)
	}
	if b.blockCount == math.MaxUint32 {
		return fmt.Errorf("%w: too many SSTable data blocks", ErrInvalidEntry)
	}
	b.indexEntries = append(b.indexEntries, indexEntry{
		FirstKey:      b.blockFirstKey,
		BlockOffset:   uint64(b.blockStart),
		BlockTotalLen: uint32(totalLength),
	})
	b.blockCount++
	b.blockOpen = false
	b.blockFirstKey = nil
	return nil
}

// finish writes the final data block, sparse index, metadata block and footer.
func (b *tableBuilder) finish() error {
	if b.blockOpen {
		if err := b.finalizeBlock(); err != nil {
			return err
		}
	}
	if b.blockCount == 0 || b.entryCount == 0 {
		return ErrEmptyTable
	}

	indexPayload, err := encodeIndexPayload(b.indexEntries)
	if err != nil {
		return err
	}
	indexFrame, err := encodeFrame(indexPayload)
	if err != nil {
		return err
	}
	if len(indexFrame) > math.MaxUint32 {
		return fmt.Errorf("%w: sparse index frame length %d exceeds %d", ErrInvalidEntry, len(indexFrame), uint64(math.MaxUint32))
	}
	indexOffset := b.offset
	if err := b.write(indexFrame); err != nil {
		return fmt.Errorf("write SSTable sparse index: %w", err)
	}

	metadata := metadataBlock{
		ID:                 b.options.ID,
		SourceGenerationID: b.options.SourceWALSegmentID,
		SourceWALSegmentID: b.options.SourceWALSegmentID,
		EntryCount:         b.entryCount,
		DataBlockCount:     b.blockCount,
		IndexEntryCount:    b.blockCount,
		SmallestSequence:   b.minSequence,
		LargestSequence:    b.maxSequence,
		SmallestKey:        b.smallestKey,
		LargestKey:         b.lastKey,
	}
	metadataPayload, err := encodeMetadataPayload(metadata)
	if err != nil {
		return err
	}
	metadataFrame, err := encodeFrame(metadataPayload)
	if err != nil {
		return err
	}
	if len(metadataFrame) > math.MaxUint32 {
		return fmt.Errorf("%w: metadata frame length %d exceeds %d", ErrInvalidEntry, len(metadataFrame), uint64(math.MaxUint32))
	}
	metadataOffset := b.offset
	if err := b.write(metadataFrame); err != nil {
		return fmt.Errorf("write SSTable metadata: %w", err)
	}

	footer, err := encodeFooter(footerFields{
		IndexOffset:    uint64(indexOffset),
		IndexLength:    uint32(len(indexFrame)),
		MetadataOffset: uint64(metadataOffset),
		MetadataLength: uint32(len(metadataFrame)),
	})
	if err != nil {
		return err
	}
	if err := b.write(footer); err != nil {
		return fmt.Errorf("write SSTable footer: %w", err)
	}
	return nil
}

// computeChecksum returns CRC32C over the complete bytes written so far. It is
// called after all block fix-ups and the footer are written, so the checksum
// covers the file's final bytes rather than intermediate placeholders.
func (b *tableBuilder) computeChecksum() (uint32, error) {
	checksum := crc32.New(castagnoliTable)
	reader := io.NewSectionReader(b.file, 0, b.offset)
	if _, err := io.CopyBuffer(checksum, reader, b.copyBuffer); err != nil {
		return 0, err
	}
	return checksum.Sum32(), nil
}

// metadata returns the Manifest-facing description the builder intended to
// write.
func (b *tableBuilder) metadata(filename string, checksum uint32) Metadata {
	return Metadata{
		ID:                 b.options.ID,
		Filename:           filename,
		Level:              LevelZero,
		FileSize:           uint64(b.offset),
		SmallestKey:        bytes.Clone(b.smallestKey),
		LargestKey:         bytes.Clone(b.lastKey),
		MinSequence:        b.minSequence,
		MaxSequence:        b.maxSequence,
		Checksum:           checksum,
		SourceWALSegmentID: b.options.SourceWALSegmentID,
	}
}

// write appends data and advances the tracked file offset.
func (b *tableBuilder) write(data []byte) error {
	if err := writeAll(b.file, data); err != nil {
		return err
	}
	b.offset += int64(len(data))
	return nil
}

// fail closes the temporary file without removing it. The design requires a
// failed or invalid creation artifact to be retained for diagnosis.
func (b *tableBuilder) fail(cause error) error {
	if b.file == nil {
		return cause
	}
	closeErr := b.file.Close()
	b.file = nil
	if closeErr != nil {
		return errors.Join(cause, fmt.Errorf("close temporary SSTable %q: %w", b.path, closeErr))
	}
	return cause
}

func writeAll(file filesystem.File, data []byte) error {
	written, err := file.Write(data)
	if err != nil {
		return err
	}
	if written != len(data) {
		return io.ErrShortWrite
	}
	return nil
}

func writeAtAll(file filesystem.File, data []byte, offset int64) error {
	written, err := file.WriteAt(data, offset)
	if err != nil {
		return err
	}
	if written != len(data) {
		return io.ErrShortWrite
	}
	return nil
}
