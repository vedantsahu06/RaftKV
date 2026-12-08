package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/vedantsahu06/raftkv/internal/filesystem"
	"github.com/vedantsahu06/raftkv/internal/kverr"
	"github.com/vedantsahu06/raftkv/internal/types"
)

// recordLengthFieldSize is the size of the leading record length field.
const recordLengthFieldSize = 4

// SegmentContents is the validated content of one final WAL segment.
type SegmentContents struct {
	// ID is the segment ID from the filename, confirmed by the header.
	ID types.SegmentID

	// Records holds every complete record in file order. Sequence numbers
	// increase by exactly one from record to record. Each record owns its key
	// and value bytes.
	Records []Record

	// ValidLength is the file offset just after the last complete record, or
	// just after the header when the segment has no records.
	ValidLength int64

	// IncompleteTail reports that the bytes after ValidLength are the start of
	// a record that was cut off by end of file.
	//
	// Only the newest segment may be repaired by truncating at ValidLength. In
	// any other segment an incomplete tail is fatal corruption. ReadSegment
	// cannot know which segment is newest, so the caller must make that
	// decision.
	IncompleteTail bool
}

// ListSegments returns the IDs of every final WAL segment in dir, sorted
// ascending.
//
// Temporary segment files are ignored: a temporary file was never accepted for
// writes. Any other entry whose name starts with "wal-" is reported as
// corruption, because an unexplained WAL artifact could hide records that
// recovery would otherwise skip. Names without the "wal-" prefix are not WAL
// artifacts and are ignored.
func ListSegments(fsys filesystem.FS, dir string) ([]types.SegmentID, error) {
	entries, err := fsys.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read WAL directory %q: %w", dir, err)
	}

	var ids []types.SegmentID
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, segmentNamePrefix) {
			continue
		}
		if _, err := ParseSegmentTempFileName(name); err == nil && !entry.IsDir() {
			continue
		}

		id, err := ParseSegmentFileName(name)
		if err != nil || entry.IsDir() {
			return nil, fmt.Errorf("%w: unexpected WAL directory entry %q in %q", ErrCorrupt, name, dir)
		}
		ids = append(ids, id)
	}

	slices.Sort(ids)
	return ids, nil
}

// ReadSegment reads and fully validates one final WAL segment. It never
// modifies the file.
//
// It validates the header and its agreement with the filename, then every
// record's framing, fields, checksum and sequence order. A record cut off by
// end of file is reported through IncompleteTail rather than as an error. Every
// other problem wraps ErrCorrupt, including a complete record with a bad
// checksum: such a record may have been acknowledged, so it must never be
// mistaken for an incomplete tail. I/O errors are returned without ErrCorrupt
// so the caller does not treat an unreadable file as known corruption.
func ReadSegment(fsys filesystem.FS, path string) (SegmentContents, error) {
	id, err := ParseSegmentFileName(filepath.Base(path))
	if err != nil {
		return SegmentContents{}, err
	}

	file, err := fsys.Open(path)
	if err != nil {
		return SegmentContents{}, fmt.Errorf("open WAL segment %q: %w", path, err)
	}

	contents, readErr := readSegment(file, path, id)
	closeErr := file.Close()
	if readErr != nil {
		if closeErr != nil {
			return SegmentContents{}, errors.Join(readErr, fmt.Errorf("close WAL segment %q: %w", path, closeErr))
		}
		return SegmentContents{}, readErr
	}
	if closeErr != nil {
		return SegmentContents{}, fmt.Errorf("close WAL segment %q: %w", path, closeErr)
	}
	return contents, nil
}

func readSegment(file filesystem.File, path string, id types.SegmentID) (SegmentContents, error) {
	info, err := file.Stat()
	if err != nil {
		return SegmentContents{}, fmt.Errorf("stat WAL segment %q: %w", path, err)
	}
	size := info.Size()

	// A final segment name is created only after its complete header was
	// synced, so a short header is corruption, not an incomplete tail.
	if size < types.WALSegmentHeaderSize {
		return SegmentContents{}, fmt.Errorf("%w: WAL segment %q has size %d, smaller than the %d-byte header", ErrCorrupt, path, size, types.WALSegmentHeaderSize)
	}

	reader := bufio.NewReaderSize(file, 64*1024)

	header := make([]byte, types.WALSegmentHeaderSize)
	if _, err := io.ReadFull(reader, header); err != nil {
		return SegmentContents{}, fmt.Errorf("read header of WAL segment %q: %w", path, err)
	}
	headerID, err := DecodeSegmentHeader(header)
	if err != nil {
		return SegmentContents{}, fmt.Errorf("WAL segment %q: %w", path, err)
	}
	if headerID != id {
		return SegmentContents{}, fmt.Errorf("%w: WAL segment %q header has segment ID %d, filename has %d", ErrCorrupt, path, headerID, id)
	}

	contents := SegmentContents{
		ID:          id,
		ValidLength: types.WALSegmentHeaderSize,
	}
	offset := int64(types.WALSegmentHeaderSize)

	for offset < size {
		remaining := size - offset
		if remaining < recordLengthFieldSize {
			contents.IncompleteTail = true
			break
		}

		var lengthField [recordLengthFieldSize]byte
		if _, err := io.ReadFull(reader, lengthField[:]); err != nil {
			return SegmentContents{}, fmt.Errorf("read WAL segment %q at offset %d: %w", path, offset, err)
		}
		recordLen := int64(binary.LittleEndian.Uint32(lengthField[:]))

		// A complete length field outside the format bounds is corruption even
		// when the file ends early. Checking both bounds here also guarantees
		// that the allocation below never exceeds the 16 MiB record limit.
		if recordLen < types.WALRecordOverhead || recordLen > types.MaxRecordSize {
			return SegmentContents{}, fmt.Errorf("%w: WAL segment %q record at offset %d has length %d outside %d..%d", ErrCorrupt, path, offset, recordLen, types.WALRecordOverhead, types.MaxRecordSize)
		}
		if recordLen > remaining {
			contents.IncompleteTail = true
			break
		}

		// Each record gets its own frame, so the decoded key and value slices
		// remain valid after the next record is read.
		frame := make([]byte, recordLen)
		copy(frame, lengthField[:])
		if _, err := io.ReadFull(reader, frame[recordLengthFieldSize:]); err != nil {
			return SegmentContents{}, fmt.Errorf("read WAL segment %q at offset %d: %w", path, offset, err)
		}

		record, err := DecodeRecord(frame)
		if err != nil {
			return SegmentContents{}, fmt.Errorf("WAL segment %q record at offset %d: %w", path, offset, err)
		}
		if len(contents.Records) > 0 {
			previous := contents.Records[len(contents.Records)-1].Sequence
			if record.Sequence != previous+1 {
				return SegmentContents{}, fmt.Errorf("%w: WAL segment %q record at offset %d has sequence %d after %d, want %d", ErrCorrupt, path, offset, record.Sequence, previous, previous+1)
			}
		}

		contents.Records = append(contents.Records, record)
		offset += recordLen
		contents.ValidLength = offset
	}

	return contents, nil
}

// TruncateTail removes an incomplete final record from a WAL segment and makes
// the new file size durable with a file Sync.
//
// validLength must be the ValidLength that ReadSegment reported for this
// segment together with IncompleteTail. Recovery may call TruncateTail only for
// the newest segment, and only after every other recovery check has passed: a
// failed recovery must leave all files unchanged.
//
// File size is file metadata flushed by Sync; no directory entry changes, so no
// directory durability operation is required.
func TruncateTail(fsys filesystem.FS, path string, validLength int64) error {
	if validLength < types.WALSegmentHeaderSize {
		return fmt.Errorf("%w: WAL truncation length %d is smaller than the %d-byte header", kverr.ErrInvalidArgument, validLength, types.WALSegmentHeaderSize)
	}

	file, err := fsys.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return fmt.Errorf("open WAL segment %q for truncation: %w", path, err)
	}

	truncateErr := truncateOpenFile(file, path, validLength)
	closeErr := file.Close()
	if truncateErr != nil {
		if closeErr != nil {
			return errors.Join(truncateErr, fmt.Errorf("close WAL segment %q: %w", path, closeErr))
		}
		return truncateErr
	}
	if closeErr != nil {
		return fmt.Errorf("close WAL segment %q after truncation: %w", path, closeErr)
	}
	return nil
}

func truncateOpenFile(file filesystem.File, path string, validLength int64) error {
	info, err := file.Stat()
	if err != nil {
		return fmt.Errorf("stat WAL segment %q: %w", path, err)
	}
	// Truncation must only ever shorten the file. Refusing other lengths
	// guards against a caller passing a stale or unrelated length.
	if info.Size() <= validLength {
		return fmt.Errorf("%w: WAL segment %q has size %d; truncation length %d must be smaller", kverr.ErrInvalidArgument, path, info.Size(), validLength)
	}

	if err := file.Truncate(validLength); err != nil {
		return fmt.Errorf("truncate WAL segment %q to %d bytes: %w", path, validLength, err)
	}
	if err := file.Sync(); err != nil {
		return fmt.Errorf("sync truncated WAL segment %q: %w", path, err)
	}
	return nil
}
