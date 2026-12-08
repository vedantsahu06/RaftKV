package sstable

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/vedantsahu06/raftkv/internal/filesystem"
	"github.com/vedantsahu06/raftkv/internal/types"
)

// ReadEntries fully validates one final-named SSTable and returns its metadata
// and every entry in SSTable order (user key ascending, sequence descending).
//
// It exists for recovery reconstruction, which must compare an SSTable with its
// source WAL record by record. It loads the whole table into memory; a table
// holds one Memtable generation, so its size is bounded by the Memtable limit.
// It is not a point-read path.
func ReadEntries(fsys filesystem.FS, path string) (Metadata, []Entry, error) {
	metadata, err := ValidateFile(fsys, path, nil)
	if err != nil {
		return Metadata{}, nil, err
	}

	file, err := fsys.Open(path)
	if err != nil {
		return Metadata{}, nil, fmt.Errorf("open SSTable %q: %w", path, err)
	}
	entries, readErr := readAllEntries(file, metadata.FileSize)
	closeErr := file.Close()
	if readErr != nil {
		if closeErr != nil {
			return Metadata{}, nil, errors.Join(readErr, fmt.Errorf("close SSTable %q: %w", path, closeErr))
		}
		return Metadata{}, nil, fmt.Errorf("read entries of SSTable %q: %w", path, readErr)
	}
	if closeErr != nil {
		return Metadata{}, nil, fmt.Errorf("close SSTable %q: %w", path, closeErr)
	}
	return metadata, entries, nil
}

// readAllEntries walks the data blocks between the header and the sparse index.
// The file was fully validated just before, but every frame bound and CRC is
// still checked, so a file that changed in between fails instead of returning
// wrong entries.
func readAllEntries(file filesystem.File, fileSize uint64) ([]Entry, error) {
	footerBytes := make([]byte, footerSize)
	if err := readAtFull(file, int64(fileSize-footerSize), footerBytes); err != nil {
		return nil, err
	}
	footer, err := decodeFooter(footerBytes)
	if err != nil {
		return nil, err
	}
	dataEnd := int64(footer.IndexOffset)

	var entries []Entry
	for blockOffset := int64(headerSize); blockOffset < dataEnd; {
		frame, err := openFramePayload(file, blockOffset, dataEnd)
		if err != nil {
			return nil, err
		}
		for frame.limited.N > 0 {
			entry, err := readEntry(frame)
			if err != nil {
				return nil, fmt.Errorf("data block at offset %d: %w", blockOffset, err)
			}
			entries = append(entries, entry)
		}
		if err := frame.finish(file); err != nil {
			return nil, fmt.Errorf("data block at offset %d: %w", blockOffset, err)
		}
		blockOffset += int64(frame.totalLength())
	}
	return entries, nil
}

// readEntry decodes one entry: key length, value length, sequence, type, key,
// value. Lengths are checked against the remaining block bytes before any
// allocation.
func readEntry(frame *framePayload) (Entry, error) {
	var fixed [entryFixedSize]byte
	if err := frame.readFull(fixed[:]); err != nil {
		return Entry{}, err
	}
	keyLength := uint64(binary.LittleEndian.Uint32(fixed[entryKeyLenOffset:entryValueLenOffset]))
	valueLength := uint64(binary.LittleEndian.Uint32(fixed[entryValueLenOffset:entrySequenceOffset]))
	if keyLength+valueLength > uint64(frame.limited.N) {
		return Entry{}, corruptf("entry key plus value length %d exceeds %d remaining block bytes", keyLength+valueLength, frame.limited.N)
	}

	entry := Entry{
		Sequence: types.Sequence(binary.LittleEndian.Uint64(fixed[entrySequenceOffset:entryTypeOffset])),
		Type:     types.EntryType(fixed[entryTypeOffset]),
		Key:      make([]byte, keyLength),
		Value:    make([]byte, valueLength),
	}
	if err := frame.readFull(entry.Key); err != nil {
		return Entry{}, err
	}
	if err := frame.readFull(entry.Value); err != nil {
		return Entry{}, err
	}
	return entry, nil
}
