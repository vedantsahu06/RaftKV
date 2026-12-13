package sstable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/vedantsahu06/raftkv/internal/filesystem"
	"github.com/vedantsahu06/raftkv/internal/types"
)

// Get returns the newest version of key with a sequence at or below
// readSequence from the published SSTable described by table. The returned
// entry may be a tombstone (types.EntryTypeDelete); the caller must treat it as
// "not found" and must not search older tables.
//
// It reads only what one point lookup needs (SSTABLE_DESIGN.md §6): the footer,
// the sparse index and the one data block that can hold key, because all
// versions of a key are in one block. The index and the block are read whole
// so their checksums are verified. Anything that does not match the format, or
// a file whose size differs from the published metadata, is reported as
// ErrCorrupt instead of returning a wrong answer.
//
// The file is opened for this lookup only and closed before returning.
func Get(fsys filesystem.FS, path string, table Metadata, key []byte, readSequence types.Sequence) (Entry, bool, error) {
	if bytes.Compare(key, table.SmallestKey) < 0 || bytes.Compare(key, table.LargestKey) > 0 {
		return Entry{}, false, nil
	}

	file, err := fsys.Open(path)
	if err != nil {
		return Entry{}, false, fmt.Errorf("open SSTable %q: %w", path, err)
	}
	entry, found, lookupErr := lookup(file, table.FileSize, key, readSequence)
	closeErr := file.Close()
	if lookupErr != nil {
		return Entry{}, false, errors.Join(fmt.Errorf("look up key in SSTable %q: %w", path, lookupErr), closeErr)
	}
	if closeErr != nil {
		return Entry{}, false, fmt.Errorf("close SSTable %q: %w", path, closeErr)
	}
	return entry, found, nil
}

func lookup(file filesystem.File, fileSize uint64, key []byte, readSequence types.Sequence) (Entry, bool, error) {
	info, err := file.Stat()
	if err != nil {
		return Entry{}, false, err
	}
	if info.Size() < 0 || uint64(info.Size()) != fileSize || fileSize < headerSize+footerSize {
		return Entry{}, false, corruptf("file size %d, want %d from the Manifest", info.Size(), fileSize)
	}

	footerBytes := make([]byte, footerSize)
	if err := readAtFull(file, int64(fileSize-footerSize), footerBytes); err != nil {
		return Entry{}, false, err
	}
	footer, err := decodeFooter(footerBytes)
	if err != nil {
		return Entry{}, false, err
	}
	// The index lies between the data blocks and the metadata block.
	if footer.IndexOffset < headerSize || footer.MetadataOffset < footer.IndexOffset || footer.MetadataOffset > fileSize-footerSize {
		return Entry{}, false, corruptf("index offset %d and metadata offset %d are outside the file layout", footer.IndexOffset, footer.MetadataOffset)
	}

	blockOffset, blockLength, found, err := findBlock(file, int64(footer.IndexOffset), int64(footer.MetadataOffset), key)
	if err != nil || !found {
		return Entry{}, false, err
	}
	return searchBlock(file, blockOffset, blockLength, int64(footer.IndexOffset), key, readSequence)
}

// findBlock reads the whole sparse index and returns the last data block whose
// first key is at or below key: the only block that can contain key. found is
// false when key is below the first block's first key.
func findBlock(file filesystem.File, indexOffset, indexEnd int64, key []byte) (offset int64, length uint32, found bool, err error) {
	index, err := openFramePayload(file, indexOffset, indexEnd)
	if err != nil {
		return 0, 0, false, err
	}

	var firstKey []byte
	for index.limited.N > 0 {
		var fixed [indexFixedSize]byte
		if err := index.readFull(fixed[:]); err != nil {
			return 0, 0, false, err
		}
		keyLength := binary.LittleEndian.Uint32(fixed[indexKeyLenOffset:indexBlockOffsetOffset])
		blockOffset := binary.LittleEndian.Uint64(fixed[indexBlockOffsetOffset:indexBlockTotalLenOffset])
		blockLength := binary.LittleEndian.Uint32(fixed[indexBlockTotalLenOffset:indexFixedSize])
		if keyLength == 0 || keyLength > types.MaxKeySize {
			return 0, 0, false, corruptf("index first_key length %d is outside 1..%d", keyLength, types.MaxKeySize)
		}
		// readFull checks keyLength against the bytes left in the frame.
		firstKey = resizeBytes(firstKey, int(keyLength))
		if err := index.readFull(firstKey); err != nil {
			return 0, 0, false, err
		}
		// Keep reading after the match: the whole index must be read to check
		// its checksum.
		if bytes.Compare(firstKey, key) <= 0 {
			if blockOffset < headerSize || blockOffset >= uint64(indexOffset) {
				return 0, 0, false, corruptf("data block offset %d is outside the data region", blockOffset)
			}
			offset, length, found = int64(blockOffset), blockLength, true
		}
	}
	if err := index.finish(file); err != nil {
		return 0, 0, false, err
	}
	return offset, length, found, nil
}

// searchBlock reads one whole data block and returns the first version of key
// at or below readSequence. Within a key, versions are stored newest first, so
// the first match is the newest visible one.
func searchBlock(file filesystem.File, offset int64, length uint32, dataEnd int64, key []byte, readSequence types.Sequence) (Entry, bool, error) {
	block, err := openFramePayload(file, offset, dataEnd)
	if err != nil {
		return Entry{}, false, err
	}
	if block.totalLength() != uint64(length) {
		return Entry{}, false, corruptf("data block at offset %d has length %d, index says %d", offset, block.totalLength(), length)
	}

	var result Entry
	found := false
	for block.limited.N > 0 {
		entry, err := readEntry(block)
		if err != nil {
			return Entry{}, false, fmt.Errorf("data block at offset %d: %w", offset, err)
		}
		if !found && entry.Sequence <= readSequence && bytes.Equal(entry.Key, key) {
			if !entry.Type.Valid() {
				return Entry{}, false, corruptf("entry with sequence %d has unknown type %d", entry.Sequence, uint8(entry.Type))
			}
			result, found = entry, true
		}
	}
	if err := block.finish(file); err != nil {
		return Entry{}, false, fmt.Errorf("data block at offset %d: %w", offset, err)
	}
	return result, found, nil
}
