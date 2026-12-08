package recovery

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"slices"

	"github.com/vedantsahu06/raftkv/internal/dbdir"
	"github.com/vedantsahu06/raftkv/internal/filesystem"
	"github.com/vedantsahu06/raftkv/internal/manifest"
	"github.com/vedantsahu06/raftkv/internal/sstable"
	"github.com/vedantsahu06/raftkv/internal/types"
	"github.com/vedantsahu06/raftkv/internal/wal"
)

// reconstruct builds a candidate Manifest from SSTable and WAL evidence when no
// existing Manifest is usable (RECOVERY_AND_DURABILITY.md §8). It only reads;
// Recover publishes the candidate after every other check has passed.
//
// Every final SSTable is adopted, and reconstruction succeeds only when:
//
//   - every final SSTable is fully valid;
//   - each SSTable's source WAL segment is present, complete and holds exactly
//     the same records as the SSTable;
//   - no two SSTables claim the same generation;
//   - ordered by sequence, the SSTables cover one contiguous range from 1.
//
// An SSTable that does not fit is not skipped: it makes completeness
// unprovable, so reconstruction fails and every file is preserved. The WAL
// checks for the remaining segments (replay starts at watermark + 1, no
// straddling, no gaps) are the same as for a normal Manifest and are done
// afterwards by mapSegments.
func reconstruct(fsys filesystem.FS, layout dbdir.Layout) (manifest.Manifest, error) {
	scan, err := sstable.ScanIDs(fsys, layout.SSTables)
	if err != nil {
		return manifest.Manifest{}, err
	}
	if len(scan.Malformed) > 0 {
		return manifest.Manifest{}, fmt.Errorf("%w: unexpected SSTable directory entries %q", ErrInconsistent, scan.Malformed)
	}
	finalIDs, err := listFinalSSTables(fsys, layout.SSTables)
	if err != nil {
		return manifest.Manifest{}, err
	}

	var tables []sstable.Metadata
	tableBySegment := make(map[types.SegmentID]types.SSTableID)
	for _, id := range finalIDs {
		name, err := sstable.FileName(id)
		if err != nil {
			return manifest.Manifest{}, err
		}
		metadata, entries, err := sstable.ReadEntries(fsys, filepath.Join(layout.SSTables, name))
		if err != nil {
			return manifest.Manifest{}, fmt.Errorf("%w: SSTable %s is not valid: %w", ErrInconsistent, name, err)
		}

		segment := metadata.SourceWALSegmentID
		if otherID, exists := tableBySegment[segment]; exists {
			return manifest.Manifest{}, fmt.Errorf("%w: SSTables %d and %d both claim WAL segment %d", ErrInconsistent, otherID, metadata.ID, segment)
		}
		tableBySegment[segment] = metadata.ID

		if err := matchSourceSegment(fsys, layout.WAL, metadata, entries); err != nil {
			return manifest.Manifest{}, err
		}
		tables = append(tables, metadata)
	}

	// The adopted tables must form one gap-free prefix of the sequence space.
	bySequence := slices.Clone(tables)
	slices.SortFunc(bySequence, func(a, b sstable.Metadata) int {
		return cmp.Compare(a.MinSequence, b.MinSequence)
	})
	var watermark types.Sequence
	for _, table := range bySequence {
		if table.MinSequence != watermark+1 {
			return manifest.Manifest{}, fmt.Errorf("%w: SSTable %d starts at sequence %d, want %d (sequence ranges must be contiguous from 1)", ErrInconsistent, table.ID, table.MinSequence, watermark+1)
		}
		watermark = table.MaxSequence
	}

	nextID, err := sstable.NextID(sstable.MinID, scan)
	if err != nil {
		return manifest.Manifest{}, err
	}

	// finalIDs is ascending, so tables is already in the SSTable ID order the
	// Manifest requires.
	return manifest.Manifest{
		FormatVersion:     manifest.FormatVersion,
		FlushedThroughSeq: watermark,
		NextSSTableID:     nextID,
		SSTables:          tables,
	}, nil
}

// matchSourceSegment proves that an SSTable is exactly the flush of its source
// WAL segment: the segment exists and is complete, and every SSTable entry
// equals exactly one WAL record with the same sequence, type, key and value.
// Equal counts plus a one-to-one match mean neither side has extra records.
func matchSourceSegment(fsys filesystem.FS, walDir string, table sstable.Metadata, entries []sstable.Entry) error {
	segment := table.SourceWALSegmentID
	name, err := wal.SegmentFileName(segment)
	if err != nil {
		return err
	}
	contents, err := wal.ReadSegment(fsys, filepath.Join(walDir, name))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("%w: source WAL segment %d of SSTable %d is missing", ErrInconsistent, segment, table.ID)
		}
		return err
	}
	// A flushed generation was sealed, and a sealed segment is complete.
	if contents.IncompleteTail {
		return fmt.Errorf("%w: source WAL segment %d of SSTable %d ends with an incomplete record", ErrInconsistent, segment, table.ID)
	}
	if len(contents.Records) != len(entries) {
		return fmt.Errorf("%w: SSTable %d has %d entries but its source WAL segment %d has %d records", ErrInconsistent, table.ID, len(entries), segment, len(contents.Records))
	}

	unmatched := make(map[types.Sequence]wal.Record, len(contents.Records))
	for _, record := range contents.Records {
		unmatched[record.Sequence] = record
	}
	for _, entry := range entries {
		record, found := unmatched[entry.Sequence]
		if !found || record.Type != entry.Type || !bytes.Equal(record.Key, entry.Key) || !bytes.Equal(record.Value, entry.Value) {
			return fmt.Errorf("%w: SSTable %d entry with sequence %d does not match its source WAL segment %d", ErrInconsistent, table.ID, entry.Sequence, segment)
		}
		delete(unmatched, entry.Sequence)
	}
	return nil
}

// listFinalSSTables returns the IDs of the final-named SSTable files in dir,
// sorted ascending. Temporary files are never adopted.
func listFinalSSTables(fsys filesystem.FS, dir string) ([]types.SSTableID, error) {
	entries, err := fsys.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read SSTable directory %q: %w", dir, err)
	}
	var ids []types.SSTableID
	for _, entry := range entries {
		id, err := sstable.ParseFileName(entry.Name())
		if err == nil && !entry.IsDir() {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids, nil
}
