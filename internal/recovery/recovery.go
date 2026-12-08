package recovery

import (
	"errors"
	"fmt"
	"path/filepath"

	"github.com/vedantsahu06/raftkv/internal/dbdir"
	"github.com/vedantsahu06/raftkv/internal/filesystem"
	"github.com/vedantsahu06/raftkv/internal/manifest"
	"github.com/vedantsahu06/raftkv/internal/sstable"
	"github.com/vedantsahu06/raftkv/internal/types"
	"github.com/vedantsahu06/raftkv/internal/wal"
)

// ErrInconsistent reports database files that are individually readable but do
// not form one consistent history, for example a sequence gap, a WAL segment
// that straddles the flushed watermark, or a WAL segment that disagrees with
// the published SSTable built from it. Recovery never guesses past it.
var ErrInconsistent = errors.New("raftkv: database files are inconsistent")

// Generation is one WAL segment whose records are not yet represented in a
// published SSTable. The Engine rebuilds one sealed Memtable from it.
type Generation struct {
	// SegmentID is the WAL segment ID, which is also the generation ID.
	SegmentID types.SegmentID

	// Records holds every record of the segment in ascending sequence order.
	// The slice is never empty.
	Records []wal.Record
}

// Result describes the recovered database state.
type Result struct {
	// Manifest is the selected authoritative Manifest. Every SSTable it lists
	// was fully validated.
	Manifest manifest.Manifest

	// Reconstructed reports that no existing Manifest was usable and Manifest
	// is a fresh version published from proven SSTable and WAL evidence.
	Reconstructed bool

	// FlushedSegments lists present WAL segments whose records are all
	// represented by a published SSTable. They contribute nothing to replay.
	FlushedSegments []types.SegmentID

	// EmptySegments lists present WAL segments with no records. An empty
	// generation is valid, needs no replay and produces no SSTable.
	EmptySegments []types.SegmentID

	// Generations lists the unflushed generations in ascending segment order.
	// Their sequences continue the Manifest watermark without gaps.
	Generations []Generation

	// TruncatedSegment is the newest segment whose incomplete final record was
	// removed, or zero when nothing was truncated.
	TruncatedSegment types.SegmentID

	// NextSequence is one greater than the highest recovered or flushed
	// sequence. It is never reset to 1 for an existing database.
	NextSequence types.Sequence

	// NextSegmentID is the ID for the fresh active WAL segment. It is greater
	// than every observed WAL file and every generation recorded by the
	// Manifest, so a generation ID is never reused.
	NextSegmentID types.SegmentID

	// NextSSTableID is the next SSTable ID that may be allocated.
	NextSSTableID types.SSTableID
}

// Recover validates the database at layout and returns its recovered state.
//
// The steps are:
//
//  1. select the newest Manifest whose referenced SSTables all fully validate;
//     if none is usable, build a candidate by reconstruction;
//  2. read every WAL segment and map it against the Manifest watermark;
//  3. compute the next sequence, WAL segment ID and SSTable ID;
//  4. only then write: publish the reconstructed Manifest, if any, and
//     truncate an incomplete tail in the newest WAL segment.
//
// When no Manifest is usable and reconstruction cannot prove a complete state,
// the error wraps both manifest.ErrNoValidManifest and the reconstruction
// failure, and no file is changed.
func Recover(fsys filesystem.FS, layout dbdir.Layout) (Result, error) {
	selected, err := selectManifest(fsys, layout)
	reconstructed := false
	if errors.Is(err, manifest.ErrNoValidManifest) {
		candidate, reconstructErr := reconstruct(fsys, layout)
		if reconstructErr != nil {
			return Result{}, fmt.Errorf("%w; reconstruction failed: %w", err, reconstructErr)
		}
		selected, err, reconstructed = candidate, nil, true
	}
	if err != nil {
		return Result{}, err
	}

	result, tail, err := mapSegments(fsys, layout.WAL, selected)
	if err != nil {
		return Result{}, err
	}
	result.Manifest = selected

	result.NextSequence, err = nextSequence(selected, result.Generations)
	if err != nil {
		return Result{}, err
	}
	result.NextSegmentID, err = nextSegmentID(fsys, layout.WAL, selected)
	if err != nil {
		return Result{}, err
	}
	result.NextSSTableID, err = nextSSTableID(fsys, layout.SSTables, selected)
	if err != nil {
		return Result{}, err
	}

	// Every check has passed. Only now may files be modified.
	//
	// A reconstructed state must be durably published before writes are
	// admitted (RECOVERY_AND_DURABILITY.md §8.2). Publish rechecks the
	// candidate's schema and never overwrites an existing Manifest.
	if reconstructed {
		publisher, err := manifest.NewPublisher(fsys, layout.Manifest)
		if err != nil {
			return Result{}, err
		}
		published, err := publisher.Publish(selected)
		if err != nil {
			return Result{}, fmt.Errorf("publish reconstructed Manifest: %w", err)
		}
		result.Manifest = published
		result.Reconstructed = true
	}

	if tail != nil {
		if err := wal.TruncateTail(fsys, tail.path, tail.validLength); err != nil {
			return Result{}, fmt.Errorf("truncate incomplete tail of WAL segment %d: %w", tail.segmentID, err)
		}
		result.TruncatedSegment = tail.segmentID
	}
	return result, nil
}

// selectManifest returns the newest Manifest whose every referenced SSTable
// exists and passes full validation, including agreement with the Manifest
// metadata. An unusable version makes recovery fall back to the next older one.
func selectManifest(fsys filesystem.FS, layout dbdir.Layout) (manifest.Manifest, error) {
	scan, err := manifest.ScanVersions(fsys, layout.Manifest)
	if err != nil {
		return manifest.Manifest{}, err
	}
	if len(scan.Malformed) > 0 {
		return manifest.Manifest{}, fmt.Errorf("%w: unexpected Manifest directory entries %q", ErrInconsistent, scan.Malformed)
	}

	validateSSTables := func(m manifest.Manifest) error {
		for _, table := range m.SSTables {
			path := filepath.Join(layout.SSTables, table.Filename)
			if _, err := sstable.ValidateFile(fsys, path, &table); err != nil {
				return fmt.Errorf("SSTable %d: %w", table.ID, err)
			}
		}
		return nil
	}
	return manifest.LoadLatest(fsys, layout.Manifest, validateSSTables)
}

// tailTruncation remembers an incomplete tail found during the read-only scan,
// so it can be removed after every check has passed.
type tailTruncation struct {
	segmentID   types.SegmentID
	path        string
	validLength int64
}

// mapSegments reads every WAL segment in ascending ID order and classifies it
// against the selected Manifest's watermark (FlushedThroughSeq):
//
//   - all records at or below the watermark: flushed; the published SSTable
//     built from this segment must cover exactly the same sequence range;
//   - all records above the watermark: unflushed; it becomes one Generation and
//     must continue the previous sequence without a gap;
//   - records on both sides: inconsistent history, fatal;
//   - no records: a valid empty generation.
//
// It never modifies a file.
func mapSegments(fsys filesystem.FS, walDir string, selected manifest.Manifest) (Result, *tailTruncation, error) {
	ids, err := wal.ListSegments(fsys, walDir)
	if err != nil {
		return Result{}, nil, err
	}

	tablesBySegment := make(map[types.SegmentID]sstable.Metadata, len(selected.SSTables))
	for _, table := range selected.SSTables {
		tablesBySegment[table.SourceWALSegmentID] = table
	}

	watermark := selected.FlushedThroughSeq
	nextUnflushed := watermark + 1

	// highestSeen is the last sequence of the previous non-empty segment.
	// Sequences must keep increasing from one segment to the next.
	var highestSeen types.Sequence

	var result Result
	var tail *tailTruncation

	for i, id := range ids {
		name, err := wal.SegmentFileName(id)
		if err != nil {
			return Result{}, nil, err
		}
		path := filepath.Join(walDir, name)

		contents, err := wal.ReadSegment(fsys, path)
		if err != nil {
			return Result{}, nil, err
		}

		if contents.IncompleteTail {
			// A sealed, older segment must be complete. Only the newest segment
			// can end in a record that a crash cut short.
			if i != len(ids)-1 {
				return Result{}, nil, fmt.Errorf("%w: WAL segment %d ends with an incomplete record but is not the newest segment", wal.ErrCorrupt, id)
			}
			tail = &tailTruncation{segmentID: id, path: path, validLength: contents.ValidLength}
		}

		table, hasTable := tablesBySegment[id]

		if len(contents.Records) == 0 {
			if hasTable {
				return Result{}, nil, fmt.Errorf("%w: SSTable %d claims WAL segment %d, which has no records", ErrInconsistent, table.ID, id)
			}
			result.EmptySegments = append(result.EmptySegments, id)
			continue
		}

		first := contents.Records[0].Sequence
		last := contents.Records[len(contents.Records)-1].Sequence
		if first <= highestSeen {
			return Result{}, nil, fmt.Errorf("%w: WAL segment %d starts at sequence %d, overlapping an earlier segment that reached %d", ErrInconsistent, id, first, highestSeen)
		}
		highestSeen = last

		switch {
		case last <= watermark:
			if !hasTable {
				return Result{}, nil, fmt.Errorf("%w: WAL segment %d (sequences %d..%d) is below the watermark %d but no published SSTable was built from it", ErrInconsistent, id, first, last, watermark)
			}
			if table.MinSequence != first || table.MaxSequence != last {
				return Result{}, nil, fmt.Errorf("%w: WAL segment %d has sequences %d..%d but SSTable %d built from it has %d..%d", ErrInconsistent, id, first, last, table.ID, table.MinSequence, table.MaxSequence)
			}
			result.FlushedSegments = append(result.FlushedSegments, id)

		case first > watermark:
			if hasTable {
				return Result{}, nil, fmt.Errorf("%w: SSTable %d claims WAL segment %d, whose sequences %d..%d are above the watermark %d", ErrInconsistent, table.ID, id, first, last, watermark)
			}
			// A gap here means a missing segment or lost records that may have
			// been acknowledged. Recovery cannot prove they were not.
			if first != nextUnflushed {
				return Result{}, nil, fmt.Errorf("%w: WAL segment %d starts at sequence %d, want %d (missing segment or sequence gap)", ErrInconsistent, id, first, nextUnflushed)
			}
			nextUnflushed = last + 1
			result.Generations = append(result.Generations, Generation{SegmentID: id, Records: contents.Records})

		default:
			return Result{}, nil, fmt.Errorf("%w: WAL segment %d (sequences %d..%d) straddles the watermark %d", ErrInconsistent, id, first, last, watermark)
		}
	}

	return result, tail, nil
}

// nextSequence returns one greater than the highest flushed or recovered
// sequence (D-033).
func nextSequence(selected manifest.Manifest, generations []Generation) (types.Sequence, error) {
	highest := selected.FlushedThroughSeq
	if len(generations) > 0 {
		lastGeneration := generations[len(generations)-1]
		highest = lastGeneration.Records[len(lastGeneration.Records)-1].Sequence
	}
	if highest == ^types.Sequence(0) {
		return 0, wal.ErrSequenceExhausted
	}
	return highest + 1, nil
}

// nextSegmentID returns an ID greater than every WAL file in the directory and
// every generation recorded in the Manifest. Flushed segments may already have
// been deleted, so the directory alone could offer a generation ID that a
// published SSTable still uses.
func nextSegmentID(fsys filesystem.FS, walDir string, selected manifest.Manifest) (types.SegmentID, error) {
	next, err := wal.NextSegmentID(fsys, walDir)
	if err != nil {
		return 0, err
	}
	for _, table := range selected.SSTables {
		if table.SourceWALSegmentID >= next {
			if table.SourceWALSegmentID == ^types.SegmentID(0) {
				return 0, wal.ErrSegmentIDExhausted
			}
			next = table.SourceWALSegmentID + 1
		}
	}
	return next, nil
}

// nextSSTableID applies D-076: the Manifest counter or one past the highest ID
// of any SSTable file, final or temporary, whichever is greater.
func nextSSTableID(fsys filesystem.FS, sstDir string, selected manifest.Manifest) (types.SSTableID, error) {
	scan, err := sstable.ScanIDs(fsys, sstDir)
	if err != nil {
		return 0, err
	}
	if len(scan.Malformed) > 0 {
		return 0, fmt.Errorf("%w: unexpected SSTable directory entries %q", ErrInconsistent, scan.Malformed)
	}
	return sstable.NextID(selected.NextSSTableID, scan)
}
