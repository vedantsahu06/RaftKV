package wal

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/vedantsahu06/raftkv/internal/filesystem"
	"github.com/vedantsahu06/raftkv/internal/kverr"
	"github.com/vedantsahu06/raftkv/internal/types"
)

// newSealedSegment creates segment 1, appends count records starting after
// lastSequence and seals the segment by closing its writer.
func newSealedSegment(t *testing.T, lastSequence types.Sequence, count int) (filesystem.FS, string, *Segment) {
	t.Helper()

	fsys, dir := newTestWALDir(t)
	segment, err := CreateSegment(fsys, dir, 1)
	if err != nil {
		t.Fatalf("CreateSegment() = %v", err)
	}
	writer, err := NewWriter(segment, lastSequence, basicWriterConfig())
	if err != nil {
		segment.Seal()
		t.Fatalf("NewWriter() = %v", err)
	}
	for range count {
		if _, err := writer.Append(context.Background(), types.EntryTypePut, []byte("k"), []byte("v")); err != nil {
			t.Fatalf("Append() = %v", err)
		}
	}
	if err := writer.Close(context.Background()); err != nil {
		t.Fatalf("Close() = %v", err)
	}
	return fsys, dir, segment
}

func TestSegmentInfoReportsSyncedRangeAndState(t *testing.T) {
	fsys, dir := newTestWALDir(t)
	segment, err := CreateSegment(fsys, dir, 7)
	if err != nil {
		t.Fatalf("CreateSegment() = %v", err)
	}
	writer, err := NewWriter(segment, 40, basicWriterConfig())
	if err != nil {
		segment.Seal()
		t.Fatalf("NewWriter() = %v", err)
	}

	if got, want := segment.Info(), (SegmentInfo{ID: 7}); got != want {
		t.Fatalf("Info() of a new segment = %+v, want %+v", got, want)
	}
	for range 3 {
		if _, err := writer.Append(context.Background(), types.EntryTypePut, []byte("k"), []byte("v")); err != nil {
			t.Fatalf("Append() = %v", err)
		}
	}
	if got, want := segment.Info(), (SegmentInfo{ID: 7, MinSequence: 41, MaxSequence: 43}); got != want {
		t.Fatalf("Info() of the active segment = %+v, want %+v", got, want)
	}
	if err := writer.Close(context.Background()); err != nil {
		t.Fatalf("Close() = %v", err)
	}
	if got, want := segment.Info(), (SegmentInfo{ID: 7, MinSequence: 41, MaxSequence: 43, Sealed: true}); got != want {
		t.Fatalf("Info() of the sealed segment = %+v, want %+v", got, want)
	}
}

func TestDeleteSegmentDeletesExactSealedSegment(t *testing.T) {
	fsys, dir, segment := newSealedSegment(t, 10, 3)
	faulty := &faultFS{FS: fsys}

	authorization := DeleteAuthorization{SegmentID: 1, MinSequence: 11, MaxSequence: 13}
	if err := DeleteSegment(faulty, dir, segment.Info(), authorization); err != nil {
		t.Fatalf("DeleteSegment() = %v", err)
	}
	requireNotExist(t, fsys, segment.Path())

	// The unlink must be followed by the directory Sync that makes it durable.
	if got, want := faulty.calls, []string{"remove", "syncdir"}; !slices.Equal(got, want) {
		t.Fatalf("calls = %v, want %v", got, want)
	}
}

// TestDeleteSegmentNeedsOnlyMetadata: deletion works from the plain metadata,
// for example metadata rebuilt by recovery, without the Segment object.
func TestDeleteSegmentNeedsOnlyMetadata(t *testing.T) {
	fsys, dir, segment := newSealedSegment(t, 0, 2)
	recovered := SegmentInfo{ID: 1, MinSequence: 1, MaxSequence: 2, Sealed: true}

	authorization := DeleteAuthorization{SegmentID: 1, MinSequence: 1, MaxSequence: 2}
	if err := DeleteSegment(fsys, dir, recovered, authorization); err != nil {
		t.Fatalf("DeleteSegment() = %v", err)
	}
	requireNotExist(t, fsys, segment.Path())
}

func TestDeleteSegmentRejectsWrongAuthorization(t *testing.T) {
	tests := []struct {
		name          string
		authorization DeleteAuthorization
	}{
		{"wrong segment ID", DeleteAuthorization{SegmentID: 2, MinSequence: 11, MaxSequence: 13}},
		{"wrong minimum", DeleteAuthorization{SegmentID: 1, MinSequence: 10, MaxSequence: 13}},
		{"wrong maximum", DeleteAuthorization{SegmentID: 1, MinSequence: 11, MaxSequence: 12}},
		{"range beyond the segment", DeleteAuthorization{SegmentID: 1, MinSequence: 11, MaxSequence: 14}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fsys, dir, segment := newSealedSegment(t, 10, 3)

			err := DeleteSegment(fsys, dir, segment.Info(), test.authorization)
			if !errors.Is(err, ErrDeletionRejected) {
				t.Fatalf("DeleteSegment() = %v, want ErrDeletionRejected", err)
			}
			requireExists(t, fsys, segment.Path())
		})
	}
}

func TestDeleteSegmentRejectsActiveSegment(t *testing.T) {
	fsys, dir := newTestWALDir(t)
	segment, err := CreateSegment(fsys, dir, 1)
	if err != nil {
		t.Fatalf("CreateSegment() = %v", err)
	}
	writer, err := NewWriter(segment, 0, basicWriterConfig())
	if err != nil {
		segment.Seal()
		t.Fatalf("NewWriter() = %v", err)
	}
	t.Cleanup(func() { writer.Close(context.Background()) })
	if _, err := writer.Append(context.Background(), types.EntryTypePut, []byte("k"), []byte("v")); err != nil {
		t.Fatalf("Append() = %v", err)
	}

	err = DeleteSegment(fsys, dir, segment.Info(), DeleteAuthorization{SegmentID: 1, MinSequence: 1, MaxSequence: 1})
	if !errors.Is(err, ErrDeletionRejected) {
		t.Fatalf("DeleteSegment(active) = %v, want ErrDeletionRejected", err)
	}
	requireExists(t, fsys, segment.Path())
}

func TestDeleteSegmentRejectsEmptySegment(t *testing.T) {
	fsys, dir, segment := newSealedSegment(t, 0, 0)

	// An empty generation has no range. No authorization can match it.
	err := DeleteSegment(fsys, dir, segment.Info(), DeleteAuthorization{SegmentID: 1, MinSequence: 0, MaxSequence: 0})
	if !errors.Is(err, ErrDeletionRejected) {
		t.Fatalf("DeleteSegment(empty) = %v, want ErrDeletionRejected", err)
	}
	requireExists(t, fsys, segment.Path())
}

func TestDeleteSegmentRejectsInvalidArguments(t *testing.T) {
	fsys, dir, segment := newSealedSegment(t, 0, 1)
	authorization := DeleteAuthorization{SegmentID: 1, MinSequence: 1, MaxSequence: 1}

	if err := DeleteSegment(nil, dir, segment.Info(), authorization); !errors.Is(err, kverr.ErrInvalidArgument) {
		t.Fatalf("DeleteSegment(nil fs) = %v, want ErrInvalidArgument", err)
	}
	if err := DeleteSegment(fsys, "", segment.Info(), authorization); !errors.Is(err, kverr.ErrInvalidArgument) {
		t.Fatalf("DeleteSegment(no directory) = %v, want ErrInvalidArgument", err)
	}
	requireExists(t, fsys, segment.Path())
}

// TestDeleteSegmentMissingFileDoesNotSkipChecks: a missing file is treated as
// an earlier unlink only after every check passed. A wrong authorization or
// metadata is rejected before the filesystem is touched.
func TestDeleteSegmentMissingFileDoesNotSkipChecks(t *testing.T) {
	tests := []struct {
		name          string
		segment       SegmentInfo
		authorization DeleteAuthorization
	}{
		{"wrong segment ID", SegmentInfo{ID: 1, MinSequence: 1, MaxSequence: 2, Sealed: true}, DeleteAuthorization{SegmentID: 2, MinSequence: 1, MaxSequence: 2}},
		{"wrong range", SegmentInfo{ID: 1, MinSequence: 1, MaxSequence: 2, Sealed: true}, DeleteAuthorization{SegmentID: 1, MinSequence: 1, MaxSequence: 3}},
		{"not sealed", SegmentInfo{ID: 1, MinSequence: 1, MaxSequence: 2}, DeleteAuthorization{SegmentID: 1, MinSequence: 1, MaxSequence: 2}},
		{"empty", SegmentInfo{ID: 1, Sealed: true}, DeleteAuthorization{SegmentID: 1}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fsys, dir := newTestWALDir(t) // segment 1 does not exist
			faulty := &faultFS{FS: fsys}

			err := DeleteSegment(faulty, dir, test.segment, test.authorization)
			if !errors.Is(err, ErrDeletionRejected) {
				t.Fatalf("DeleteSegment() = %v, want ErrDeletionRejected", err)
			}
			if len(faulty.calls) != 0 {
				t.Fatalf("calls = %v, want none", faulty.calls)
			}
		})
	}
}

func TestDeleteSegmentRemoveFailureKeepsSegmentAndCanRetry(t *testing.T) {
	fsys, dir, segment := newSealedSegment(t, 0, 2)
	errRemove := errors.New("injected remove failure")
	faulty := &faultFS{FS: fsys, removeErr: errRemove}
	authorization := DeleteAuthorization{SegmentID: 1, MinSequence: 1, MaxSequence: 2}

	if err := DeleteSegment(faulty, dir, segment.Info(), authorization); !errors.Is(err, errRemove) {
		t.Fatalf("DeleteSegment() = %v, want the remove failure", err)
	}
	requireExists(t, fsys, segment.Path())

	faulty.removeErr = nil
	if err := DeleteSegment(faulty, dir, segment.Info(), authorization); err != nil {
		t.Fatalf("retry DeleteSegment() = %v", err)
	}
	requireNotExist(t, fsys, segment.Path())
}

// TestDeleteSegmentRetriesDirectorySyncAfterFailure: the first attempt
// unlinked the file but could not make that durable. The retry finds the file
// gone and only has to finish the directory Sync.
func TestDeleteSegmentRetriesDirectorySyncAfterFailure(t *testing.T) {
	fsys, dir, segment := newSealedSegment(t, 0, 2)
	errSyncDir := errors.New("injected directory sync failure")
	faulty := &faultFS{FS: fsys, syncDirErr: errSyncDir}
	authorization := DeleteAuthorization{SegmentID: 1, MinSequence: 1, MaxSequence: 2}

	if err := DeleteSegment(faulty, dir, segment.Info(), authorization); !errors.Is(err, errSyncDir) {
		t.Fatalf("DeleteSegment() = %v, want the directory sync failure", err)
	}
	// The file is unlinked, but the deletion is not durable yet.
	requireNotExist(t, fsys, segment.Path())

	faulty.syncDirErr = nil
	faulty.calls = nil
	if err := DeleteSegment(faulty, dir, segment.Info(), authorization); err != nil {
		t.Fatalf("retry DeleteSegment() = %v", err)
	}
	if got, want := faulty.calls, []string{"remove", "syncdir"}; !slices.Equal(got, want) {
		t.Fatalf("retry calls = %v, want %v", got, want)
	}
}

func TestSegmentRangeCoversEverySyncedBatch(t *testing.T) {
	// Many small batches: the range must start at the first batch and end at
	// the last one.
	fsys, dir, segment := newSealedSegment(t, 99, 20)

	err := DeleteSegment(fsys, dir, segment.Info(), DeleteAuthorization{SegmentID: 1, MinSequence: 100, MaxSequence: 119})
	if err != nil {
		t.Fatalf("DeleteSegment() = %v", err)
	}
}
