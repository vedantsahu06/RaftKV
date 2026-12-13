package wal

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"

	"github.com/vedantsahu06/raftkv/internal/filesystem"
	"github.com/vedantsahu06/raftkv/internal/kverr"
	"github.com/vedantsahu06/raftkv/internal/types"
)

// ErrDeletionRejected reports a deletion authorization that does not match the
// segment. Nothing is deleted.
var ErrDeletionRejected = errors.New("raftkv: WAL segment deletion rejected")

// DeleteAuthorization is the Engine's explicit permission to delete one WAL
// segment (WAL_DESIGN.md §8.2). It names the exact segment and the exact
// sequence range that the Engine knows is durably published in an SSTable.
type DeleteAuthorization struct {
	SegmentID   types.SegmentID
	MinSequence types.Sequence
	MaxSequence types.Sequence
}

// DeleteSegment deletes a sealed segment in dir and makes the deletion
// durable.
//
// The Engine decides that deletion is safe (the five conditions of
// WAL_DESIGN.md §8.1). This function only performs the inexpensive checks the
// WAL itself can make, against the segment's metadata:
//
//   - the authorization names this segment;
//   - the segment is sealed, so it is never the active segment;
//   - the segment holds records and their range equals the authorized range.
//
// An empty segment has no range, so it is always rejected: there is no special
// deletion rule for empty generations.
//
// The file is unlinked first, then the WAL directory is synced. If the
// directory Sync fails, the deletion may not survive a crash, and the caller
// keeps the segment's metadata and calls DeleteSegment again. On that retry
// the file is usually gone already, so a missing file is not an error: the
// metadata was taken from the segment while it existed, and only the
// directory Sync remains to be done. A failure here is a cleanup failure,
// never a WAL writer failure.
func DeleteSegment(fsys filesystem.FS, dir string, segment SegmentInfo, authorization DeleteAuthorization) error {
	if fsys == nil {
		return fmt.Errorf("%w: filesystem must not be nil", kverr.ErrInvalidArgument)
	}
	if dir == "" {
		return fmt.Errorf("%w: WAL directory must not be empty", kverr.ErrInvalidArgument)
	}

	if authorization.SegmentID != segment.ID {
		return fmt.Errorf("%w: authorization is for segment %d, not segment %d", ErrDeletionRejected, authorization.SegmentID, segment.ID)
	}
	if !segment.Sealed {
		return fmt.Errorf("%w: segment %d is not sealed", ErrDeletionRejected, segment.ID)
	}
	if segment.MinSequence == 0 {
		return fmt.Errorf("%w: segment %d holds no records", ErrDeletionRejected, segment.ID)
	}
	if authorization.MinSequence != segment.MinSequence || authorization.MaxSequence != segment.MaxSequence {
		return fmt.Errorf(
			"%w: authorization covers sequences %d..%d, but segment %d holds %d..%d",
			ErrDeletionRejected,
			authorization.MinSequence,
			authorization.MaxSequence,
			segment.ID,
			segment.MinSequence,
			segment.MaxSequence,
		)
	}

	name, err := SegmentFileName(segment.ID)
	if err != nil {
		return err
	}
	dir = filepath.Clean(dir)
	path := filepath.Join(dir, name)

	if err := fsys.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("delete WAL segment %q: %w", path, err)
	}

	// The unlink is not durable until the directory entry change is synced.
	// Until then the segment may reappear after a crash, which is safe.
	if err := fsys.SyncDir(dir); err != nil {
		return fmt.Errorf("make deletion of WAL segment %q durable: %w", path, err)
	}
	return nil
}
