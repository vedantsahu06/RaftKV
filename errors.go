package raftkv

import "github.com/vedantsahu06/raftkv/internal/kverr"

// ErrNotFound is returned when a key has no visible value.
var ErrNotFound = kverr.ErrNotFound

// ErrInvalidArgument is returned when a caller supplies an invalid value.
var ErrInvalidArgument = kverr.ErrInvalidArgument

// ErrClosed is returned when an operation is attempted on a closing or closed
// Engine.
var ErrClosed = kverr.ErrClosed

// ErrFailed is returned after the Engine has entered fail-stop.
var ErrFailed = kverr.ErrFailed

// ErrNotImplemented is returned by operations that are part of the public API
// but are not implemented in this build.
var ErrNotImplemented = kverr.ErrNotImplemented

// ErrUnsupported is returned when an operation or platform is not supported.
var ErrUnsupported = kverr.ErrUnsupported

// ErrUnsupportedVolume is returned when the database directory is not on a
// fixed local NTFS volume.
var ErrUnsupportedVolume = kverr.ErrUnsupportedVolume

// ErrRecoveryRequired is kept for API compatibility. Open now recovers an
// existing database instead of returning it.
var ErrRecoveryRequired = kverr.ErrRecoveryRequired

// ErrDatabaseLocked is returned by Open when another Engine, in this or another
// process, already owns the database directory.
var ErrDatabaseLocked = kverr.ErrDatabaseLocked

// ErrFlushFailed is returned by Put and Delete after a background flush failed.
// Reads keep working. Close and reopen the database to recover and continue.
var ErrFlushFailed = kverr.ErrFlushFailed
