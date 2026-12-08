// Package wal implements WAL v1 framing, durable segment creation, group commit
// and the segment reading used by recovery.
//
// The on-disk format, segment creation protocol, sequence assignment, batching,
// one-write/one-Sync group commit, fail-stop behavior, segment validation and
// incomplete-tail truncation follow docs/architecture/phase-1/WAL_DESIGN.md.
// Deciding which segment is newest and mapping segments to generations belong to
// recovery, not this package. Rotation and physical deletion are not
// implemented yet.
//
// Only the dedicated WAL writer goroutine may own a Segment. The Segment
// returned by CreateSegment is active only after the complete creation protocol
// has finished, including the platform directory-entry durability step.
//
// Segment creation calls the platform directory-entry durability operation. The
// Windows mechanism and power-loss behavior remain AQ-003/AQ-006 validation
// requirements; this package does not claim that crash durability has been
// proven.
package wal
