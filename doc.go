// Package raftkv implements the Phase 1 single-node RaftKV storage engine.
//
// Open takes exclusive ownership of a database directory, recovers it, and
// returns an Engine. Put and Delete return only after the write is durable in
// the write-ahead log and visible to reads. Get reads one consistent snapshot
// from the Memtables and the published SSTables. Close shuts down gracefully
// and releases ownership.
//
// Phase 1 supports Windows with fixed local NTFS only. Power-loss durability of
// directory entries on that platform is not yet validated (AQ-003).
package raftkv
