// Package recovery opens the durable state of an existing database directory.
//
// Recover selects the authoritative Manifest, checks every WAL segment against
// it and returns the WAL records that are not yet represented in a published
// SSTable, grouped by generation (one group per WAL segment).
//
// Recovery is independent of the Memtable. The Engine is responsible for
// rebuilding one sealed Memtable per returned generation, creating a fresh WAL
// segment with NextSegmentID and continuing writes at NextSequence.
//
// When no existing Manifest is usable, recovery reconstructs the state from
// SSTables and WAL, but only when the files prove it complete.
//
// Every check runs before any file is modified. Recovery writes at most two
// things, both only after the whole state has been proven consistent: a fresh
// Manifest after reconstruction, then the truncation of an incomplete final
// record in the newest WAL segment. A failed recovery leaves every file
// unchanged.
//
// Recovery does not acquire exclusive database ownership. The caller must hold
// ownership before calling Recover; that requirement belongs to Engine.Open.
package recovery
