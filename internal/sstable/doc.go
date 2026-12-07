// Package sstable defines the Phase 1 SSTable metadata shared with the Manifest,
// the SSTable filename rules, the observed-ID scan used for allocation, the
// immutable v1 file builder and full-file validation.
//
// Create builds one SSTable from an ordered iterator, syncs and fully validates
// the temporary file, renames it without replacing an existing final name, and
// makes the directory entry durable. It does not publish the table; only a
// later Manifest publication makes an SSTable part of the database.
//
// ValidateFile re-reads an existing final-named SSTable and checks the complete
// v1 layout, every block and frame checksum, the whole-file CRC32C and, when
// supplied, the caller's expected Manifest metadata.
package sstable
