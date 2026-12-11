package memtable

import "unsafe"

// Memory accounting (MEMTABLE_DESIGN.md §4, AQ-004).
//
// Applying one entry makes exactly three heap allocations:
//
//  1. the node struct;
//  2. its next-pointer slice, one pointer per level;
//  3. one byte slice that holds the key followed by the value.
//
// The Go allocator rounds every allocation up: small objects to a size class,
// large objects to whole 8 KiB pages. allocationBound adds n/4 + 16 bytes to
// cover that rounding. The calibration test in size_test.go measures real
// allocations and checks that accounted usage is never smaller.
//
// A reservation uses the same formula with the maximum node height. A node's
// real height is never above the maximum, so the accounted size of an applied
// entry can never exceed its reservation by construction. Apply still checks
// this and fails stop if it is ever violated.

var (
	nodeSize    = int64(unsafe.Sizeof(node{}))
	pointerSize = int64(unsafe.Sizeof((*node)(nil)))
)

// allocationBound returns an upper bound for the heap memory used by one
// allocation of n bytes.
func allocationBound(n int64) int64 {
	if n == 0 {
		return 0
	}
	return n + n/4 + 16
}

// accountedSize is the memory charged for one applied entry whose key and
// value together hold dataLength bytes and whose node has the given height.
func accountedSize(dataLength int, height int) int64 {
	return allocationBound(nodeSize) +
		allocationBound(pointerSize*int64(height)) +
		allocationBound(int64(dataLength))
}

// reservationSize is the conservative estimate reserved before a write is
// admitted. It assumes the tallest possible node.
func reservationSize(keyLength, valueLength int) int64 {
	return accountedSize(keyLength+valueLength, maxHeight)
}
