package memtable

import (
	"bytes"
	"cmp"
	"math/rand/v2"

	"github.com/vedantsahu06/raftkv/internal/types"
)

const (
	// maxHeight is the number of levels in the skip list. With a branching
	// factor of 4, twelve levels index about 4^12 (16 million) entries
	// efficiently, far more than one Memtable holds.
	maxHeight = 12

	// branchingFactor makes each level hold roughly a quarter of the nodes of
	// the level below it.
	branchingFactor = 4
)

// node is one entry in the skip list. A node never changes after it has been
// inserted, except for its next pointers, which are only changed by inserts
// while the Memtable write lock is held.
type node struct {
	key       []byte
	value     []byte
	sequence  types.Sequence
	entryType types.EntryType

	// next[i] is the following node on level i. len(next) is the node height.
	next []*node
}

// skipList is a sorted linked list with extra "express" levels that let a
// search skip over many nodes. It has no locking of its own: the Memtable
// protects every call with its RWMutex.
//
// The order is the internal key order of MEMTABLE_DESIGN.md §2: user key
// ascending by raw bytes, then sequence descending, so the newest version of a
// key comes first.
type skipList struct {
	// head is a sentinel with no entry. head.next[i] is the first node on level
	// i.
	head *node

	// height is the number of levels currently in use, 1..maxHeight.
	height int

	// length is the number of entries.
	length int
}

func newSkipList() skipList {
	return skipList{
		head:   &node{next: make([]*node, maxHeight)},
		height: 1,
	}
}

// compareInternal orders (key, sequence) pairs: key ascending, then sequence
// descending.
func compareInternal(aKey []byte, aSequence types.Sequence, bKey []byte, bSequence types.Sequence) int {
	if result := bytes.Compare(aKey, bKey); result != 0 {
		return result
	}
	// Reversed arguments: a higher sequence sorts first.
	return cmp.Compare(bSequence, aSequence)
}

// seek returns the first node whose internal key is greater than or equal to
// (key, sequence), or nil if there is none.
//
// Because versions of one key are stored newest first, the returned node for
// an existing key is its newest version with a sequence at or below sequence.
//
// When prev is not nil, prev[level] is set to the last node before that
// position on every level in use. insert needs these to link a new node.
func (s *skipList) seek(key []byte, sequence types.Sequence, prev *[maxHeight]*node) *node {
	current := s.head
	for level := s.height - 1; level >= 0; level-- {
		// Move right on this level while the next node is still smaller.
		for {
			next := current.next[level]
			if next == nil || compareInternal(next.key, next.sequence, key, sequence) >= 0 {
				break
			}
			current = next
		}
		if prev != nil {
			prev[level] = current
		}
	}
	return current.next[0]
}

// insert links n into the list. len(n.next) must be the node's height. The
// caller guarantees that no node with the same (key, sequence) exists; the
// Memtable ensures this because every sequence is applied exactly once.
func (s *skipList) insert(n *node) {
	var prev [maxHeight]*node
	s.seek(n.key, n.sequence, &prev)

	height := len(n.next)
	if height > s.height {
		// The new levels are empty, so the head comes before the new node.
		for level := s.height; level < height; level++ {
			prev[level] = s.head
		}
		s.height = height
	}

	for level := 0; level < height; level++ {
		n.next[level] = prev[level].next[level]
		prev[level].next[level] = n
	}
	s.length++
}

// randomHeight returns a node height between 1 and maxHeight. Each extra level
// is added with probability 1/branchingFactor.
func randomHeight() int {
	height := 1
	for height < maxHeight && rand.Uint32()%branchingFactor == 0 {
		height++
	}
	return height
}
