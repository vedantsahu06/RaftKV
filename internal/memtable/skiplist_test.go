package memtable

import (
	"bytes"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/vedantsahu06/raftkv/internal/types"
)

// TestSkipListOrderAndSeek inserts many versions in a shuffled order and
// compares the list with a plainly sorted reference slice.
func TestSkipListOrderAndSeek(t *testing.T) {
	keys := []string{"a", "ab", "b", "ba", "c", "\x00", "\xff"}
	var reference []*node
	sequence := types.Sequence(0)
	for _, key := range keys {
		for version := 0; version < 6; version++ {
			sequence++
			reference = append(reference, &node{key: []byte(key), sequence: sequence})
		}
	}

	shuffled := slices.Clone(reference)
	random := rand.New(rand.NewPCG(1, 2))
	random.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })

	list := newSkipList()
	for _, n := range shuffled {
		n.next = make([]*node, randomHeight())
		list.insert(n)
	}

	slices.SortFunc(reference, func(a, b *node) int {
		return compareInternal(a.key, a.sequence, b.key, b.sequence)
	})

	if list.length != len(reference) {
		t.Fatalf("length = %d, want %d", list.length, len(reference))
	}

	// Level 0 must contain every node in exact internal key order.
	i := 0
	for n := list.head.next[0]; n != nil; n = n.next[0] {
		if n != reference[i] {
			t.Fatalf("level 0 position %d holds (%q, %d), want (%q, %d)", i, n.key, n.sequence, reference[i].key, reference[i].sequence)
		}
		i++
	}
	if i != len(reference) {
		t.Fatalf("level 0 has %d nodes, want %d", i, len(reference))
	}

	// Every higher level must be sorted too.
	for level := 1; level < list.height; level++ {
		for n := list.head.next[level]; n != nil && n.next[level] != nil; n = n.next[level] {
			next := n.next[level]
			if compareInternal(n.key, n.sequence, next.key, next.sequence) >= 0 {
				t.Fatalf("level %d is out of order at (%q, %d)", level, n.key, n.sequence)
			}
		}
	}

	// seek must return the first reference node at or after the target.
	for _, key := range append(keys, "aa", "bb", "zz") {
		for target := types.Sequence(0); target <= sequence+1; target++ {
			var want *node
			for _, n := range reference {
				if compareInternal(n.key, n.sequence, []byte(key), target) >= 0 {
					want = n
					break
				}
			}
			if got := list.seek([]byte(key), target, nil); got != want {
				t.Fatalf("seek(%q, %d) returned the wrong node", key, target)
			}
		}
	}
}

func TestCompareInternalOrdersNewestVersionFirst(t *testing.T) {
	tests := []struct {
		aKey string
		aSeq types.Sequence
		bKey string
		bSeq types.Sequence
		want int
	}{
		{"a", 1, "b", 1, -1},
		{"b", 1, "a", 9, 1},
		{"a", 9, "a", 1, -1}, // same key: higher sequence first
		{"a", 1, "a", 9, 1},
		{"a", 5, "a", 5, 0},
		{"a", 1, "ab", 1, -1}, // a prefix sorts first
	}
	for _, tt := range tests {
		got := compareInternal([]byte(tt.aKey), tt.aSeq, []byte(tt.bKey), tt.bSeq)
		if got != tt.want {
			t.Errorf("compareInternal(%q/%d, %q/%d) = %d, want %d", tt.aKey, tt.aSeq, tt.bKey, tt.bSeq, got, tt.want)
		}
	}
}

func TestRandomHeightStaysInRange(t *testing.T) {
	sawTaller := false
	for i := 0; i < 10_000; i++ {
		height := randomHeight()
		if height < 1 || height > maxHeight {
			t.Fatalf("randomHeight() = %d, want 1..%d", height, maxHeight)
		}
		if height > 1 {
			sawTaller = true
		}
	}
	// The chance of 10,000 single-level nodes is (3/4)^10000: effectively zero.
	if !sawTaller {
		t.Fatal("randomHeight never produced a node taller than 1")
	}
}

func TestNewNodeCopiesAndCapsKey(t *testing.T) {
	key := []byte("key")
	value := []byte("value")
	n := newNode(Entry{Type: types.EntryTypePut, Sequence: 1, Key: key, Value: value}, 1)

	key[0] = 'X'
	value[0] = 'X'
	if !bytes.Equal(n.key, []byte("key")) || !bytes.Equal(n.value, []byte("value")) {
		t.Fatal("node shares memory with the caller's key or value")
	}
	if cap(n.key) != len(n.key) {
		t.Fatalf("key capacity %d, want %d so appends cannot overwrite the value", cap(n.key), len(n.key))
	}
}
