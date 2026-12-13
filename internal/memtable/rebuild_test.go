package memtable

import (
	"errors"
	"testing"

	"github.com/vedantsahu06/raftkv/internal/kverr"
	"github.com/vedantsahu06/raftkv/internal/types"
)

func TestRebuildCreatesSealedMemtable(t *testing.T) {
	entries := []Entry{
		{Type: types.EntryTypePut, Sequence: 11, Key: []byte("b"), Value: []byte("1")},
		{Type: types.EntryTypePut, Sequence: 12, Key: []byte("a"), Value: []byte("2")},
		{Type: types.EntryTypeDelete, Sequence: 13, Key: []byte("b")},
	}
	m, err := Rebuild(4, entries, largeConfig)
	if err != nil {
		t.Fatalf("Rebuild: %v", err)
	}

	if m.Generation() != 4 || m.LastApplied() != 13 || m.Len() != 3 {
		t.Fatalf("generation %d, last applied %d, len %d; want 4, 13, 3", m.Generation(), m.LastApplied(), m.Len())
	}
	if actual, reserved := m.Usage(); actual == 0 || reserved != 0 {
		t.Fatalf("usage = %d actual, %d reserved; want accounted usage and no reservations", actual, reserved)
	}
	if entry, found := m.Get([]byte("b"), 13); !found || entry.Type != types.EntryTypeDelete {
		t.Fatalf("Get(b) = %+v, %v; want the tombstone", entry, found)
	}
	if entry, found := m.Get([]byte("b"), 12); !found || string(entry.Value) != "1" {
		t.Fatalf("Get(b) at 12 = %+v, %v; want value 1", entry, found)
	}
	// It is sealed: read-only and ready to flush.
	if _, err := m.Reserve(1, 1); !errors.Is(err, ErrSealed) {
		t.Fatalf("Reserve = %v, want ErrSealed", err)
	}
	if _, err := m.NewIterator(); err != nil {
		t.Fatalf("NewIterator: %v", err)
	}
}

// TestRebuildIgnoresMemoryLimits: recovered data is already durable, so it is
// rebuilt even when it is larger than the configured limits.
func TestRebuildIgnoresMemoryLimits(t *testing.T) {
	tiny := Config{SwitchThreshold: 1, HardLimit: 2}
	var entries []Entry
	for sequence := types.Sequence(1); sequence <= 50; sequence++ {
		entries = append(entries, Entry{Type: types.EntryTypePut, Sequence: sequence, Key: []byte{byte(sequence)}, Value: make([]byte, 100)})
	}

	m, err := Rebuild(1, entries, tiny)
	if err != nil {
		t.Fatalf("Rebuild: %v", err)
	}
	if actual, _ := m.Usage(); actual <= tiny.HardLimit || m.Len() != 50 {
		t.Fatalf("usage %d, len %d; want every record, above the hard limit", actual, m.Len())
	}
}

func TestRebuildRejectsInvalidInput(t *testing.T) {
	put := func(sequence types.Sequence) Entry {
		return Entry{Type: types.EntryTypePut, Sequence: sequence, Key: []byte("k")}
	}
	tests := []struct {
		name    string
		entries []Entry
	}{
		{"no records", nil},
		{"sequence zero", []Entry{put(0)}},
		{"gap", []Entry{put(1), put(3)}},
		{"repeated sequence", []Entry{put(1), put(1)}},
		{"invalid entry", []Entry{{Type: types.EntryTypeDelete, Sequence: 1, Key: []byte("k"), Value: []byte("v")}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := Rebuild(1, test.entries, largeConfig); !errors.Is(err, kverr.ErrInvalidArgument) {
				t.Fatalf("Rebuild = %v, want ErrInvalidArgument", err)
			}
		})
	}
}
