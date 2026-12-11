package memtable

import (
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/vedantsahu06/raftkv/internal/kverr"
	"github.com/vedantsahu06/raftkv/internal/types"
)

// largeConfig is big enough that no test write reaches the threshold.
var largeConfig = Config{SwitchThreshold: 1 << 30, HardLimit: 1 << 31}

func newTestMemtable(t *testing.T) *Memtable {
	t.Helper()

	m, err := New(1, 0, largeConfig)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return m
}

func apply(t *testing.T, m *Memtable, entryType types.EntryType, sequence types.Sequence, key, value string) {
	t.Helper()

	reservation, err := m.Reserve(len(key), len(value))
	if err != nil {
		t.Fatalf("Reserve(seq %d): %v", sequence, err)
	}
	if err := m.Apply(reservation, Entry{Type: entryType, Sequence: sequence, Key: []byte(key), Value: []byte(value)}); err != nil {
		t.Fatalf("Apply(seq %d): %v", sequence, err)
	}
}

func requireFound(t *testing.T, m *Memtable, key string, readSequence types.Sequence, entryType types.EntryType, sequence types.Sequence, value string) {
	t.Helper()

	entry, found := m.Get([]byte(key), readSequence)
	if !found {
		t.Fatalf("Get(%q, %d) found nothing, want seq %d", key, readSequence, sequence)
	}
	if entry.Type != entryType || entry.Sequence != sequence || string(entry.Key) != key || string(entry.Value) != value {
		t.Fatalf("Get(%q, %d) = {%s seq %d key %q value %q}, want {%s seq %d value %q}",
			key, readSequence, entry.Type, entry.Sequence, entry.Key, entry.Value, entryType, sequence, value)
	}
}

func requireNotFound(t *testing.T, m *Memtable, key string, readSequence types.Sequence) {
	t.Helper()

	if entry, found := m.Get([]byte(key), readSequence); found {
		t.Fatalf("Get(%q, %d) found seq %d, want nothing", key, readSequence, entry.Sequence)
	}
}

func TestNewValidatesArguments(t *testing.T) {
	tests := []struct {
		name       string
		generation types.GenerationID
		config     Config
	}{
		{"zero generation", 0, largeConfig},
		{"zero threshold", 1, Config{SwitchThreshold: 0, HardLimit: 10}},
		{"threshold equals hard limit", 1, Config{SwitchThreshold: 10, HardLimit: 10}},
		{"threshold above hard limit", 1, Config{SwitchThreshold: 11, HardLimit: 10}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := New(tt.generation, 0, tt.config); !errors.Is(err, kverr.ErrInvalidArgument) {
				t.Fatalf("New error = %v, want ErrInvalidArgument", err)
			}
		})
	}
}

// TestGetReturnsVersionVisibleAtReadSequence checks point-in-time reads,
// tombstones and that an older value never reappears behind a tombstone.
func TestGetReturnsVersionVisibleAtReadSequence(t *testing.T) {
	m := newTestMemtable(t)
	apply(t, m, types.EntryTypePut, 1, "k", "v1")
	apply(t, m, types.EntryTypePut, 2, "a", "other")
	apply(t, m, types.EntryTypePut, 3, "k", "v3")
	apply(t, m, types.EntryTypeDelete, 4, "k", "")
	apply(t, m, types.EntryTypePut, 5, "kk", "longer key")
	apply(t, m, types.EntryTypePut, 6, "k", "v6")

	requireNotFound(t, m, "k", 0)
	requireFound(t, m, "k", 1, types.EntryTypePut, 1, "v1")
	requireFound(t, m, "k", 2, types.EntryTypePut, 1, "v1")
	requireFound(t, m, "k", 3, types.EntryTypePut, 3, "v3")
	// The tombstone is the visible version: v3 must not reappear.
	requireFound(t, m, "k", 4, types.EntryTypeDelete, 4, "")
	requireFound(t, m, "k", 5, types.EntryTypeDelete, 4, "")
	requireFound(t, m, "k", 6, types.EntryTypePut, 6, "v6")
	requireFound(t, m, "k", 1000, types.EntryTypePut, 6, "v6")

	// A key that is a prefix of another key, and missing keys.
	requireFound(t, m, "kk", 6, types.EntryTypePut, 5, "longer key")
	requireNotFound(t, m, "kk", 4)
	requireNotFound(t, m, "missing", 6)
	requireNotFound(t, m, "", 6)

	if m.LastApplied() != 6 || m.Len() != 6 {
		t.Fatalf("LastApplied = %d, Len = %d; want 6, 6", m.LastApplied(), m.Len())
	}
}

func TestIteratorReturnsInternalKeyOrder(t *testing.T) {
	m := newTestMemtable(t)
	apply(t, m, types.EntryTypePut, 1, "b", "b1")
	apply(t, m, types.EntryTypePut, 2, "a", "a2")
	apply(t, m, types.EntryTypeDelete, 3, "b", "")
	apply(t, m, types.EntryTypePut, 4, "a", "a4")
	apply(t, m, types.EntryTypePut, 5, "c", "c5")

	if _, err := m.NewIterator(); !errors.Is(err, ErrNotSealed) {
		t.Fatalf("NewIterator before Seal error = %v, want ErrNotSealed", err)
	}
	if err := m.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	iterator, err := m.NewIterator()
	if err != nil {
		t.Fatalf("NewIterator: %v", err)
	}

	want := []struct {
		key      string
		sequence types.Sequence
	}{{"a", 4}, {"a", 2}, {"b", 3}, {"b", 1}, {"c", 5}}
	for i, w := range want {
		entry, ok := iterator.Next()
		if !ok {
			t.Fatalf("iterator ended after %d entries, want %d", i, len(want))
		}
		if string(entry.Key) != w.key || entry.Sequence != w.sequence {
			t.Fatalf("entry %d = (%q, %d), want (%q, %d)", i, entry.Key, entry.Sequence, w.key, w.sequence)
		}
	}
	if _, ok := iterator.Next(); ok {
		t.Fatal("iterator returned more entries than were applied")
	}
}

func TestEmptySealedMemtable(t *testing.T) {
	m := newTestMemtable(t)
	if err := m.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	iterator, err := m.NewIterator()
	if err != nil {
		t.Fatalf("NewIterator: %v", err)
	}
	if _, ok := iterator.Next(); ok {
		t.Fatal("empty Memtable iterator returned an entry")
	}
	if m.Len() != 0 {
		t.Fatalf("Len = %d, want 0", m.Len())
	}
}

// TestApplyWaitsForLowerSequence: sequence 2 finishes its WAL write first but
// must not become visible before sequence 1.
func TestApplyWaitsForLowerSequence(t *testing.T) {
	m := newTestMemtable(t)
	first, err := m.Reserve(1, 1)
	if err != nil {
		t.Fatal(err)
	}
	second, err := m.Reserve(1, 1)
	if err != nil {
		t.Fatal(err)
	}

	secondDone := make(chan error, 1)
	go func() {
		secondDone <- m.Apply(second, Entry{Type: types.EntryTypePut, Sequence: 2, Key: []byte("b"), Value: []byte("2")})
	}()

	// Whatever the scheduling, sequence 2 cannot be applied yet.
	select {
	case err := <-secondDone:
		t.Fatalf("Apply(2) returned %v before sequence 1 was applied", err)
	default:
	}
	if m.LastApplied() != 0 {
		t.Fatalf("LastApplied = %d before sequence 1 was applied, want 0", m.LastApplied())
	}

	if err := m.Apply(first, Entry{Type: types.EntryTypePut, Sequence: 1, Key: []byte("a"), Value: []byte("1")}); err != nil {
		t.Fatalf("Apply(1): %v", err)
	}
	if err := <-secondDone; err != nil {
		t.Fatalf("Apply(2): %v", err)
	}
	if m.LastApplied() != 2 {
		t.Fatalf("LastApplied = %d, want 2", m.LastApplied())
	}
}

// TestConcurrentApplyAndReadsArePrefixConsistent applies many writes from
// goroutines started in reverse sequence order while readers run. Every
// reader observation must see every entry at or below LastApplied.
func TestConcurrentApplyAndReadsArePrefixConsistent(t *testing.T) {
	const writes = 300
	m := newTestMemtable(t)
	key := func(sequence types.Sequence) []byte { return []byte(fmt.Sprintf("key-%04d", sequence)) }

	reservations := make([]Reservation, writes+1)
	for sequence := 1; sequence <= writes; sequence++ {
		reservation, err := m.Reserve(len(key(1)), 1)
		if err != nil {
			t.Fatal(err)
		}
		reservations[sequence] = reservation
	}

	writersDone := make(chan struct{})
	var readers sync.WaitGroup
	for range 4 {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-writersDone:
					return
				default:
				}
				visible := m.LastApplied()
				for sequence := types.Sequence(1); sequence <= visible; sequence++ {
					entry, found := m.Get(key(sequence), visible)
					if !found || entry.Sequence != sequence {
						t.Errorf("sequence %d is not visible although LastApplied was %d", sequence, visible)
						return
					}
				}
			}
		}()
	}

	var writers sync.WaitGroup
	for sequence := types.Sequence(writes); sequence >= 1; sequence-- {
		writers.Add(1)
		go func() {
			defer writers.Done()
			err := m.Apply(reservations[sequence], Entry{Type: types.EntryTypePut, Sequence: sequence, Key: key(sequence), Value: []byte("v")})
			if err != nil {
				t.Errorf("Apply(%d): %v", sequence, err)
			}
		}()
	}
	writers.Wait()
	close(writersDone)
	readers.Wait()

	if m.LastApplied() != writes || m.Len() != writes {
		t.Fatalf("LastApplied = %d, Len = %d; want %d, %d", m.LastApplied(), m.Len(), writes, writes)
	}
	if _, reserved := m.Usage(); reserved != 0 {
		t.Fatalf("reserved = %d after every write was applied, want 0", reserved)
	}
}

func TestReserveApplyAndReleaseAccounting(t *testing.T) {
	m := newTestMemtable(t)

	reservation, err := m.Reserve(3, 5)
	if err != nil {
		t.Fatal(err)
	}
	if actual, reserved := m.Usage(); actual != 0 || reserved != reservation.Size() {
		t.Fatalf("after Reserve: actual %d, reserved %d; want 0, %d", actual, reserved, reservation.Size())
	}

	if err := m.Apply(reservation, Entry{Type: types.EntryTypePut, Sequence: 1, Key: []byte("key"), Value: []byte("value")}); err != nil {
		t.Fatal(err)
	}
	actual, reserved := m.Usage()
	if reserved != 0 || actual <= 0 || actual > reservation.Size() {
		t.Fatalf("after Apply: actual %d, reserved %d; want 0 < actual <= %d and reserved 0", actual, reserved, reservation.Size())
	}

	released, err := m.Reserve(3, 5)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Release(released); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if afterActual, afterReserved := m.Usage(); afterActual != actual || afterReserved != 0 {
		t.Fatalf("after Release: actual %d, reserved %d; want %d, 0", afterActual, afterReserved, actual)
	}

	// Releasing the same reservation again would corrupt the accounting.
	if err := m.Release(released); !errors.Is(err, kverr.ErrFailed) {
		t.Fatalf("second Release error = %v, want ErrFailed", err)
	}
}

func TestReserveSwitchThreshold(t *testing.T) {
	size := reservationSize(4, 4)

	tests := []struct {
		name          string
		threshold     int64
		admittedFirst int // reservations admitted before the switch is required
	}{
		// Two reservations total 2*size, which stays below the threshold.
		{"below threshold", 2*size + 1, 2},
		// The second reservation would reach the threshold exactly.
		{"reaching threshold", 2 * size, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m, err := New(1, 0, Config{SwitchThreshold: tt.threshold, HardLimit: 100 * size})
			if err != nil {
				t.Fatal(err)
			}
			for i := 0; i < tt.admittedFirst; i++ {
				if _, err := m.Reserve(4, 4); err != nil {
					t.Fatalf("Reserve %d: %v", i+1, err)
				}
			}
			_, reservedBefore := m.Usage()
			if _, err := m.Reserve(4, 4); !errors.Is(err, ErrSwitchRequired) {
				t.Fatalf("Reserve %d error = %v, want ErrSwitchRequired", tt.admittedFirst+1, err)
			}
			if _, reservedAfter := m.Usage(); reservedAfter != reservedBefore {
				t.Fatalf("a refused reservation changed reserved bytes from %d to %d", reservedBefore, reservedAfter)
			}
		})
	}
}

// TestLargeWriteIntoEmptyMemtable: a single write at or above the threshold
// is admitted into an empty Memtable instead of asking for a switch, which
// would only produce another empty Memtable.
func TestLargeWriteIntoEmptyMemtable(t *testing.T) {
	size := reservationSize(8, 1000)
	m, err := New(1, 0, Config{SwitchThreshold: size - 1, HardLimit: size})
	if err != nil {
		t.Fatal(err)
	}

	reservation, err := m.Reserve(8, 1000)
	if err != nil {
		t.Fatalf("Reserve into empty Memtable: %v", err)
	}
	// The Memtable is no longer empty, so the next write must switch.
	if _, err := m.Reserve(1, 0); !errors.Is(err, ErrSwitchRequired) {
		t.Fatalf("second Reserve error = %v, want ErrSwitchRequired", err)
	}

	if err := m.Apply(reservation, Entry{Type: types.EntryTypePut, Sequence: 1, Key: make([]byte, 8), Value: make([]byte, 1000)}); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if actual, _ := m.Usage(); actual > size {
		t.Fatalf("actual usage %d exceeds the hard limit %d", actual, size)
	}
}

func TestReserveRejectsWriteLargerThanHardLimit(t *testing.T) {
	size := reservationSize(8, 1000)
	m, err := New(1, 0, Config{SwitchThreshold: size - 2, HardLimit: size - 1})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := m.Reserve(8, 1000); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("Reserve error = %v, want ErrTooLarge", err)
	}
	if actual, reserved := m.Usage(); actual != 0 || reserved != 0 {
		t.Fatalf("rejected write changed usage to actual %d, reserved %d", actual, reserved)
	}
}

func TestReserveRejectsInvalidLengths(t *testing.T) {
	m := newTestMemtable(t)
	maxValue, _ := types.MaxValueSizeForKey(1)

	tests := []struct {
		name              string
		keyLength, valLen int
	}{
		{"empty key", 0, 1},
		{"key too long", types.MaxKeySize + 1, 0},
		{"negative value", 1, -1},
		{"value too long", 1, maxValue + 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := m.Reserve(tt.keyLength, tt.valLen); !errors.Is(err, kverr.ErrInvalidArgument) {
				t.Fatalf("Reserve error = %v, want ErrInvalidArgument", err)
			}
		})
	}
}

// TestHardLimitNeverExceeded runs a mixed workload of reservations, applies
// and releases. Usage plus reservations must never pass the hard limit.
func TestHardLimitNeverExceeded(t *testing.T) {
	config := Config{SwitchThreshold: 50_000, HardLimit: 60_000}
	m, err := New(1, 0, config)
	if err != nil {
		t.Fatal(err)
	}

	sequence := types.Sequence(0)
	for i := 0; i < 2_000; i++ {
		valueLength := (i * 37) % 3_000
		reservation, err := m.Reserve(8, valueLength)
		if errors.Is(err, ErrSwitchRequired) {
			break
		}
		if err != nil {
			t.Fatalf("Reserve: %v", err)
		}

		if i%5 == 4 {
			if err := m.Release(reservation); err != nil {
				t.Fatalf("Release: %v", err)
			}
		} else {
			sequence++
			entry := Entry{Type: types.EntryTypePut, Sequence: sequence, Key: []byte(fmt.Sprintf("key-%04d", i)), Value: make([]byte, valueLength)}
			if err := m.Apply(reservation, entry); err != nil {
				t.Fatalf("Apply: %v", err)
			}
		}

		if actual, reserved := m.Usage(); actual+reserved > config.HardLimit {
			t.Fatalf("usage %d + reserved %d exceeds hard limit %d", actual, reserved, config.HardLimit)
		}
	}
	if sequence == 0 {
		t.Fatal("workload applied nothing")
	}
}

func TestSeal(t *testing.T) {
	m := newTestMemtable(t)
	reservation, err := m.Reserve(1, 1)
	if err != nil {
		t.Fatal(err)
	}

	// An admitted write is still outstanding.
	if err := m.Seal(); !errors.Is(err, kverr.ErrInvalidArgument) {
		t.Fatalf("Seal with an outstanding write error = %v, want ErrInvalidArgument", err)
	}

	if err := m.Apply(reservation, Entry{Type: types.EntryTypePut, Sequence: 1, Key: []byte("k"), Value: []byte("v")}); err != nil {
		t.Fatal(err)
	}
	if err := m.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if err := m.Seal(); err != nil {
		t.Fatalf("second Seal: %v", err)
	}
	if _, err := m.Reserve(1, 1); !errors.Is(err, ErrSealed) {
		t.Fatalf("Reserve after Seal error = %v, want ErrSealed", err)
	}
	// Reads still work after sealing.
	requireFound(t, m, "k", 1, types.EntryTypePut, 1, "v")
}

// TestApplyFailuresAreFailStop: each invalid Apply fails the Memtable, the
// entry is not inserted and no later write succeeds.
func TestApplyFailuresAreFailStop(t *testing.T) {
	otherMemtable := newTestMemtable(t)
	foreign, err := otherMemtable.Reserve(1, 1)
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name  string
		apply func(m *Memtable, reservation Reservation) error
	}{
		{"reservation from another Memtable", func(m *Memtable, _ Reservation) error {
			return m.Apply(foreign, Entry{Type: types.EntryTypePut, Sequence: 1, Key: []byte("k")})
		}},
		{"zero reservation", func(m *Memtable, _ Reservation) error {
			return m.Apply(Reservation{}, Entry{Type: types.EntryTypePut, Sequence: 1, Key: []byte("k")})
		}},
		{"sequence already applied", func(m *Memtable, reservation Reservation) error {
			return m.Apply(reservation, Entry{Type: types.EntryTypePut, Sequence: 0, Key: []byte("k")})
		}},
		{"unknown type", func(m *Memtable, reservation Reservation) error {
			return m.Apply(reservation, Entry{Type: 9, Sequence: 1, Key: []byte("k")})
		}},
		{"delete with value", func(m *Memtable, reservation Reservation) error {
			return m.Apply(reservation, Entry{Type: types.EntryTypeDelete, Sequence: 1, Key: []byte("k"), Value: []byte("v")})
		}},
		{"empty key", func(m *Memtable, reservation Reservation) error {
			return m.Apply(reservation, Entry{Type: types.EntryTypePut, Sequence: 1})
		}},
		{"estimator undercount", func(m *Memtable, reservation Reservation) error {
			reservation.size = 1 // pretend the estimate was far too small
			return m.Apply(reservation, Entry{Type: types.EntryTypePut, Sequence: 1, Key: []byte("k"), Value: []byte("v")})
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := newTestMemtable(t)
			reservation, err := m.Reserve(1, 1)
			if err != nil {
				t.Fatal(err)
			}

			if err := tt.apply(m, reservation); !errors.Is(err, kverr.ErrFailed) {
				t.Fatalf("Apply error = %v, want ErrFailed", err)
			}
			if m.Len() != 0 || m.LastApplied() != 0 {
				t.Fatalf("failed Apply left Len %d, LastApplied %d; want 0, 0", m.Len(), m.LastApplied())
			}
			if actual, _ := m.Usage(); actual != 0 {
				t.Fatalf("failed Apply changed actual usage to %d", actual)
			}

			// Fail-stop: a correct write is refused afterwards.
			if _, err := m.Reserve(1, 1); !errors.Is(err, kverr.ErrFailed) {
				t.Fatalf("Reserve after failure error = %v, want ErrFailed", err)
			}
			if err := m.Apply(reservation, Entry{Type: types.EntryTypePut, Sequence: 1, Key: []byte("k"), Value: []byte("v")}); !errors.Is(err, kverr.ErrFailed) {
				t.Fatalf("Apply after failure error = %v, want ErrFailed", err)
			}
		})
	}
}

// TestFailWakesWaitingApply: a write waiting for a lower sequence must not
// wait forever when that sequence can never be applied.
func TestFailWakesWaitingApply(t *testing.T) {
	m := newTestMemtable(t)
	if _, err := m.Reserve(1, 1); err != nil { // sequence 1: never applied
		t.Fatal(err)
	}
	second, err := m.Reserve(1, 1)
	if err != nil {
		t.Fatal(err)
	}

	secondDone := make(chan error, 1)
	go func() {
		secondDone <- m.Apply(second, Entry{Type: types.EntryTypePut, Sequence: 2, Key: []byte("b"), Value: []byte("2")})
	}()

	cause := errors.New("WAL sync failed")
	m.Fail(cause)

	err = <-secondDone
	if !errors.Is(err, kverr.ErrFailed) || !errors.Is(err, cause) {
		t.Fatalf("waiting Apply error = %v, want ErrFailed wrapping the cause", err)
	}
	requireNotFound(t, m, "b", 2)
	if err := m.Seal(); !errors.Is(err, kverr.ErrFailed) {
		t.Fatalf("Seal after failure error = %v, want ErrFailed", err)
	}
}

// TestNewContinuesAfterLastApplied: a new generation continues the global
// sequence instead of restarting at 1.
func TestNewContinuesAfterLastApplied(t *testing.T) {
	m, err := New(7, 41, largeConfig)
	if err != nil {
		t.Fatal(err)
	}
	if m.Generation() != 7 || m.LastApplied() != 41 {
		t.Fatalf("Generation %d, LastApplied %d; want 7, 41", m.Generation(), m.LastApplied())
	}
	apply(t, m, types.EntryTypePut, 42, "k", "v")
	requireFound(t, m, "k", 42, types.EntryTypePut, 42, "v")
}
