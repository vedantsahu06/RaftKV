// Package memtable implements the in-memory write buffer of one generation.
//
// A Memtable is a skip list ordered by user key ascending and sequence
// descending. Writes are applied strictly in sequence order, and memory is
// controlled by incremental estimated reservations taken before a write is
// admitted. See docs/architecture/phase-1/MEMTABLE_DESIGN.md.
//
// The Engine owns the admission gate, generation switching, ReadViews and
// flush. This package provides the operations they use; it does not decide
// when to switch or flush.
//
// A Memtable has no explicit close. Its memory is reclaimed by the Go garbage
// collector once nothing references it. Keeping it referenced for as long as a
// ReadView needs it is the ReadView's responsibility.
package memtable

import (
	"bytes"
	"errors"
	"fmt"
	"sync"

	"github.com/vedantsahu06/raftkv/internal/kverr"
	"github.com/vedantsahu06/raftkv/internal/types"
)

var (
	// ErrSwitchRequired reports that admitting the write would make the
	// Memtable reach its switching threshold. The caller must switch to a new
	// generation and admit the write there.
	ErrSwitchRequired = errors.New("raftkv: Memtable switching threshold reached; switch generation before admitting the write")

	// ErrTooLarge reports a write whose reservation is larger than the hard
	// limit. It can never fit in any Memtable and is rejected explicitly.
	ErrTooLarge = errors.New("raftkv: write is larger than the Memtable hard limit")

	// ErrSealed reports a write attempt on a sealed Memtable.
	ErrSealed = errors.New("raftkv: Memtable is sealed")

	// ErrNotSealed reports an attempt to iterate a Memtable that may still
	// change.
	ErrNotSealed = errors.New("raftkv: Memtable is not sealed")
)

// maxSequence is the largest sequence number. No sequence can follow it.
const maxSequence = ^types.Sequence(0)

// Config holds the Memtable memory limits in bytes.
type Config struct {
	// SwitchThreshold is the projected usage at which the Engine must switch
	// generation before admitting a write.
	SwitchThreshold int64

	// HardLimit is never exceeded. It must be greater than SwitchThreshold.
	HardLimit int64
}

// Entry is one applied mutation.
//
// Entries returned by Get and Iterator share memory with the Memtable. The
// caller must not modify Key or Value.
type Entry struct {
	Type     types.EntryType
	Sequence types.Sequence
	Key      []byte
	Value    []byte
}

// Reservation is memory reserved for one admitted write. It is created only by
// Reserve and must be passed to exactly one of Apply or Release on the same
// Memtable.
type Reservation struct {
	owner *Memtable
	size  int64
}

// Size returns the number of reserved bytes.
func (r Reservation) Size() int64 {
	return r.size
}

// Memtable is the write buffer of one generation. It is safe for concurrent
// use and must not be copied.
type Memtable struct {
	generation types.GenerationID
	config     Config

	// mu protects every field below and the skip list. Readers share it; an
	// insert, a reservation change or a state change takes it exclusively.
	mu sync.RWMutex

	// applied is signalled every time lastApplied advances or the Memtable
	// fails. Apply waits on it until its sequence is the next one.
	applied *sync.Cond

	list skipList

	// lastApplied is the highest applied sequence. Every sequence at or below
	// it is applied and visible, because an entry is inserted before
	// lastApplied is advanced and both happen under mu.
	lastApplied types.Sequence

	// actualUsage is the accounted size of applied entries.
	actualUsage int64

	// reservedBytes is the total of reservations not yet applied or released,
	// and outstanding is their number.
	reservedBytes int64
	outstanding   int

	sealed bool

	// failure is set once on fail-stop. After that no write succeeds.
	failure error
}

// New creates an empty, mutable Memtable for generation.
//
// lastApplied is the sequence applied just before this generation starts:
// zero for a new database, or the previous generation's last sequence. The
// first Apply must use lastApplied + 1.
func New(generation types.GenerationID, lastApplied types.Sequence, config Config) (*Memtable, error) {
	if generation == 0 {
		return nil, fmt.Errorf("%w: generation ID must be at least 1", kverr.ErrInvalidArgument)
	}
	if config.SwitchThreshold <= 0 {
		return nil, fmt.Errorf("%w: Memtable switching threshold must be positive", kverr.ErrInvalidArgument)
	}
	if config.SwitchThreshold >= config.HardLimit {
		return nil, fmt.Errorf("%w: Memtable switching threshold %d must be below the hard limit %d", kverr.ErrInvalidArgument, config.SwitchThreshold, config.HardLimit)
	}

	m := &Memtable{
		generation:  generation,
		config:      config,
		list:        newSkipList(),
		lastApplied: lastApplied,
	}
	// The condition variable uses the exclusive side of mu.
	m.applied = sync.NewCond(&m.mu)
	return m, nil
}

// Rebuild creates the sealed Memtable of one recovered generation from the
// records of its WAL segment. entries must be the segment's records in
// ascending sequence order without gaps, as recovery returns them.
//
// The memory limits in config are not enforced here. The records are already
// durable, and refusing them would make the database impossible to open. The
// replayed size can also differ from the original one, because node heights
// are random. Usage may therefore briefly exceed the limit after a restart,
// until the generation is flushed. The usage is still accounted.
func Rebuild(generation types.GenerationID, entries []Entry, config Config) (*Memtable, error) {
	if len(entries) == 0 {
		return nil, fmt.Errorf("%w: a recovered generation has at least one record", kverr.ErrInvalidArgument)
	}
	if entries[0].Sequence == 0 {
		return nil, fmt.Errorf("%w: sequence 0 is never used", kverr.ErrInvalidArgument)
	}
	m, err := New(generation, entries[0].Sequence-1, config)
	if err != nil {
		return nil, err
	}

	// m is not shared with anyone yet, so no lock is needed.
	for _, entry := range entries {
		if entry.Sequence != m.lastApplied+1 {
			return nil, fmt.Errorf("%w: recovered sequence %d does not follow %d", kverr.ErrInvalidArgument, entry.Sequence, m.lastApplied)
		}
		if err := validateEntry(entry); err != nil {
			return nil, err
		}
		height := randomHeight()
		m.list.insert(newNode(entry, height))
		m.actualUsage += accountedSize(len(entry.Key)+len(entry.Value), height)
		m.lastApplied = entry.Sequence
	}
	m.sealed = true
	return m, nil
}

// Generation returns the generation ID, which equals the WAL segment ID.
func (m *Memtable) Generation() types.GenerationID {
	return m.generation
}

// LastApplied returns the highest applied sequence. Every entry at or below it
// is visible to Get.
func (m *Memtable) LastApplied() types.Sequence {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.lastApplied
}

// Usage returns the accounted size of applied entries and the total of
// outstanding reservations.
func (m *Memtable) Usage() (actual int64, reserved int64) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.actualUsage, m.reservedBytes
}

// Len returns the number of applied entries. A sealed Memtable with zero
// entries is an empty generation and produces no SSTable.
func (m *Memtable) Len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.list.length
}

// Reserve reserves memory for one write before it is admitted.
//
// The checks follow MEMTABLE_DESIGN.md §4:
//
//   - a write whose reservation is larger than the hard limit is rejected with
//     ErrTooLarge;
//   - if ActualUsage + ReservedBytes + NewReservation reaches the switching
//     threshold, ErrSwitchRequired is returned and nothing is reserved.
//
// An empty Memtable (no applied entries and no reservations) never asks for a
// switch: emptiness is not a trigger, and switching would only produce another
// empty Memtable facing the same write. A single write between the threshold
// and the hard limit is therefore admitted into an empty Memtable.
//
// Because the threshold is below the hard limit, every accepted reservation
// keeps ActualUsage + ReservedBytes at or below the hard limit.
func (m *Memtable) Reserve(keyLength, valueLength int) (Reservation, error) {
	if err := validateLengths(keyLength, valueLength); err != nil {
		return Reservation{}, err
	}
	size := reservationSize(keyLength, valueLength)

	m.mu.Lock()
	defer m.mu.Unlock()

	if m.failure != nil {
		return Reservation{}, m.failure
	}
	if m.sealed {
		return Reservation{}, ErrSealed
	}
	if size > m.config.HardLimit {
		return Reservation{}, fmt.Errorf("%w: write needs an estimated %d bytes; hard limit is %d", ErrTooLarge, size, m.config.HardLimit)
	}

	empty := m.actualUsage == 0 && m.reservedBytes == 0
	projected := m.actualUsage + m.reservedBytes + size
	if !empty && projected >= m.config.SwitchThreshold {
		return Reservation{}, ErrSwitchRequired
	}

	m.reservedBytes += size
	m.outstanding++
	return Reservation{owner: m, size: size}, nil
}

// Release returns the memory of a reservation whose write failed before it
// was applied. An inconsistent release means the accounting can no longer be
// trusted, so it fails the Memtable.
func (m *Memtable) Release(reservation Reservation) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if reservation.owner != m {
		return m.failLocked(fmt.Errorf("%w: reservation does not belong to Memtable generation %d", kverr.ErrFailed, m.generation))
	}
	if m.outstanding == 0 || reservation.size > m.reservedBytes {
		return m.failLocked(fmt.Errorf("%w: release of %d bytes does not match %d outstanding reservations totalling %d bytes", kverr.ErrFailed, reservation.size, m.outstanding, m.reservedBytes))
	}
	m.reservedBytes -= reservation.size
	m.outstanding--
	return nil
}

// Apply inserts one WAL-synced mutation and converts its reservation into
// actual usage.
//
// Apply waits until every lower sequence has been applied, so mutations become
// visible in strict sequence order even when WAL completions are observed out
// of order (CONCURRENCY_AND_LIFECYCLE.md §4).
//
// Any error is fail-stop (MEMTABLE_DESIGN.md §3): the Memtable stops accepting
// writes, waiting Apply calls return the failure, and the failed sequence is
// never skipped. The Engine must then fail and recover from the WAL.
func (m *Memtable) Apply(reservation Reservation, entry Entry) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.failure != nil {
		return m.failure
	}
	if reservation.owner != m {
		return m.failLocked(fmt.Errorf("%w: reservation does not belong to Memtable generation %d", kverr.ErrFailed, m.generation))
	}
	if m.lastApplied == maxSequence {
		return m.failLocked(fmt.Errorf("%w: no sequence can follow %d", kverr.ErrFailed, m.lastApplied))
	}

	// Wait for our turn. Wait releases mu while sleeping, so other Apply
	// calls and readers keep running.
	for m.failure == nil && entry.Sequence > m.lastApplied+1 {
		m.applied.Wait()
	}
	if m.failure != nil {
		return m.failure
	}
	if entry.Sequence != m.lastApplied+1 {
		return m.failLocked(fmt.Errorf("%w: sequence %d was already applied (last applied %d)", kverr.ErrFailed, entry.Sequence, m.lastApplied))
	}
	if m.sealed {
		return m.failLocked(fmt.Errorf("%w: %w", kverr.ErrFailed, ErrSealed))
	}
	if err := validateEntry(entry); err != nil {
		return m.failLocked(fmt.Errorf("%w: %w", kverr.ErrFailed, err))
	}

	// Check the accounting before inserting, so a failure leaves the entry
	// invisible and the hard limit untouched.
	height := randomHeight()
	accounted := accountedSize(len(entry.Key)+len(entry.Value), height)
	if accounted > reservation.size {
		return m.failLocked(fmt.Errorf("%w: entry accounts for %d bytes but only %d were reserved", kverr.ErrFailed, accounted, reservation.size))
	}

	m.list.insert(newNode(entry, height))
	m.actualUsage += accounted
	m.reservedBytes -= reservation.size
	m.outstanding--

	// The entry is already in the list, so publishing the new sequence never
	// exposes a sequence whose entry is missing.
	m.lastApplied = entry.Sequence
	m.applied.Broadcast()
	return nil
}

// Fail puts the Memtable into fail-stop. Every waiting and future Apply and
// Reserve returns an error wrapping kverr.ErrFailed and cause. The Engine calls
// it when a lower sequence can never be applied, for example after a WAL
// failure.
func (m *Memtable) Fail(cause error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if cause == nil {
		cause = errors.New("unspecified failure")
	}
	m.failLocked(fmt.Errorf("%w: %w", kverr.ErrFailed, cause))
}

// failLocked records the first failure and wakes every waiting Apply. It
// returns err so the caller can report its own cause. mu must be held.
func (m *Memtable) failLocked(err error) error {
	if m.failure == nil {
		m.failure = err
		m.applied.Broadcast()
	}
	return err
}

// Seal makes the Memtable immutable. A generation cannot be sealed while any
// admitted write is unfinished, so Seal fails while reservations are
// outstanding. Sealing twice is allowed.
func (m *Memtable) Seal() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.failure != nil {
		return m.failure
	}
	if m.outstanding > 0 {
		return fmt.Errorf("%w: cannot seal Memtable generation %d with %d admitted writes outstanding", kverr.ErrInvalidArgument, m.generation, m.outstanding)
	}
	m.sealed = true
	return nil
}

// Get returns the newest version of key with a sequence at or below
// readSequence. The returned entry may be a tombstone (types.EntryTypeDelete);
// the caller must treat it as "not found" and must not search older sources.
func (m *Memtable) Get(key []byte, readSequence types.Sequence) (Entry, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	found := m.list.seek(key, readSequence, nil)
	if found == nil || !bytes.Equal(found.key, key) {
		return Entry{}, false
	}
	return found.entry(), true
}

// Iterator walks a sealed Memtable in internal key order: key ascending, then
// sequence descending. This is the order the SSTable builder requires.
type Iterator struct {
	current *node
}

// NewIterator returns an iterator over a sealed Memtable. A sealed Memtable
// never changes, so the iterator needs no locking.
func (m *Memtable) NewIterator() (*Iterator, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if !m.sealed {
		return nil, ErrNotSealed
	}
	return &Iterator{current: m.list.head.next[0]}, nil
}

// Next returns the next entry, or false after the last one.
func (it *Iterator) Next() (Entry, bool) {
	if it.current == nil {
		return Entry{}, false
	}
	entry := it.current.entry()
	it.current = it.current.next[0]
	return entry, true
}

// newNode copies the key and value into one allocation, as size.go assumes.
func newNode(entry Entry, height int) *node {
	data := make([]byte, len(entry.Key)+len(entry.Value))
	keyLength := copy(data, entry.Key)
	copy(data[keyLength:], entry.Value)

	return &node{
		// The three-index slice caps the key, so it can never grow into the
		// value bytes.
		key:       data[:keyLength:keyLength],
		value:     data[keyLength:],
		sequence:  entry.Sequence,
		entryType: entry.Type,
		next:      make([]*node, height),
	}
}

func (n *node) entry() Entry {
	return Entry{
		Type:     n.entryType,
		Sequence: n.sequence,
		Key:      n.key,
		Value:    n.value,
	}
}

// validateLengths applies the WAL record limits, which every Memtable entry
// must already have passed.
func validateLengths(keyLength, valueLength int) error {
	if keyLength < 1 || keyLength > types.MaxKeySize {
		return fmt.Errorf("%w: key length %d is outside 1..%d", kverr.ErrInvalidArgument, keyLength, types.MaxKeySize)
	}
	maxValueLength, _ := types.MaxValueSizeForKey(keyLength)
	if valueLength < 0 || valueLength > maxValueLength {
		return fmt.Errorf("%w: value length %d is outside 0..%d", kverr.ErrInvalidArgument, valueLength, maxValueLength)
	}
	return nil
}

func validateEntry(entry Entry) error {
	if !entry.Type.Valid() {
		return fmt.Errorf("%w: unknown entry type %d", kverr.ErrInvalidArgument, uint8(entry.Type))
	}
	if entry.Type == types.EntryTypeDelete && len(entry.Value) != 0 {
		return fmt.Errorf("%w: delete entry must have an empty value", kverr.ErrInvalidArgument)
	}
	return validateLengths(len(entry.Key), len(entry.Value))
}
