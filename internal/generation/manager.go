// Package generation coordinates the write path, generation switching and
// ReadView publication.
//
// A generation binds one WAL segment, one WAL writer and one Memtable. Its
// GenerationID is the WAL segment ID (D-067). The Manager admits writes into the
// active generation and switches to a new generation before admitting a write
// that hits one of the two triggers of D-081:
//
//  1. the Memtable projection reaches its switching threshold;
//  2. the complete WAL record would make the segment exceed its size limit.
//
// Every switch publishes a new ReadView. Readers use ReadViews and never see a
// half-finished switch. See MEMTABLE_DESIGN.md §7–§8 and
// CONCURRENCY_AND_LIFECYCLE.md §4–§6.
//
// Lock order: the admission gate, then the ReadView publication lock, then a
// Memtable's own lock. No code takes them in another order.
package generation

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/vedantsahu06/raftkv/internal/filesystem"
	"github.com/vedantsahu06/raftkv/internal/kverr"
	"github.com/vedantsahu06/raftkv/internal/memtable"
	"github.com/vedantsahu06/raftkv/internal/sstable"
	"github.com/vedantsahu06/raftkv/internal/types"
	"github.com/vedantsahu06/raftkv/internal/wal"
)

// ErrRecordTooLarge reports a write whose complete WAL record cannot fit even
// in an empty segment. It is rejected instead of switching again and again.
var ErrRecordTooLarge = errors.New("raftkv: record does not fit in an empty WAL segment")

// maxSegmentID is the largest WAL segment ID. No generation can follow it.
const maxSegmentID = ^types.SegmentID(0)

// Config holds the settings of the write path.
type Config struct {
	// WALDir is the directory that holds the WAL segments.
	WALDir string

	// SegmentSize is the WAL segment size limit in bytes, header included.
	SegmentSize int64

	// Writer configures WAL group commit.
	Writer wal.WriterConfig

	// Memtable holds the Memtable memory limits.
	Memtable memtable.Config
}

// generation is one WAL segment, its writer and its Memtable.
type generation struct {
	id       types.GenerationID
	writer   *wal.Writer
	memtable *memtable.Memtable

	// segmentBytes is the segment header plus the records admitted so far. It
	// only grows. It is changed only while the admission gate is held.
	segmentBytes int64

	// inflight counts admitted writes that have not finished. A write is
	// added while the gate is held and is done after its WAL Append and
	// Memtable Apply (or after its failure is recorded). A switch waits for it
	// to reach zero while holding the gate, so no Add can race with Wait.
	inflight sync.WaitGroup
}

// Manager owns the active generation and the published ReadView. It is safe
// for concurrent use and must not be copied.
type Manager struct {
	fsys   filesystem.FS
	config Config
	views  views

	// gate is the admission gate and the switch lock. It is a channel with
	// room for one token instead of a sync.Mutex so that a writer waiting at a
	// closed gate can give up when its context is cancelled. Sending the token
	// locks the gate; receiving it unlocks the gate.
	gate chan struct{}

	// The fields below are protected by the gate.
	active   *generation
	closed   bool
	closeErr error

	// failure is the fail-stop cause. It has its own lock because an admitted
	// write must be able to record a failure while a switch holds the gate and
	// waits for that write to finish.
	failureMu sync.Mutex
	failure   error
}

// Open starts the write path with a new, empty generation.
//
// segmentID is the ID for the new WAL segment; it must be larger than every
// existing segment ID (wal.NextSegmentID, or recovery's NextSegmentID).
// lastSequence is the highest sequence already used, zero for a new database.
// tables is the published SSTable metadata from the Manifest; Open keeps its
// own copy.
//
// Starting does not trigger a switch.
func Open(fsys filesystem.FS, config Config, segmentID types.SegmentID, lastSequence types.Sequence, tables []sstable.Metadata) (*Manager, error) {
	if fsys == nil {
		return nil, fmt.Errorf("%w: filesystem must not be nil", kverr.ErrInvalidArgument)
	}
	// The smallest record has a one-byte key and no value.
	smallestSegment := int64(types.WALSegmentHeaderSize + types.WALRecordOverhead + 1)
	if config.SegmentSize < smallestSegment {
		return nil, fmt.Errorf("%w: WAL segment size %d is below the minimum %d", kverr.ErrInvalidArgument, config.SegmentSize, smallestSegment)
	}

	active, err := createGeneration(fsys, config, segmentID, lastSequence)
	if err != nil {
		return nil, err
	}

	ownTables := make([]sstable.Metadata, len(tables))
	for i, table := range tables {
		ownTables[i] = table.Clone()
	}

	m := &Manager{
		fsys:   fsys,
		config: config,
		gate:   make(chan struct{}, 1),
		active: active,
	}
	m.views.publish(newReadView(active.memtable, nil, ownTables))
	return m, nil
}

// createGeneration creates the Memtable, then the WAL segment, then its
// writer. The Memtable comes first because it holds no file, so its failure
// leaves nothing to clean up.
func createGeneration(fsys filesystem.FS, config Config, id types.GenerationID, lastSequence types.Sequence) (*generation, error) {
	table, err := memtable.New(id, lastSequence, config.Memtable)
	if err != nil {
		return nil, err
	}
	segment, err := wal.CreateSegment(fsys, config.WALDir, id)
	if err != nil {
		return nil, err
	}
	writer, err := wal.NewWriter(segment, lastSequence, config.Writer)
	if err != nil {
		// The writer never took ownership, so close the segment file here.
		return nil, errors.Join(err, segment.Seal())
	}
	return &generation{
		id:           id,
		writer:       writer,
		memtable:     table,
		segmentBytes: types.WALSegmentHeaderSize,
	}, nil
}

// Acquire returns the published ReadView with one added reference, and the
// read sequence to use for the whole read. The caller must call Release on the
// view exactly once, whatever the result of the read.
func (m *Manager) Acquire() (*ReadView, types.Sequence) {
	return m.views.acquire()
}

// Write runs one mutation through the whole write path:
//
//  1. admission: check both switch triggers, switch first if needed, then
//     reserve Memtable memory and WAL segment space;
//  2. WAL Append, which assigns the sequence and returns after Sync;
//  3. Memtable Apply in sequence order.
//
// The sequence is returned only when both the WAL Sync and the Memtable
// application succeeded, which is the acknowledgement rule.
//
// ctx can cancel the write only before the WAL accepts it. Any failure after
// the WAL may have assigned a sequence puts the Manager into fail-stop: the
// error wraps kverr.ErrFailed and every later write is rejected.
func (m *Manager) Write(ctx context.Context, entryType types.EntryType, key, value []byte) (types.Sequence, error) {
	if ctx == nil {
		return 0, fmt.Errorf("%w: context must not be nil", kverr.ErrInvalidArgument)
	}
	if err := validateMutation(entryType, key, value); err != nil {
		return 0, err
	}
	recordSize := int64(types.WALRecordOverhead + len(key) + len(value))

	gen, reservation, err := m.admit(ctx, recordSize, len(key), len(value))
	if err != nil {
		return 0, err
	}
	// The write belongs to gen until it returns, even if a switch is waiting.
	defer gen.inflight.Done()

	sequence, err := gen.writer.Append(ctx, entryType, key, value)
	if err != nil {
		if errors.Is(err, kverr.ErrFailed) {
			// The WAL failed. Wake any Apply waiting for a lower sequence.
			gen.memtable.Fail(err)
			return 0, m.fail(err)
		}
		if rejectedBeforeSequence(err) {
			// No sequence was assigned, so the reservation is simply returned.
			// The segment space stays counted: counting too much only makes
			// the switch happen a little earlier, which is safe.
			if releaseErr := gen.memtable.Release(reservation); releaseErr != nil {
				return 0, m.fail(releaseErr)
			}
			return 0, err
		}
		// Anything else is unexpected, for example a closed writer. Treat it
		// as fail-stop rather than guess whether a sequence was used.
		gen.memtable.Fail(err)
		return 0, m.fail(err)
	}

	entry := memtable.Entry{Type: entryType, Sequence: sequence, Key: key, Value: value}
	if err := gen.memtable.Apply(reservation, entry); err != nil {
		// The record is durable in the WAL but cannot be applied. Recovery
		// from the WAL is the only safe way forward.
		return 0, m.fail(err)
	}
	return sequence, nil
}

// admit decides which generation the write joins and reserves its resources
// there. It holds the admission gate for the whole decision, including a
// switch, so writes arriving meanwhile wait at the gate and join the new
// generation afterwards.
func (m *Manager) admit(ctx context.Context, recordSize int64, keyLength, valueLength int) (*generation, memtable.Reservation, error) {
	if err := m.lockGate(ctx); err != nil {
		return nil, memtable.Reservation{}, err
	}
	defer m.unlockGate()

	if err := m.checkOpenLocked(); err != nil {
		return nil, memtable.Reservation{}, err
	}
	if recordSize > m.config.SegmentSize-types.WALSegmentHeaderSize {
		return nil, memtable.Reservation{}, fmt.Errorf("%w: record of %d bytes, segment limit %d bytes", ErrRecordTooLarge, recordSize, m.config.SegmentSize)
	}

	gen := m.active
	reservation, err := gen.memtable.Reserve(keyLength, valueLength)
	switchNeeded := false
	switch {
	case errors.Is(err, memtable.ErrSwitchRequired):
		// Trigger 1: the Memtable projection reaches the threshold.
		switchNeeded = true
	case err != nil:
		// For example memtable.ErrTooLarge. A switch would not help.
		return nil, memtable.Reservation{}, err
	case gen.segmentBytes+recordSize > m.config.SegmentSize:
		// Trigger 2: the record does not fit in this segment. Give the
		// reservation back; the write is admitted into the new generation.
		if err := gen.memtable.Release(reservation); err != nil {
			return nil, memtable.Reservation{}, m.fail(err)
		}
		switchNeeded = true
	}

	if switchNeeded {
		if err := m.switchLocked(); err != nil {
			return nil, memtable.Reservation{}, err
		}
		gen = m.active
		// The new Memtable is empty, so it never asks for another switch,
		// and the record fits in the empty segment (checked above).
		reservation, err = gen.memtable.Reserve(keyLength, valueLength)
		if err != nil {
			return nil, memtable.Reservation{}, err
		}
	}

	gen.segmentBytes += recordSize
	gen.inflight.Add(1)
	return gen, reservation, nil
}

// switchLocked replaces the active generation, following the protocol of
// MEMTABLE_DESIGN.md §7. The caller holds the gate, so admission is closed for
// the whole switch.
//
// Any failure is fail-stop. The old segment may already be sealed and a new
// segment may be half created, so the only safe continuation is close, reopen
// and recovery from the files on disk.
func (m *Manager) switchLocked() error {
	old := m.active

	// Wait for every write admitted into the old generation to finish its WAL
	// Sync and Memtable application. They stay in the old generation.
	old.inflight.Wait()
	if err := m.failureErr(); err != nil {
		return err
	}
	if old.id == maxSegmentID {
		return m.fail(fmt.Errorf("WAL segment IDs exhausted after %d", old.id))
	}

	// Seal the old WAL segment. Every admitted record is already synced, so
	// Close only closes the file. Then seal the old Memtable.
	if err := old.writer.Close(context.Background()); err != nil {
		return m.fail(fmt.Errorf("seal WAL segment %d: %w", old.id, err))
	}
	if err := old.memtable.Seal(); err != nil {
		return m.fail(err)
	}

	// Create the new segment (temp file, header Sync, rename, directory
	// Sync), its writer and a new Memtable. The new generation continues the
	// sequence after the last applied sequence of the old one.
	next, err := createGeneration(m.fsys, m.config, old.id+1, old.memtable.LastApplied())
	if err != nil {
		return m.fail(fmt.Errorf("create generation %d: %w", old.id+1, err))
	}

	// Install the new generation and publish a ReadView that contains both
	// the new active Memtable and the old one, now sealed. A reader sees
	// either the old view or this one, never something in between.
	m.active = next
	current := m.views.published()
	immutables := make([]*memtable.Memtable, 0, len(current.immutables)+1)
	immutables = append(immutables, old.memtable)
	immutables = append(immutables, current.immutables...)
	m.views.publish(newReadView(next.memtable, immutables, current.tables))
	return nil
}

// Close stops admission, waits for admitted writes to finish and closes the
// active WAL writer, which seals its segment. If the Manager failed, Close
// reports the failure. Calling Close again returns the same result.
//
// This is the write-path part of shutdown only. The full Engine shutdown
// sequence, with flushes, readers and the caller's context, is Milestone 10.
func (m *Manager) Close() error {
	// Wait without a deadline: a switch in progress must finish first.
	m.gate <- struct{}{}
	defer m.unlockGate()

	if m.closed {
		return m.closeErr
	}
	m.closed = true

	m.active.inflight.Wait()
	writerErr := m.active.writer.Close(context.Background())
	if failure := m.failureErr(); failure != nil {
		m.closeErr = failure
	} else {
		m.closeErr = writerErr
	}
	return m.closeErr
}

// lockGate waits for the admission gate or for ctx to end.
func (m *Manager) lockGate(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case m.gate <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	// select picks at random when both are ready, so check again.
	if err := ctx.Err(); err != nil {
		m.unlockGate()
		return err
	}
	return nil
}

func (m *Manager) unlockGate() {
	<-m.gate
}

// checkOpenLocked rejects writes after a failure or Close. The gate must be
// held.
func (m *Manager) checkOpenLocked() error {
	if err := m.failureErr(); err != nil {
		return err
	}
	if m.closed {
		return fmt.Errorf("%w: write path is closed", kverr.ErrClosed)
	}
	return nil
}

// fail records the first fail-stop cause and returns err for the caller to
// report. The stored cause always wraps kverr.ErrFailed.
func (m *Manager) fail(err error) error {
	if !errors.Is(err, kverr.ErrFailed) {
		err = fmt.Errorf("%w: %w", kverr.ErrFailed, err)
	}
	m.failureMu.Lock()
	if m.failure == nil {
		m.failure = err
	}
	m.failureMu.Unlock()
	return err
}

func (m *Manager) failureErr() error {
	m.failureMu.Lock()
	defer m.failureMu.Unlock()
	return m.failure
}

// rejectedBeforeSequence reports WAL Append errors that happen before the WAL
// accepts the record, so no sequence was assigned.
func rejectedBeforeSequence(err error) bool {
	return errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, kverr.ErrInvalidArgument) ||
		errors.Is(err, wal.ErrSequenceExhausted)
}

// validateMutation checks a mutation before admission, so an invalid write
// can never trigger a switch.
func validateMutation(entryType types.EntryType, key, value []byte) error {
	if !entryType.Valid() {
		return fmt.Errorf("%w: unknown entry type %d", kverr.ErrInvalidArgument, uint8(entryType))
	}
	if entryType == types.EntryTypeDelete && len(value) != 0 {
		return fmt.Errorf("%w: delete must not have a value", kverr.ErrInvalidArgument)
	}
	maxValueLength, ok := types.MaxValueSizeForKey(len(key))
	if !ok {
		return fmt.Errorf("%w: key length %d is outside 1..%d", kverr.ErrInvalidArgument, len(key), types.MaxKeySize)
	}
	if len(value) > maxValueLength {
		return fmt.Errorf("%w: value length %d exceeds %d for this key", kverr.ErrInvalidArgument, len(value), maxValueLength)
	}
	return nil
}
