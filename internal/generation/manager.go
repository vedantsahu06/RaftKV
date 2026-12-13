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
// Flush (flush.go) turns sealed generations into published SSTables, oldest
// first, and then deletes files that no retained Manifest needs.
//
// Lock order, from first to last taken:
//
//  1. the admission gate (writes and switches) or flushMu (flushes);
//  2. publishMu, held by whoever builds and publishes the next ReadView;
//  3. the ReadView lock inside views;
//  4. a Memtable's own lock.
//
// The gate and flushMu are never held together. sealedMu and failureMu are
// only held for a moment, and no other lock is taken while holding them.
package generation

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/vedantsahu06/raftkv/internal/filesystem"
	"github.com/vedantsahu06/raftkv/internal/kverr"
	"github.com/vedantsahu06/raftkv/internal/manifest"
	"github.com/vedantsahu06/raftkv/internal/memtable"
	"github.com/vedantsahu06/raftkv/internal/recovery"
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
	// WALDir, SSTableDir and ManifestDir are the database directories.
	WALDir      string
	SSTableDir  string
	ManifestDir string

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
	segment  *wal.Segment
	writer   *wal.Writer
	memtable *memtable.Memtable

	// recoveredSegment is the segment metadata of a generation rebuilt by
	// recovery. Such a generation is sealed from the start and has no segment
	// object and no writer; segment and writer are nil.
	recoveredSegment wal.SegmentInfo

	// table is the SSTable built from this generation but not yet published.
	// It is kept after a failed Manifest publication so the retry publishes
	// the same file instead of building another one. Protected by flushMu.
	table *sstable.Metadata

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

	// publishMu makes "read the published view, build the next one, publish
	// it" one step. Both switches and flushes publish views; without it one
	// could overwrite the other's change.
	publishMu sync.Mutex

	// sealed holds the sealed generations that are not flushed yet, oldest
	// first. A switch appends to it only after publishing the view that
	// contains the sealed Memtable, so a flush never sees a generation that is
	// missing from the published view.
	sealedMu sync.Mutex
	sealed   []*generation

	// flushMu serializes flushes, so generations are published strictly in
	// seal order (D-069). It protects the fields below.
	flushMu       sync.Mutex
	publisher     *manifest.Publisher
	state         manifest.Manifest // the last durably published Manifest
	nextSSTableID types.SSTableID

	// pendingDeletion is the registry of WAL segments whose SSTable is durably
	// published but which an older retained Manifest may still need. It holds
	// plain metadata only, so a flushed generation is freed while its segment
	// waits, possibly for many flushes. It lives in memory; after a restart,
	// recovery rebuilds it from the segment files (Open's pendingDeletion).
	pendingDeletion []wal.SegmentInfo

	// failure is the fail-stop cause. It has its own lock because an admitted
	// write must be able to record a failure while a switch holds the gate and
	// waits for that write to finish.
	failureMu sync.Mutex
	failure   error

	// flushNeeded holds a token when a sealed generation is waiting for a
	// flush. It has room for one token, so many switches before the next flush
	// leave a single token, and sending never blocks.
	flushNeeded chan struct{}
}

// Open starts the write path with a new, empty generation.
//
// segmentID is the ID for the new WAL segment; it must be larger than every
// existing segment ID (wal.NextSegmentID, or recovery's NextSegmentID).
// lastSequence is the highest sequence already used, zero for a new database.
//
// state is the authoritative Manifest: the one recovery selected, or, for a
// database whose first Manifest is not published yet, an empty state with
// Version zero. nextSSTableID is the first SSTable ID that may be allocated
// (recovery's NextSSTableID, D-076). Open keeps its own copy of state.
//
// pendingDeletion is the metadata of existing WAL segments whose data state
// already publishes (recovery's FlushedSegments). They are deleted by a later
// cleanup once the oldest retained Manifest covers them too.
//
// recovered is recovery's unflushed generations, oldest first. Each one is
// rebuilt as a sealed Memtable and waits for a flush like any sealed
// generation; FlushNeeded already holds a token for them.
//
// Starting does not trigger a switch.
func Open(fsys filesystem.FS, config Config, segmentID types.SegmentID, lastSequence types.Sequence, state manifest.Manifest, nextSSTableID types.SSTableID, pendingDeletion []wal.SegmentInfo, recovered []recovery.Generation) (*Manager, error) {
	if fsys == nil {
		return nil, fmt.Errorf("%w: filesystem must not be nil", kverr.ErrInvalidArgument)
	}
	// The smallest record has a one-byte key and no value.
	smallestSegment := int64(types.WALSegmentHeaderSize + types.WALRecordOverhead + 1)
	if config.SegmentSize < smallestSegment {
		return nil, fmt.Errorf("%w: WAL segment size %d is below the minimum %d", kverr.ErrInvalidArgument, config.SegmentSize, smallestSegment)
	}
	if err := validateStartState(state, lastSequence, nextSSTableID); err != nil {
		return nil, err
	}
	if err := validatePendingDeletion(pendingDeletion, state, segmentID); err != nil {
		return nil, err
	}
	sealed, err := rebuildGenerations(recovered, state, segmentID, lastSequence, config.Memtable)
	if err != nil {
		return nil, err
	}

	// The publisher holds no file open, so creating it first leaves nothing
	// to clean up if the generation cannot be created.
	publisher, err := manifest.NewPublisher(fsys, config.ManifestDir)
	if err != nil {
		return nil, err
	}
	active, err := createGeneration(fsys, config, segmentID, lastSequence)
	if err != nil {
		return nil, err
	}

	m := &Manager{
		fsys:          fsys,
		config:        config,
		gate:          make(chan struct{}, 1),
		active:        active,
		publisher:     publisher,
		state:         state.Clone(),
		nextSSTableID: nextSSTableID,
		// A copy, so the caller's slice is never changed by cleanup.
		pendingDeletion: slices.Clone(pendingDeletion),
		sealed:          sealed,
		flushNeeded:     make(chan struct{}, 1),
	}

	// The view lists sealed Memtables newest first; m.sealed is oldest first.
	immutables := make([]*memtable.Memtable, 0, len(sealed))
	for _, gen := range slices.Backward(sealed) {
		immutables = append(immutables, gen.memtable)
	}
	// The view gets its own copy of the table list, separate from m.state.
	m.views.publish(newReadView(active.memtable, immutables, state.Clone().SSTables))
	if len(sealed) > 0 {
		m.flushNeeded <- struct{}{}
	}
	return m, nil
}

// rebuildGenerations rebuilds the sealed Memtable of every recovered
// generation. It checks what recovery guarantees, because a mistake here would
// publish wrong data: the generations are in ID order below the new active
// segment, their metadata matches their records, and their sequences continue
// the flushed watermark without a gap up to lastSequence.
func rebuildGenerations(recovered []recovery.Generation, state manifest.Manifest, activeSegmentID types.SegmentID, lastSequence types.Sequence, config memtable.Config) ([]*generation, error) {
	var sealed []*generation
	expectedSequence := state.FlushedThroughSeq + 1
	var previousID types.SegmentID
	for _, gen := range recovered {
		info := gen.Segment
		if len(gen.Records) == 0 || gen.SegmentID != info.ID || !info.Sealed || info.ID <= previousID || info.ID >= activeSegmentID {
			return nil, fmt.Errorf("%w: recovered generation %d with segment %+v is not a sealed generation older than segment %d", kverr.ErrInvalidArgument, gen.SegmentID, info, activeSegmentID)
		}
		first := gen.Records[0].Sequence
		last := gen.Records[len(gen.Records)-1].Sequence
		if info.MinSequence != first || info.MaxSequence != last || first != expectedSequence {
			return nil, fmt.Errorf("%w: recovered generation %d holds sequences %d..%d (segment %+v), want it to start at %d", kverr.ErrInvalidArgument, gen.SegmentID, first, last, info, expectedSequence)
		}

		entries := make([]memtable.Entry, len(gen.Records))
		for i, record := range gen.Records {
			entries[i] = memtable.Entry{Type: record.Type, Sequence: record.Sequence, Key: record.Key, Value: record.Value}
		}
		table, err := memtable.Rebuild(gen.SegmentID, entries, config)
		if err != nil {
			return nil, fmt.Errorf("rebuild generation %d: %w", gen.SegmentID, err)
		}
		sealed = append(sealed, &generation{id: gen.SegmentID, memtable: table, recoveredSegment: info})
		previousID = info.ID
		expectedSequence = last + 1
	}
	if len(recovered) > 0 && expectedSequence-1 != lastSequence {
		return nil, fmt.Errorf("%w: recovered generations end at sequence %d, but the last sequence is %d", kverr.ErrInvalidArgument, expectedSequence-1, lastSequence)
	}
	return sealed, nil
}

// segmentInfo returns the metadata of the generation's WAL segment.
func (gen *generation) segmentInfo() wal.SegmentInfo {
	if gen.segment == nil {
		return gen.recoveredSegment
	}
	return gen.segment.Info()
}

// FlushNeeded returns a channel that holds a token while a sealed generation
// waits for a flush. Whoever runs flushes receives the token and calls Flush.
func (m *Manager) FlushNeeded() <-chan struct{} {
	return m.flushNeeded
}

// Failure returns the fail-stop cause, or nil while the Manager works. It
// always wraps kverr.ErrFailed.
func (m *Manager) Failure() error {
	return m.failureErr()
}

// validateStartState checks the arguments of Open that describe the existing
// database.
func validateStartState(state manifest.Manifest, lastSequence types.Sequence, nextSSTableID types.SSTableID) error {
	if state.Version == 0 {
		// No Manifest is published yet, so the state must be empty.
		if state.FormatVersion != manifest.FormatVersion || state.FlushedThroughSeq != 0 || state.NextSSTableID == 0 || len(state.SSTables) != 0 {
			return fmt.Errorf("%w: an unpublished Manifest state must be empty", kverr.ErrInvalidArgument)
		}
	} else if err := state.Validate(); err != nil {
		return fmt.Errorf("%w: %w", kverr.ErrInvalidArgument, err)
	}
	if nextSSTableID < state.NextSSTableID {
		return fmt.Errorf("%w: next SSTable ID %d is below the Manifest's %d", kverr.ErrInvalidArgument, nextSSTableID, state.NextSSTableID)
	}
	// Sequences never go backwards: everything flushed was already used.
	if lastSequence < state.FlushedThroughSeq {
		return fmt.Errorf("%w: last sequence %d is below the flushed watermark %d", kverr.ErrInvalidArgument, lastSequence, state.FlushedThroughSeq)
	}
	return nil
}

// validatePendingDeletion checks that every recovered pending deletion keeps
// the guarantees that a flush gives its own entries: the segment is sealed,
// holds records, is older than the new active segment, and its exact range is
// published by an SSTable of its generation in state.
func validatePendingDeletion(pendingDeletion []wal.SegmentInfo, state manifest.Manifest, activeSegmentID types.SegmentID) error {
	for _, segment := range pendingDeletion {
		if !segment.Sealed || segment.MinSequence == 0 || segment.ID >= activeSegmentID {
			return fmt.Errorf("%w: WAL segment %+v cannot wait for deletion", kverr.ErrInvalidArgument, segment)
		}
		published := false
		for _, table := range state.SSTables {
			if table.SourceWALSegmentID == segment.ID && table.MinSequence == segment.MinSequence && table.MaxSequence == segment.MaxSequence {
				published = true
				break
			}
		}
		if !published {
			return fmt.Errorf("%w: no published SSTable holds exactly the records of WAL segment %+v", kverr.ErrInvalidArgument, segment)
		}
	}
	return nil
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
		segment:      segment,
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
	m.publishMu.Lock()
	current := m.views.published()
	immutables := make([]*memtable.Memtable, 0, len(current.immutables)+1)
	immutables = append(immutables, old.memtable)
	immutables = append(immutables, current.immutables...)
	m.views.publish(newReadView(next.memtable, immutables, current.tables))
	m.publishMu.Unlock()

	// Only now may a flush pick up the old generation: its Memtable is in the
	// published view.
	m.sealedMu.Lock()
	m.sealed = append(m.sealed, old)
	m.sealedMu.Unlock()

	// Ask for a flush. If a token is already waiting, that flush will pick
	// this generation up too.
	select {
	case m.flushNeeded <- struct{}{}:
	default:
	}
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
