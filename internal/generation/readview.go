package generation

import (
	"sync"
	"sync/atomic"

	"github.com/vedantsahu06/raftkv/internal/memtable"
	"github.com/vedantsahu06/raftkv/internal/sstable"
	"github.com/vedantsahu06/raftkv/internal/types"
)

// ReadView is one complete, immutable picture of the readable state
// (CONCURRENCY_AND_LIFECYCLE.md §6, D-068, D-083):
//
//   - the active Memtable;
//   - the sealed Memtables that are not flushed yet, newest first;
//   - the published SSTable metadata.
//
// A ReadView is never changed after it is published. A switch or a flush
// publishes a new ReadView instead.
//
// A ReadView owns everything it captures. Its reference count starts at one:
// the ownership reference held while it is the published view. Every reader
// adds one reference. When the count reaches zero the view is reclaimed:
// Reclaimed is closed, and from then on nothing reads through this view. The Go
// garbage collector frees the Memtables once no view refers to them, and
// cleanup must wait for Reclaimed before deleting a file that this view
// captured.
type ReadView struct {
	active     *memtable.Memtable
	immutables []*memtable.Memtable
	tables     []sstable.Metadata

	refs      atomic.Int64
	reclaimed chan struct{}
}

// newReadView builds an unpublished view. The caller must not change the
// slices afterwards.
func newReadView(active *memtable.Memtable, immutables []*memtable.Memtable, tables []sstable.Metadata) *ReadView {
	view := &ReadView{
		active:     active,
		immutables: immutables,
		tables:     tables,
		reclaimed:  make(chan struct{}),
	}
	// The ownership reference, released when the view is replaced.
	view.refs.Store(1)
	return view
}

// Active returns the active Memtable captured by the view.
func (v *ReadView) Active() *memtable.Memtable {
	return v.active
}

// Immutables returns the sealed, unflushed Memtables, newest first. The caller
// must not modify the returned slice.
func (v *ReadView) Immutables() []*memtable.Memtable {
	return v.immutables
}

// Tables returns the published SSTable metadata. The caller must not modify
// the returned slice.
func (v *ReadView) Tables() []sstable.Metadata {
	return v.tables
}

// Reclaimed is closed when the view's reference count reaches zero.
func (v *ReadView) Reclaimed() <-chan struct{} {
	return v.reclaimed
}

// GetFromMemtables looks for key in the captured Memtables in lookup order:
// the active Memtable, then the sealed Memtables from newest to oldest. The
// first version at or below readSequence wins, and it may be a tombstone.
//
// It does not search SSTables. If found is false, the caller continues with
// the SSTables in Tables.
func (v *ReadView) GetFromMemtables(key []byte, readSequence types.Sequence) (entry memtable.Entry, found bool) {
	if entry, found := v.active.Get(key, readSequence); found {
		return entry, true
	}
	for _, table := range v.immutables {
		if entry, found := table.Get(key, readSequence); found {
			return entry, true
		}
	}
	return memtable.Entry{}, false
}

// Release drops one reference. Every Acquire must be matched by exactly one
// Release, on every exit path of the read.
//
// A release below zero means some reader released twice. That reader may have
// used a reclaimed view, so it is a programming error and Release panics
// rather than hide it.
func (v *ReadView) Release() {
	remaining := v.refs.Add(-1)
	if remaining < 0 {
		panic("raftkv: ReadView released more times than it was acquired")
	}
	if remaining == 0 {
		close(v.reclaimed)
	}
}

// views holds the currently published ReadView.
//
// The RWMutex is held only for a moment. Readers take it shared to capture the
// view and add their reference; a publisher takes it exclusively to replace the
// view. Because a reader adds its reference while holding the shared lock, a
// publisher can never release the last reference of a view between a reader
// loading it and the reader adding its own reference.
type views struct {
	mu      sync.RWMutex
	current *ReadView
}

// acquire returns the published view with one added reference, and the read
// sequence for this read: the highest sequence whose entry, and every entry
// below it, is visible in the captured view. The caller must call Release on
// the view exactly once.
func (vs *views) acquire() (*ReadView, types.Sequence) {
	vs.mu.RLock()
	view := vs.current
	view.refs.Add(1)
	vs.mu.RUnlock()

	// Everything in the sealed Memtables and SSTables has a lower sequence
	// than anything applied to the active Memtable, and the active Memtable
	// publishes its applied sequence only after the entry is inserted. So the
	// active Memtable's applied sequence is a consistent read sequence for the
	// whole view.
	return view, view.active.LastApplied()
}

// published returns the published view without adding a reference. Only a
// publisher holding Manager.publishMu may use it, to build the next view; the
// view cannot be replaced while that lock is held.
func (vs *views) published() *ReadView {
	vs.mu.RLock()
	defer vs.mu.RUnlock()
	return vs.current
}

// publish installs next as the published view and releases the previous
// view's ownership reference. The previous view is reclaimed now if no reader
// holds it, or later when its last reader releases it.
func (vs *views) publish(next *ReadView) {
	vs.mu.Lock()
	previous := vs.current
	vs.current = next
	if previous != nil {
		previous.Release()
	}
	vs.mu.Unlock()
}
