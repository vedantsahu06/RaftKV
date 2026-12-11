package generation

import (
	"sync"
	"testing"

	"github.com/vedantsahu06/raftkv/internal/memtable"
	"github.com/vedantsahu06/raftkv/internal/sstable"
	"github.com/vedantsahu06/raftkv/internal/types"
)

func newTestMemtable(t *testing.T, generation types.GenerationID, lastApplied types.Sequence) *memtable.Memtable {
	t.Helper()

	table, err := memtable.New(generation, lastApplied, memtable.Config{SwitchThreshold: 1 << 30, HardLimit: 1 << 31})
	if err != nil {
		t.Fatal(err)
	}
	return table
}

func applyEntry(t *testing.T, table *memtable.Memtable, entryType types.EntryType, sequence types.Sequence, key, value string) {
	t.Helper()

	reservation, err := table.Reserve(len(key), len(value))
	if err != nil {
		t.Fatal(err)
	}
	entry := memtable.Entry{Type: entryType, Sequence: sequence, Key: []byte(key), Value: []byte(value)}
	if err := table.Apply(reservation, entry); err != nil {
		t.Fatal(err)
	}
}

func isReclaimed(view *ReadView) bool {
	select {
	case <-view.Reclaimed():
		return true
	default:
		return false
	}
}

// TestReadViewReclaimedOnlyAtZero: a replaced view stays alive while any
// reader holds it, and is reclaimed exactly when the last reference goes.
func TestReadViewReclaimedOnlyAtZero(t *testing.T) {
	var vs views
	first := newReadView(newTestMemtable(t, 1, 0), nil, nil)
	vs.publish(first)

	readerA, _ := vs.acquire()
	readerB, _ := vs.acquire()
	if readerA != first || readerB != first {
		t.Fatal("acquire did not return the published view")
	}

	second := newReadView(newTestMemtable(t, 2, 0), nil, nil)
	vs.publish(second)
	if isReclaimed(first) {
		t.Fatal("old view reclaimed while two readers hold it")
	}

	readerA.Release()
	if isReclaimed(first) {
		t.Fatal("old view reclaimed while one reader holds it")
	}
	readerB.Release()
	if !isReclaimed(first) {
		t.Fatal("old view not reclaimed after its last reader released it")
	}

	// The published view keeps its ownership reference.
	if isReclaimed(second) || second.refs.Load() != 1 {
		t.Fatalf("published view: reclaimed %v, refs %d; want false, 1", isReclaimed(second), second.refs.Load())
	}
}

func TestReadViewWithoutReadersReclaimedAtPublication(t *testing.T) {
	var vs views
	first := newReadView(newTestMemtable(t, 1, 0), nil, nil)
	vs.publish(first)
	vs.publish(newReadView(newTestMemtable(t, 2, 0), nil, nil))

	if !isReclaimed(first) {
		t.Fatal("replaced view with no readers was not reclaimed")
	}
}

func TestReadViewDoubleReleasePanics(t *testing.T) {
	var vs views
	vs.publish(newReadView(newTestMemtable(t, 1, 0), nil, nil))
	view, _ := vs.acquire()
	view.Release()
	view.Release() // drops the ownership reference: count is now zero

	defer func() {
		if recover() == nil {
			t.Fatal("releasing below zero did not panic")
		}
	}()
	view.Release()
}

// TestAcquireBeforeDuringAndAfterPublication covers the three moments a reader
// can arrive relative to a publication.
func TestAcquireBeforeDuringAndAfterPublication(t *testing.T) {
	var vs views
	oldView := newReadView(newTestMemtable(t, 1, 0), nil, nil)
	newView := newReadView(newTestMemtable(t, 2, 0), nil, nil)
	vs.publish(oldView)

	// Before: the reader keeps the old view for its whole read.
	before, _ := vs.acquire()

	// During: the publisher holds the write lock. A reader arriving now
	// cannot finish acquiring until the lock is released, and then it must
	// get the new view.
	vs.mu.Lock()
	duringResult := make(chan *ReadView, 1)
	go func() {
		view, _ := vs.acquire()
		duringResult <- view
	}()
	vs.current = newView
	oldView.Release()
	vs.mu.Unlock()
	during := <-duringResult

	// After.
	after, _ := vs.acquire()

	if before != oldView || during != newView || after != newView {
		t.Fatal("readers got the wrong views")
	}
	if isReclaimed(oldView) {
		t.Fatal("old view reclaimed while the early reader still holds it")
	}
	before.Release()
	during.Release()
	after.Release()
	if !isReclaimed(oldView) {
		t.Fatal("old view not reclaimed after its reader released it")
	}
	if got := newView.refs.Load(); got != 1 {
		t.Fatalf("new view refs = %d after all readers released, want 1", got)
	}
}

// TestReadSequenceIsCapturedAtAcquire: a reader sees every entry at or below
// its captured sequence and nothing applied after it acquired the view.
func TestReadSequenceIsCapturedAtAcquire(t *testing.T) {
	active := newTestMemtable(t, 1, 0)
	var vs views
	vs.publish(newReadView(active, nil, nil))

	applyEntry(t, active, types.EntryTypePut, 1, "a", "1")
	applyEntry(t, active, types.EntryTypePut, 2, "b", "2")

	view, readSequence := vs.acquire()
	defer view.Release()
	if readSequence != 2 {
		t.Fatalf("read sequence = %d, want 2", readSequence)
	}

	applyEntry(t, active, types.EntryTypePut, 3, "c", "3")
	applyEntry(t, active, types.EntryTypePut, 4, "a", "4")

	if entry, found := view.GetFromMemtables([]byte("a"), readSequence); !found || entry.Sequence != 1 {
		t.Fatalf("a = seq %d found %v, want seq 1", entry.Sequence, found)
	}
	if _, found := view.GetFromMemtables([]byte("b"), readSequence); !found {
		t.Fatal("b is not visible at its own sequence")
	}
	if entry, found := view.GetFromMemtables([]byte("c"), readSequence); found {
		t.Fatalf("c (seq %d) is visible although it was applied after acquire", entry.Sequence)
	}
}

// TestGetFromMemtablesLookupOrder: active first, then sealed Memtables newest
// to oldest; a tombstone is returned and hides older values.
func TestGetFromMemtablesLookupOrder(t *testing.T) {
	oldest := newTestMemtable(t, 1, 0)
	applyEntry(t, oldest, types.EntryTypePut, 1, "k", "oldest")
	applyEntry(t, oldest, types.EntryTypePut, 2, "only-oldest", "x")
	applyEntry(t, oldest, types.EntryTypePut, 3, "deleted", "old value")

	newer := newTestMemtable(t, 2, 3)
	applyEntry(t, newer, types.EntryTypePut, 4, "k", "newer")
	applyEntry(t, newer, types.EntryTypeDelete, 5, "deleted", "")

	active := newTestMemtable(t, 3, 5)
	applyEntry(t, active, types.EntryTypePut, 6, "k", "active")

	view := newReadView(active, []*memtable.Memtable{newer, oldest}, nil)

	tests := []struct {
		key          string
		readSequence types.Sequence
		wantFound    bool
		wantSequence types.Sequence
		wantType     types.EntryType
	}{
		{"k", 6, true, 6, types.EntryTypePut},
		{"k", 5, true, 4, types.EntryTypePut}, // active only has a newer version
		{"k", 3, true, 1, types.EntryTypePut},
		{"only-oldest", 6, true, 2, types.EntryTypePut},
		{"deleted", 6, true, 5, types.EntryTypeDelete}, // the old value must not reappear
		{"deleted", 4, true, 3, types.EntryTypePut},
		{"missing", 6, false, 0, 0},
	}
	for _, tt := range tests {
		entry, found := view.GetFromMemtables([]byte(tt.key), tt.readSequence)
		if found != tt.wantFound || entry.Sequence != tt.wantSequence || entry.Type != tt.wantType {
			t.Errorf("GetFromMemtables(%q, %d) = {%s seq %d} found %v; want {%s seq %d} found %v",
				tt.key, tt.readSequence, entry.Type, entry.Sequence, found, tt.wantType, tt.wantSequence, tt.wantFound)
		}
	}
}

// TestReadersNeverSeeMixedState publishes views the way a flush will: a sealed
// Memtable is replaced by the SSTable made from it. Every reader must see the
// data source exactly once, either as the Memtable or as the SSTable. All
// views except the published one must be reclaimed at the end.
func TestReadersNeverSeeMixedState(t *testing.T) {
	active := newTestMemtable(t, 2, 0)
	sealed := newTestMemtable(t, 1, 0)
	table := sstable.Metadata{ID: 7, SourceWALSegmentID: sealed.Generation()}

	withMemtable := func() *ReadView { return newReadView(active, []*memtable.Memtable{sealed}, nil) }
	withTable := func() *ReadView { return newReadView(active, nil, []sstable.Metadata{table}) }

	var vs views
	vs.publish(withMemtable())

	var published []*ReadView
	var readers sync.WaitGroup
	stop := make(chan struct{})
	for range 8 {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				view, _ := vs.acquire()
				inMemtables := len(view.Immutables()) == 1 && view.Immutables()[0] == sealed
				inTables := len(view.Tables()) == 1 && view.Tables()[0].ID == table.ID
				if inMemtables == inTables {
					t.Errorf("view has the sealed data in Memtables=%v and SSTables=%v", inMemtables, inTables)
				}
				if isReclaimed(view) {
					t.Error("reader holds a reclaimed view")
				}
				view.Release()
			}
		}()
	}

	for i := range 2_000 {
		next := withMemtable()
		if i%2 == 0 {
			next = withTable()
		}
		published = append(published, next)
		vs.publish(next)
	}
	close(stop)
	readers.Wait()

	last := published[len(published)-1]
	for i, view := range published[:len(published)-1] {
		if !isReclaimed(view) {
			t.Fatalf("view %d leaked: refs %d after every reader finished", i, view.refs.Load())
		}
	}
	if isReclaimed(last) || last.refs.Load() != 1 {
		t.Fatalf("published view: reclaimed %v, refs %d; want false, 1", isReclaimed(last), last.refs.Load())
	}
}
