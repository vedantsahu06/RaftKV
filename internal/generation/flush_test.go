package generation

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
	"weak"

	"github.com/vedantsahu06/raftkv/internal/kverr"
	"github.com/vedantsahu06/raftkv/internal/manifest"
	"github.com/vedantsahu06/raftkv/internal/recovery"
	"github.com/vedantsahu06/raftkv/internal/sstable"
	"github.com/vedantsahu06/raftkv/internal/types"
	"github.com/vedantsahu06/raftkv/internal/wal"
)

func flush(t *testing.T, m *Manager) {
	t.Helper()

	if err := m.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
}

// requireViewTables checks the source generation of every table in the view.
func requireViewTables(t *testing.T, m *Manager, wantSources ...types.SegmentID) {
	t.Helper()

	view, _ := m.Acquire()
	defer view.Release()

	var got []types.SegmentID
	for _, table := range view.Tables() {
		got = append(got, table.SourceWALSegmentID)
	}
	if !slices.Equal(got, wantSources) {
		t.Fatalf("view table sources = %v, want %v", got, wantSources)
	}
}

// recoveredWrites runs recovery on the files on disk and returns every
// recovered write as "key=value", by sequence. It fails the test if a sequence
// appears twice.
func recoveredWrites(t *testing.T, env *testEnv) map[types.Sequence]string {
	t.Helper()

	result, err := recovery.Recover(env.disk, env.layout)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}

	writes := make(map[types.Sequence]string)
	add := func(sequence types.Sequence, key, value []byte) {
		if _, exists := writes[sequence]; exists {
			t.Fatalf("sequence %d is recovered twice", sequence)
		}
		writes[sequence] = string(key) + "=" + string(value)
	}
	for _, table := range result.Manifest.SSTables {
		for _, entry := range env.tableEntries(table) {
			add(entry.Sequence, entry.Key, entry.Value)
		}
	}
	for _, gen := range result.Generations {
		for _, record := range gen.Records {
			add(record.Sequence, record.Key, record.Value)
		}
	}
	return writes
}

func requireWrites(t *testing.T, got, want map[types.Sequence]string) {
	t.Helper()

	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("recovered writes = %v, want %v", got, want)
	}
}

// TestFlushPublishesSealedGeneration follows one flush from start to end:
// SSTable, Manifest, ReadView, then WAL deletion.
func TestFlushPublishesSealedGeneration(t *testing.T) {
	env := newTestEnv(t)
	m := env.open(env.config())

	put(t, m, "a", "1")
	put(t, m, "b", "2")
	put(t, m, "a", "3") // a second version of "a"
	forceSwitch(t, m)
	put(t, m, "c", "4") // generation 2 stays active

	// A reader that started before the flush keeps its view.
	oldView, oldReadSequence := m.Acquire()

	flush(t, m)

	// One Manifest, listing one SSTable built from generation 1.
	if versions := env.manifestVersions(); !slices.Equal(versions, []types.ManifestVersion{1}) {
		t.Fatalf("Manifest versions = %v, want [1]", versions)
	}
	state := env.readManifest(1)
	if state.FlushedThroughSeq != 3 || state.NextSSTableID != 2 || len(state.SSTables) != 1 {
		t.Fatalf("Manifest = %+v, want FlushedThroughSeq 3, NextSSTableID 2, one SSTable", state)
	}
	table := state.SSTables[0]
	if table.ID != 1 || table.SourceWALSegmentID != 1 || table.MinSequence != 1 || table.MaxSequence != 3 {
		t.Fatalf("SSTable = %+v, want ID 1 from generation 1 with sequences 1..3", table)
	}

	// The SSTable holds every version, in key order and newest first.
	var got []string
	for _, entry := range env.tableEntries(table) {
		got = append(got, fmt.Sprintf("%s@%d=%s", entry.Key, entry.Sequence, entry.Value))
	}
	if want := []string{"a@3=3", "a@1=1", "b@2=2"}; !slices.Equal(got, want) {
		t.Fatalf("SSTable entries = %v, want %v", got, want)
	}

	// The new view has the SSTable instead of the Memtable.
	requireView(t, m, 2)
	requireViewTables(t, m, 1)

	// The old view is unchanged and still reads from the flushed Memtable.
	if len(oldView.Immutables()) != 1 || len(oldView.Tables()) != 0 {
		t.Fatalf("old view changed: %d immutables, %d tables", len(oldView.Immutables()), len(oldView.Tables()))
	}
	entry, found := oldView.GetFromMemtables([]byte("a"), oldReadSequence)
	if !found || string(entry.Value) != "3" {
		t.Fatalf("old view Get(a) = %q, %v; want 3", entry.Value, found)
	}
	oldView.Release()
	select {
	case <-oldView.Reclaimed():
	default:
		t.Fatal("old view was not reclaimed after its last release")
	}

	// The only Manifest covers generation 1, so its WAL segment is deleted.
	env.requireNotExist(env.walPath(1))
	env.requireExists(env.walPath(2))
}

func TestFlushPublishesGenerationsInSealOrder(t *testing.T) {
	env := newTestEnv(t)
	m := env.open(env.config())

	put(t, m, "a", "1")
	put(t, m, "b", "2")
	forceSwitch(t, m)
	put(t, m, "c", "3")
	forceSwitch(t, m)
	put(t, m, "d", "4")
	put(t, m, "e", "5")
	put(t, m, "f", "6")
	forceSwitch(t, m)
	requireView(t, m, 4, 3, 2, 1)

	flush(t, m)

	// One Manifest version per generation, each extending the previous one.
	if versions := env.manifestVersions(); !slices.Equal(versions, []types.ManifestVersion{1, 2, 3}) {
		t.Fatalf("Manifest versions = %v, want [1 2 3]", versions)
	}
	wantRanges := [][2]types.Sequence{{1, 2}, {3, 3}, {4, 6}}
	for version := 1; version <= 3; version++ {
		state := env.readManifest(types.ManifestVersion(version))
		if len(state.SSTables) != version {
			t.Fatalf("Manifest %d lists %d SSTables, want %d", version, len(state.SSTables), version)
		}
		if state.FlushedThroughSeq != wantRanges[version-1][1] {
			t.Fatalf("Manifest %d FlushedThroughSeq = %d, want %d", version, state.FlushedThroughSeq, wantRanges[version-1][1])
		}
		for i, table := range state.SSTables {
			if table.ID != types.SSTableID(i+1) || table.SourceWALSegmentID != types.SegmentID(i+1) ||
				table.MinSequence != wantRanges[i][0] || table.MaxSequence != wantRanges[i][1] {
				t.Fatalf("Manifest %d table %d = %+v, want generation %d with sequences %v", version, i, table, i+1, wantRanges[i])
			}
		}
	}

	requireView(t, m, 4)
	requireViewTables(t, m, 1, 2, 3)

	// The oldest Manifest (version 1) covers only generation 1.
	env.requireNotExist(env.walPath(1))
	env.requireExists(env.walPath(2))
	env.requireExists(env.walPath(3))
	env.requireExists(env.walPath(4))
}

// TestWALDeletionWaitsForOldestRetainedManifest: a WAL segment is deleted only
// when the oldest Manifest still on disk covers it, and Manifest cleanup keeps
// three versions.
func TestWALDeletionWaitsForOldestRetainedManifest(t *testing.T) {
	env := newTestEnv(t)

	// Version 1 is the empty Manifest of a new database. It covers nothing.
	publisher, err := manifest.NewPublisher(env.disk, env.layout.Manifest)
	if err != nil {
		t.Fatal(err)
	}
	first, err := publisher.Publish(emptyState())
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	m, err := Open(env.fs, env.config(), 1, 0, first, 1, nil, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { m.Close() })

	flushOneGeneration := func(key string) {
		t.Helper()
		put(t, m, key, "v")
		forceSwitch(t, m)
		flush(t, m)
	}

	// Generation 1 is in version 2, but version 1 still needs its WAL.
	flushOneGeneration("a")
	requireVersions(t, env, 1, 2)
	env.requireExists(env.walPath(1))

	flushOneGeneration("b")
	requireVersions(t, env, 1, 2, 3)
	env.requireExists(env.walPath(1))
	env.requireExists(env.walPath(2))

	// A fourth version: cleanup deletes version 1. The oldest retained version
	// is now 2, which covers generation 1 only.
	flushOneGeneration("c")
	requireVersions(t, env, 2, 3, 4)
	env.requireNotExist(env.walPath(1))
	env.requireExists(env.walPath(2))
	env.requireExists(env.walPath(3))

	flushOneGeneration("d")
	requireVersions(t, env, 3, 4, 5)
	env.requireNotExist(env.walPath(2))
	env.requireExists(env.walPath(3))
	env.requireExists(env.walPath(4))

	// Every write is still recoverable from what is left.
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	requireWrites(t, recoveredWrites(t, env), map[types.Sequence]string{1: "a=v", 2: "b=v", 3: "c=v", 4: "d=v"})
}

func requireVersions(t *testing.T, env *testEnv, want ...types.ManifestVersion) {
	t.Helper()

	if got := env.manifestVersions(); !slices.Equal(got, want) {
		t.Fatalf("Manifest versions = %v, want %v", got, want)
	}
}

func TestFlushWithNothingSealedPublishesNothing(t *testing.T) {
	env := newTestEnv(t)
	m := env.open(env.config())
	put(t, m, "a", "1") // the active generation is never flushed

	flush(t, m)

	requireVersions(t, env)
	if names := env.sstableNames(); len(names) != 0 {
		t.Fatalf("SSTable directory = %v, want empty", names)
	}
	requireView(t, m, 1)
}

// TestFlushEmptyGeneration: an empty generation produces no SSTable and no
// Manifest, and its WAL segment is kept.
func TestFlushEmptyGeneration(t *testing.T) {
	env := newTestEnv(t)
	m := env.open(env.config())

	forceSwitch(t, m) // generation 1 has no records
	put(t, m, "a", "1")
	forceSwitch(t, m)
	requireView(t, m, 3, 2, 1)

	flush(t, m)

	requireVersions(t, env, 1)
	state := env.readManifest(1)
	if len(state.SSTables) != 1 || state.SSTables[0].SourceWALSegmentID != 2 || state.SSTables[0].ID != 1 {
		t.Fatalf("Manifest SSTables = %+v, want one SSTable with ID 1 from generation 2", state.SSTables)
	}
	requireView(t, m, 3)
	requireViewTables(t, m, 2)

	// No deletion rule applies to an empty generation, so its segment stays.
	env.requireExists(env.walPath(1))
	env.requireNotExist(env.walPath(2))
}

// TestFlushPublicationFailureRetainsEverything: if the Manifest cannot be
// published, the SSTable, the Memtable and the WAL segment are all kept, and
// the retry publishes the same SSTable (D-045).
func TestFlushPublicationFailureRetainsEverything(t *testing.T) {
	env := newTestEnv(t)
	m := env.open(env.config())

	put(t, m, "a", "1")
	put(t, m, "b", "2")
	forceSwitch(t, m)

	env.fs.failOn("rename", "MANIFEST-")
	err := m.Flush()
	if !errors.Is(err, errInjected) || errors.Is(err, ErrCleanup) {
		t.Fatalf("Flush = %v, want the injected publication failure", err)
	}

	requireVersions(t, env)
	if names := env.sstableNames(); !slices.Equal(names, []string{"sstable-000001.sst"}) {
		t.Fatalf("SSTable directory = %v, want the built table", names)
	}
	requireView(t, m, 2, 1) // the Memtable is still readable
	requireViewTables(t, m)
	env.requireExists(env.walPath(1))

	// A flush failure does not stop writes.
	put(t, m, "c", "3")

	env.fs.clearFailOn()
	flush(t, m)

	requireVersions(t, env, 1)
	state := env.readManifest(1)
	if len(state.SSTables) != 1 || state.SSTables[0].ID != 1 || state.NextSSTableID != 2 {
		t.Fatalf("Manifest = %+v, want the same SSTable 1 and NextSSTableID 2", state)
	}
	if names := env.sstableNames(); !slices.Equal(names, []string{"sstable-000001.sst"}) {
		t.Fatalf("SSTable directory = %v, want no second table", names)
	}
	requireView(t, m, 2)
	requireViewTables(t, m, 1)
	env.requireNotExist(env.walPath(1))
}

// TestFlushCreationFailureUsesNewID: an SSTable ID is never reused, even when
// its creation failed and left only a temporary file.
func TestFlushCreationFailureUsesNewID(t *testing.T) {
	env := newTestEnv(t)
	m := env.open(env.config())

	put(t, m, "a", "1")
	forceSwitch(t, m)

	env.fs.failOn("rename", "sstable-")
	if err := m.Flush(); !errors.Is(err, errInjected) {
		t.Fatalf("Flush = %v, want the injected creation failure", err)
	}
	requireVersions(t, env)
	requireView(t, m, 2, 1)

	env.fs.clearFailOn()
	flush(t, m)

	state := env.readManifest(1)
	if len(state.SSTables) != 1 || state.SSTables[0].ID != 2 || state.NextSSTableID != 3 {
		t.Fatalf("Manifest = %+v, want SSTable 2 and NextSSTableID 3", state)
	}
	// The failed attempt's temporary file is kept for diagnosis.
	if names := env.sstableNames(); !slices.Equal(names, []string{"sstable-000001.sst.tmp", "sstable-000002.sst"}) {
		t.Fatalf("SSTable directory = %v", names)
	}
}

// TestFlushDeletesOrphanSSTable: a final SSTable that never got published is
// deleted by cleanup once a later Manifest is durable.
func TestFlushDeletesOrphanSSTable(t *testing.T) {
	env := newTestEnv(t)
	m := env.open(env.config())

	put(t, m, "a", "1")
	forceSwitch(t, m)

	// The rename succeeds but its directory Sync fails: sstable-000001.sst
	// exists but is not confirmed, so it is an orphan.
	env.fs.failOn("syncdir", env.layout.SSTables)
	if err := m.Flush(); !errors.Is(err, errInjected) {
		t.Fatalf("Flush = %v, want the injected failure", err)
	}
	if names := env.sstableNames(); !slices.Equal(names, []string{"sstable-000001.sst"}) {
		t.Fatalf("SSTable directory = %v, want the orphan", names)
	}

	env.fs.clearFailOn()
	flush(t, m)

	if names := env.sstableNames(); !slices.Equal(names, []string{"sstable-000002.sst"}) {
		t.Fatalf("SSTable directory = %v, want only the published table", names)
	}
	requireViewTables(t, m, 1)
}

// TestWALDeletionFailureDoesNotStopWrites: a failed WAL deletion is a cleanup
// failure. The segment is kept, writes go on, and the next Flush retries.
func TestWALDeletionFailureDoesNotStopWrites(t *testing.T) {
	env := newTestEnv(t)
	m := env.open(env.config())

	put(t, m, "a", "1")
	forceSwitch(t, m)

	env.fs.failOn("remove", "wal-")
	err := m.Flush()
	if !errors.Is(err, ErrCleanup) || !errors.Is(err, errInjected) {
		t.Fatalf("Flush = %v, want ErrCleanup with the injected failure", err)
	}
	requireVersions(t, env, 1) // the flush itself succeeded
	requireViewTables(t, m, 1)
	env.requireExists(env.walPath(1))
	// The registry keeps the exact metadata for the retry.
	requirePendingDeletion(t, m, wal.SegmentInfo{ID: 1, MinSequence: 1, MaxSequence: 1, Sealed: true})

	put(t, m, "b", "2")

	env.fs.clearFailOn()
	flush(t, m)
	env.requireNotExist(env.walPath(1))
	requirePendingDeletion(t, m)
}

// TestCrashDuringWALDeletionIsRetried: the segment was unlinked but the
// directory Sync failed, so the deletion may not be durable. The retry only
// has to finish the directory Sync.
func TestCrashDuringWALDeletionIsRetried(t *testing.T) {
	env := newTestEnv(t)
	m := env.open(env.config())

	put(t, m, "a", "1")
	forceSwitch(t, m)
	put(t, m, "b", "2")

	env.fs.failOn("syncdir", env.layout.WAL)
	if err := m.Flush(); !errors.Is(err, ErrCleanup) {
		t.Fatalf("Flush = %v, want ErrCleanup", err)
	}
	env.requireNotExist(env.walPath(1))
	// The unlink is not durable yet, so the entry stays for the retry.
	requirePendingDeletion(t, m, wal.SegmentInfo{ID: 1, MinSequence: 1, MaxSequence: 1, Sealed: true})

	env.fs.clearFailOn()
	flush(t, m)
	// The retry synced the directory, so the entry is gone.
	requirePendingDeletion(t, m)

	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	requireWrites(t, recoveredWrites(t, env), map[types.Sequence]string{1: "a=1", 2: "b=2"})
}

func TestFlushRejectedAfterFailStop(t *testing.T) {
	env := newTestEnv(t)
	m := env.open(env.config())

	put(t, m, "a", "1")
	forceSwitch(t, m)

	env.fs.failOn("file.sync", "wal-")
	if _, err := m.Write(t.Context(), types.EntryTypePut, []byte("b"), []byte("2")); !errors.Is(err, kverr.ErrFailed) {
		t.Fatalf("Write = %v, want ErrFailed", err)
	}
	env.fs.clearFailOn()

	if err := m.Flush(); !errors.Is(err, kverr.ErrFailed) {
		t.Fatalf("Flush after fail-stop = %v, want ErrFailed", err)
	}
	requireVersions(t, env)
}

// TestFlushContinuesPublishedState: after a restart from a published Manifest,
// the next SSTable gets the next ID and continues the flushed prefix.
func TestFlushContinuesPublishedState(t *testing.T) {
	env := newTestEnv(t)
	m := env.open(env.config())
	put(t, m, "a", "1")
	forceSwitch(t, m)
	flush(t, m)
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	result, err := recovery.Recover(env.disk, env.layout)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	reopened, err := Open(env.fs, env.config(), result.NextSegmentID, result.NextSequence-1, result.Manifest, result.NextSSTableID, result.FlushedSegments, result.Generations)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { reopened.Close() })

	put(t, reopened, "b", "2")
	forceSwitch(t, reopened)
	flush(t, reopened)

	state := env.readManifest(2)
	if len(state.SSTables) != 2 || state.SSTables[1].ID != 2 || state.SSTables[1].MinSequence != 2 || state.FlushedThroughSeq != 2 {
		t.Fatalf("Manifest = %+v, want a second SSTable with ID 2 starting at sequence 2", state)
	}
	requireViewTables(t, reopened, 1, result.NextSegmentID)
}

// TestFlushedTablesPassFullValidation checks that every published table passes
// the same full validation that recovery uses.
func TestFlushedTablesPassFullValidation(t *testing.T) {
	env := newTestEnv(t)
	m := env.open(env.config())
	for i := range 50 {
		put(t, m, fmt.Sprintf("key-%03d", i%20), fmt.Sprintf("value-%d", i))
	}
	forceSwitch(t, m)
	flush(t, m)

	state := env.readManifest(1)
	for _, table := range state.SSTables {
		path := filepath.Join(env.layout.SSTables, table.Filename)
		if _, err := sstable.ValidateFile(env.disk, path, &table); err != nil {
			t.Fatalf("ValidateFile(%s): %v", table.Filename, err)
		}
		if len(env.tableEntries(table)) != 50 {
			t.Fatalf("table holds %d entries, want all 50 versions", len(env.tableEntries(table)))
		}
	}
}

// requirePendingDeletion checks the pending-deletion registry. flushMu
// protects it, so the test takes the lock like Flush does.
func requirePendingDeletion(t *testing.T, m *Manager, want ...wal.SegmentInfo) {
	t.Helper()

	m.flushMu.Lock()
	got := slices.Clone(m.pendingDeletion)
	m.flushMu.Unlock()
	if !slices.Equal(got, want) {
		t.Fatalf("pending deletions = %+v, want %+v", got, want)
	}
}

// openWithEmptyManifest publishes the empty Manifest version 1 of a new
// database and opens a Manager on it. Version 1 covers nothing, so it holds
// back WAL deletion until Manifest cleanup removes it.
func openWithEmptyManifest(t *testing.T, env *testEnv) *Manager {
	t.Helper()

	publisher, err := manifest.NewPublisher(env.disk, env.layout.Manifest)
	if err != nil {
		t.Fatal(err)
	}
	first, err := publisher.Publish(emptyState())
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	m, err := Open(env.fs, env.config(), 1, 0, first, 1, nil, nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { m.Close() })
	return m
}

// TestPendingDeletionSurvivesGenerationRelease: after a flush, the generation
// is forgotten and its Memtable is freed, while the segment's metadata waits
// in the registry.
func TestPendingDeletionSurvivesGenerationRelease(t *testing.T) {
	env := newTestEnv(t)
	m := openWithEmptyManifest(t, env)

	put(t, m, "a", "1")
	put(t, m, "b", "2")
	flushedMemtable := weak.Make(m.views.published().Active())
	forceSwitch(t, m)
	flush(t, m)

	// Version 1 still needs segment 1, so it waits.
	env.requireExists(env.walPath(1))
	requirePendingDeletion(t, m, wal.SegmentInfo{ID: 1, MinSequence: 1, MaxSequence: 2, Sealed: true})
	m.sealedMu.Lock()
	sealed := len(m.sealed)
	m.sealedMu.Unlock()
	if sealed != 0 {
		t.Fatalf("%d sealed generations kept after the flush, want 0", sealed)
	}

	// No ReadView holds the flushed Memtable any more, and neither does the
	// registry, so the garbage collector frees it.
	runtime.GC()
	if flushedMemtable.Value() != nil {
		t.Fatal("the flushed Memtable is still reachable after the flush")
	}
}

// TestRestartRebuildsPendingDeletion: a segment waits for deletion, the
// database restarts, recovery rebuilds the segment's metadata from its
// records, and the segment is deleted exactly when the oldest retained
// Manifest covers it, never earlier.
func TestRestartRebuildsPendingDeletion(t *testing.T) {
	env := newTestEnv(t)
	m := openWithEmptyManifest(t, env)
	put(t, m, "a", "1")
	forceSwitch(t, m)
	flush(t, m) // Manifest version 2; version 1 still needs segment 1
	env.requireExists(env.walPath(1))
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	result, err := recovery.Recover(env.disk, env.layout)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	segment := wal.SegmentInfo{ID: 1, MinSequence: 1, MaxSequence: 1, Sealed: true}
	if len(result.FlushedSegments) != 1 || result.FlushedSegments[0] != segment {
		t.Fatalf("recovered FlushedSegments = %+v, want %+v", result.FlushedSegments, segment)
	}

	reopened, err := Open(env.fs, env.config(), result.NextSegmentID, result.NextSequence-1, result.Manifest, result.NextSSTableID, result.FlushedSegments, result.Generations)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { reopened.Close() })
	requirePendingDeletion(t, reopened, segment)

	// Cleanup runs, but version 1 is still on disk: no premature deletion.
	flush(t, reopened)
	env.requireExists(env.walPath(1))

	put(t, reopened, "b", "2")
	forceSwitch(t, reopened)
	flush(t, reopened) // versions 1, 2, 3
	env.requireExists(env.walPath(1))
	requireVersions(t, env, 1, 2, 3)

	put(t, reopened, "c", "3")
	forceSwitch(t, reopened)
	flush(t, reopened) // version 4; cleanup removes version 1
	requireVersions(t, env, 2, 3, 4)
	env.requireNotExist(env.walPath(1))

	if err := reopened.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	requireWrites(t, recoveredWrites(t, env), map[types.Sequence]string{1: "a=1", 2: "b=2", 3: "c=3"})
}

// TestOpenRejectsInvalidPendingDeletion: a recovered entry must have the same
// guarantees as one made by a flush.
func TestOpenRejectsInvalidPendingDeletion(t *testing.T) {
	state := publishedTestState(10) // SSTable 1 from segment 1 holds 1..10
	tests := []struct {
		name    string
		segment wal.SegmentInfo
	}{
		{"not sealed", wal.SegmentInfo{ID: 1, MinSequence: 1, MaxSequence: 10}},
		{"empty", wal.SegmentInfo{ID: 1, Sealed: true}},
		{"not older than the active segment", wal.SegmentInfo{ID: 5, MinSequence: 1, MaxSequence: 10, Sealed: true}},
		{"no SSTable for the segment", wal.SegmentInfo{ID: 2, MinSequence: 1, MaxSequence: 10, Sealed: true}},
		{"range differs from the SSTable", wal.SegmentInfo{ID: 1, MinSequence: 1, MaxSequence: 9, Sealed: true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			env := newTestEnv(t)
			_, err := Open(env.fs, env.config(), 5, 10, state, 2, []wal.SegmentInfo{test.segment}, nil)
			if !errors.Is(err, kverr.ErrInvalidArgument) {
				t.Fatalf("Open = %v, want ErrInvalidArgument", err)
			}
			if ids := env.segments(); len(ids) != 0 {
				t.Fatalf("segments after rejected Open = %v, want none", ids)
			}
		})
	}
}

// TestFailedSSTableCreationIDSurvivesRestart: the ID of a creation that failed
// is never handed out again, even after a restart.
func TestFailedSSTableCreationIDSurvivesRestart(t *testing.T) {
	env := newTestEnv(t)
	m := env.open(env.config())
	put(t, m, "a", "1")
	forceSwitch(t, m)

	env.fs.failOn("rename", "sstable-")
	if err := m.Flush(); !errors.Is(err, errInjected) {
		t.Fatalf("Flush = %v, want the injected creation failure", err)
	}
	env.fs.clearFailOn()
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	result, err := recovery.Recover(env.disk, env.layout)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if result.NextSSTableID != 2 {
		t.Fatalf("NextSSTableID after restart = %d, want 2: ID 1 was consumed by the failed creation", result.NextSSTableID)
	}
}

// TestCrashAfterWALUnlinkBeforeDirectorySync: segment 1 is authorized for
// deletion and unlinked, the WAL directory Sync fails, and the process stops.
// The unlink was not durable, so after the restart the file may be gone or
// may have come back. Both outcomes must recover every write and must keep
// the deletion rules.
func TestCrashAfterWALUnlinkBeforeDirectorySync(t *testing.T) {
	segment1 := wal.SegmentInfo{ID: 1, MinSequence: 1, MaxSequence: 1, Sealed: true}

	for _, reappears := range []bool{false, true} {
		name := "WAL stays missing"
		if reappears {
			name = "WAL reappears"
		}
		t.Run(name, func(t *testing.T) {
			env := newTestEnv(t)
			m := env.open(env.config())
			put(t, m, "a", "1")
			forceSwitch(t, m)
			put(t, m, "b", "2")
			walBytes, err := os.ReadFile(env.walPath(1))
			if err != nil {
				t.Fatal(err)
			}

			env.fs.failOn("syncdir", env.layout.WAL)
			if err := m.Flush(); !errors.Is(err, ErrCleanup) {
				t.Fatalf("Flush = %v, want ErrCleanup", err)
			}
			env.requireNotExist(env.walPath(1))
			requirePendingDeletion(t, m, segment1)

			// The crash. Close changes nothing in segment 1; the registry,
			// which lives in memory, is lost.
			if err := m.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			env.fs.clearFailOn()
			if reappears {
				if err := os.WriteFile(env.walPath(1), walBytes, 0o644); err != nil {
					t.Fatal(err)
				}
			}

			result, err := recovery.Recover(env.disk, env.layout)
			if err != nil {
				t.Fatalf("Recover: %v", err)
			}
			// Either way nothing from segment 1 is replayed: its records are in
			// the published SSTable. Segment 2 is still unflushed.
			if len(result.Generations) != 1 || result.Generations[0].SegmentID != 2 {
				t.Fatalf("Generations = %+v, want only segment 2", result.Generations)
			}
			var wantPending []wal.SegmentInfo
			if reappears {
				// A reappeared segment is scanned normally and waits for
				// deletion again.
				wantPending = []wal.SegmentInfo{segment1}
			}
			if !slices.Equal(result.FlushedSegments, wantPending) {
				t.Fatalf("FlushedSegments = %+v, want %+v", result.FlushedSegments, wantPending)
			}

			// The restart rebuilds generation 2 as a sealed Memtable. The flush
			// publishes it, and its cleanup deletes a reappeared segment again.
			// Segment 2 stays: Manifest version 1 does not cover it.
			reopened, err := Open(env.fs, env.config(), result.NextSegmentID, result.NextSequence-1, result.Manifest, result.NextSSTableID, result.FlushedSegments, result.Generations)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			t.Cleanup(func() { reopened.Close() })
			flush(t, reopened)
			env.requireNotExist(env.walPath(1))
			// Segment 1 is done; segment 2 is published and now waits.
			requirePendingDeletion(t, reopened, wal.SegmentInfo{ID: 2, MinSequence: 2, MaxSequence: 2, Sealed: true})
			env.requireExists(env.walPath(2))
			if err := reopened.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			requireWrites(t, recoveredWrites(t, env), map[types.Sequence]string{1: "a=1", 2: "b=2"})
		})
	}
}
