package generation

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"slices"

	"github.com/vedantsahu06/raftkv/internal/manifest"
	"github.com/vedantsahu06/raftkv/internal/memtable"
	"github.com/vedantsahu06/raftkv/internal/sstable"
	"github.com/vedantsahu06/raftkv/internal/types"
	"github.com/vedantsahu06/raftkv/internal/wal"
)

// ErrCleanup reports that deleting files that are no longer needed failed.
// Every flush before it succeeded. The files are kept, which is always safe,
// and the next Flush tries again (D-062).
var ErrCleanup = errors.New("raftkv: cleanup of obsolete files failed")

// Flush publishes every sealed generation as an SSTable, oldest first, and
// then deletes files that no retained Manifest needs.
//
// For each sealed generation (CONCURRENCY_AND_LIFECYCLE.md §7):
//
//  1. build the SSTable: write, Sync, validate, rename, directory Sync;
//  2. durably publish a Manifest that lists it and advances FlushedThroughSeq;
//  3. publish a ReadView that has the SSTable instead of the Memtable.
//
// A generation with no records produces no SSTable and no Manifest; its
// Memtable is only dropped from the view, and its WAL segment is kept.
//
// If a step fails, Flush stops and returns the error. The failed generation
// keeps its Memtable and WAL segment, and an SSTable that was already built is
// kept for the retry, so the next Flush continues where this one stopped. A
// flush failure does not fail the write path.
//
// When every sealed generation is published, cleanup runs. Its failure is
// returned wrapped in ErrCleanup.
func (m *Manager) Flush() error {
	m.flushMu.Lock()
	defer m.flushMu.Unlock()

	if err := m.failureErr(); err != nil {
		return err
	}

	for {
		gen := m.oldestSealed()
		if gen == nil {
			break
		}
		if err := m.flushGeneration(gen); err != nil {
			// Cleanup is skipped: it may run only after the newest Manifest
			// publication succeeded, and this one may have left an
			// unconfirmed Manifest file behind.
			return fmt.Errorf("flush generation %d: %w", gen.id, err)
		}
	}

	if err := m.cleanup(); err != nil {
		return fmt.Errorf("%w: %w", ErrCleanup, err)
	}
	return nil
}

// flushGeneration publishes one sealed generation. flushMu must be held, and
// gen must be the oldest sealed generation.
func (m *Manager) flushGeneration(gen *generation) error {
	if gen.memtable.Len() == 0 {
		// An empty generation has nothing to publish. Dropping its Memtable
		// from the view changes no read result.
		m.publishFlushedView(gen.memtable, nil)
		m.removeOldestSealed()
		return nil
	}

	if gen.table == nil {
		table, err := m.buildTable(gen)
		if err != nil {
			return err
		}
		gen.table = &table
	}
	table := *gen.table

	// The SSTable must continue the published prefix exactly. Publishing in
	// seal order keeps FlushedThroughSeq a contiguous prefix (D-069).
	if table.SourceWALSegmentID != gen.id {
		return fmt.Errorf("SSTable %d claims generation %d, want %d", table.ID, table.SourceWALSegmentID, gen.id)
	}
	if table.MinSequence != m.state.FlushedThroughSeq+1 || table.MaxSequence != gen.memtable.LastApplied() {
		return fmt.Errorf(
			"SSTable %d holds sequences %d..%d, want %d..%d",
			table.ID,
			table.MinSequence,
			table.MaxSequence,
			m.state.FlushedThroughSeq+1,
			gen.memtable.LastApplied(),
		)
	}
	// The exact generation mapping: the WAL segment must hold exactly the
	// records of this SSTable. Its metadata is what the WAL deletion of this
	// generation will later be checked against.
	segment := gen.segmentInfo()
	if !segment.Sealed || segment.MinSequence != table.MinSequence || segment.MaxSequence != table.MaxSequence {
		return fmt.Errorf("WAL segment %+v does not match SSTable %d with sequences %d..%d", segment, table.ID, table.MinSequence, table.MaxSequence)
	}

	// The next Manifest is the current one plus this SSTable. Version zero
	// lets the publisher choose the next unused version.
	next := m.state.Clone()
	next.Version = 0
	next.FlushedThroughSeq = table.MaxSequence
	next.NextSSTableID = m.nextSSTableID
	next.SSTables = append(next.SSTables, table.Clone())

	published, err := m.publisher.Publish(next)
	if err != nil {
		// The SSTable, the Memtable and the WAL segment are all kept (D-045).
		return fmt.Errorf("publish Manifest with SSTable %d: %w", table.ID, err)
	}
	m.state = published

	// Only now, after durable publication, may readers stop using the
	// Memtable (D-041).
	m.publishFlushedView(gen.memtable, &table)

	// The Manager forgets the generation: its Memtable, writer and Segment are
	// freed once no ReadView holds them. Only the plain segment metadata stays,
	// in the pending-deletion registry.
	m.removeOldestSealed()
	m.pendingDeletion = append(m.pendingDeletion, segment)
	return nil
}

// buildTable writes the SSTable of one sealed generation. flushMu must be held.
func (m *Manager) buildTable(gen *generation) (sstable.Metadata, error) {
	iterator, err := gen.memtable.NewIterator()
	if err != nil {
		return sstable.Metadata{}, err
	}

	id := m.nextSSTableID
	if id > sstable.MaxID {
		return sstable.Metadata{}, sstable.ErrIDExhausted
	}
	// The ID is used up even if creation fails: a file with this name may now
	// exist, and an existing SSTable file is never overwritten.
	m.nextSSTableID++

	// The Memtable iterator already returns entries in SSTable order: key
	// ascending, then sequence descending.
	next := func() (sstable.Entry, bool, error) {
		entry, ok := iterator.Next()
		if !ok {
			return sstable.Entry{}, true, nil
		}
		return sstable.Entry{
			Type:     entry.Type,
			Sequence: entry.Sequence,
			Key:      entry.Key,
			Value:    entry.Value,
		}, false, nil
	}

	options := sstable.CreationOptions{ID: id, SourceWALSegmentID: gen.id}
	table, err := sstable.Create(m.fsys, m.config.SSTableDir, options, next)
	if err != nil {
		return sstable.Metadata{}, fmt.Errorf("create SSTable %d: %w", id, err)
	}
	return table, nil
}

// publishFlushedView publishes a view without the flushed Memtable and, if
// table is not nil, with its SSTable. The old view keeps the Memtable for the
// readers that still hold it.
func (m *Manager) publishFlushedView(flushed *memtable.Memtable, table *sstable.Metadata) {
	m.publishMu.Lock()
	defer m.publishMu.Unlock()

	current := m.views.published()

	immutables := make([]*memtable.Memtable, 0, len(current.immutables))
	for _, sealed := range current.immutables {
		if sealed != flushed {
			immutables = append(immutables, sealed)
		}
	}

	tables := current.tables
	if table != nil {
		tables = make([]sstable.Metadata, 0, len(current.tables)+1)
		tables = append(tables, current.tables...)
		tables = append(tables, table.Clone())
	}

	m.views.publish(newReadView(current.active, immutables, tables))
}

// oldestSealed returns the oldest sealed generation, or nil if there is none.
func (m *Manager) oldestSealed() *generation {
	m.sealedMu.Lock()
	defer m.sealedMu.Unlock()

	if len(m.sealed) == 0 {
		return nil
	}
	return m.sealed[0]
}

// removeOldestSealed forgets the oldest sealed generation after its flush.
func (m *Manager) removeOldestSealed() {
	m.sealedMu.Lock()
	defer m.sealedMu.Unlock()

	// slices.Delete clears the freed slot, so the slice does not keep the
	// flushed Memtable alive.
	m.sealed = slices.Delete(m.sealed, 0, 1)
}

// cleanup deletes files that no retained Manifest needs, in the order of
// MANIFEST_DESIGN.md §6.2:
//
//  1. Manifest versions older than the newest three valid ones, then a
//     directory Sync, so a removed version cannot come back after a crash;
//  2. WAL segments covered by the oldest Manifest still on disk;
//  3. SSTable files that no Manifest still on disk lists.
//
// Steps 2 and 3 use only Manifests that are still on disk after step 1, and
// step 1 is durable before they start. Every step keeps a file when in doubt:
// an extra file is safe, a missing one is not. flushMu must be held.
func (m *Manager) cleanup() error {
	if err := m.publisher.Cleanup(m.manifestValidator()); err != nil {
		return fmt.Errorf("Manifest cleanup: %w", err)
	}

	retained, err := m.retainedManifests()
	if err != nil {
		return err
	}
	if len(retained) == 0 {
		// Nothing is published yet, so nothing can be covered.
		return nil
	}

	walErr := m.deleteCoveredSegments(retained)
	tableErr := m.deleteOrphanTables(retained)
	return errors.Join(walErr, tableErr)
}

// manifestValidator returns the full validation that recovery applies to a
// Manifest: every SSTable it lists must exist and pass full validation. Manifest
// cleanup uses it to decide which versions are valid fallbacks.
//
// Most tables appear in several Manifest versions, so each table is validated
// only once per cleanup.
func (m *Manager) manifestValidator() manifest.StateValidator {
	validated := make(map[types.SSTableID]sstable.Metadata)

	return func(state manifest.Manifest) error {
		for _, table := range state.SSTables {
			if earlier, ok := validated[table.ID]; ok && earlier.Equal(table) {
				continue
			}
			path := filepath.Join(m.config.SSTableDir, table.Filename)
			if _, err := sstable.ValidateFile(m.fsys, path, &table); err != nil {
				return fmt.Errorf("SSTable %d: %w", table.ID, err)
			}
			validated[table.ID] = table
		}
		return nil
	}
}

// retainedManifests reads every final Manifest version still on disk. Recovery
// may fall back to any of them, so WAL and SSTable cleanup must respect all of
// them. If one cannot be read, what it needs is unknown, so cleanup stops.
func (m *Manager) retainedManifests() ([]manifest.Manifest, error) {
	scan, err := manifest.ScanVersions(m.fsys, m.config.ManifestDir)
	if err != nil {
		return nil, err
	}

	retained := make([]manifest.Manifest, 0, len(scan.Final))
	for _, version := range scan.Final {
		state, err := manifest.ReadVersion(m.fsys, m.config.ManifestDir, version)
		if err != nil {
			return nil, fmt.Errorf("read retained Manifest version %d: %w", version, err)
		}
		retained = append(retained, state)
	}
	return retained, nil
}

// deleteCoveredSegments deletes the WAL segments in the pending-deletion
// registry once every retained Manifest covers them. A segment may be deleted
// only when all five conditions of WAL_DESIGN.md §8.1 hold:
//
//  1. its generation's SSTable is durably published: an entry is added only
//     after Publish succeeded (or by Open, from the recovered Manifest);
//  2. the segment is sealed: wal.DeleteSegment checks it;
//  3. the oldest retained Manifest covers its last sequence: checked here;
//  4. the generation mapping is exact: an entry is added only after its
//     range was checked against the published SSTable of its generation;
//  5. the deletion is explicitly authorized: the DeleteAuthorization, made
//     from the exact stored metadata.
//
// An entry leaves the registry only after its deletion and the WAL directory
// Sync succeeded. One that cannot be deleted yet, or whose deletion failed,
// stays for the next cleanup.
func (m *Manager) deleteCoveredSegments(retained []manifest.Manifest) error {
	// Normally the oldest version has the lowest watermark. Taking the lowest
	// of all of them is the same in that case and safe in every case.
	watermark := retained[0].FlushedThroughSeq
	for _, state := range retained[1:] {
		if state.FlushedThroughSeq < watermark {
			watermark = state.FlushedThroughSeq
		}
	}

	var kept []wal.SegmentInfo
	var problems []error
	for _, segment := range m.pendingDeletion {
		if segment.MaxSequence > watermark {
			// An older retained Manifest still needs these records.
			kept = append(kept, segment)
			continue
		}
		authorization := wal.DeleteAuthorization{
			SegmentID:   segment.ID,
			MinSequence: segment.MinSequence,
			MaxSequence: segment.MaxSequence,
		}
		if err := wal.DeleteSegment(m.fsys, m.config.WALDir, segment, authorization); err != nil {
			kept = append(kept, segment)
			problems = append(problems, err)
		}
	}
	m.pendingDeletion = kept
	return errors.Join(problems...)
}

// deleteOrphanTables deletes final SSTable files that no retained Manifest
// lists. They are left behind by flushes that failed or crashed before their
// Manifest was published. A file is kept when:
//
//   - a retained Manifest lists it, because a fallback may need it;
//   - a sealed generation built it and still waits to publish it;
//   - its ID is not below the newest Manifest's NextSSTableID, because only a
//     durably published counter guarantees that the ID is never reused.
//
// Temporary files and other names are never touched; they stay for diagnosis.
// Readers are safe: every SSTable a ReadView can hold is published, and
// published tables are always listed by the newest Manifest.
func (m *Manager) deleteOrphanTables(retained []manifest.Manifest) error {
	keep := make(map[types.SSTableID]bool)
	for _, state := range retained {
		for _, table := range state.SSTables {
			keep[table.ID] = true
		}
	}
	for _, table := range m.state.SSTables {
		keep[table.ID] = true
	}
	m.sealedMu.Lock()
	for _, gen := range m.sealed {
		if gen.table != nil {
			keep[gen.table.ID] = true
		}
	}
	m.sealedMu.Unlock()

	dir := m.config.SSTableDir
	entries, err := m.fsys.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("read SSTable directory %q: %w", dir, err)
	}

	var problems []error
	removed := false
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		id, err := sstable.ParseFileName(entry.Name())
		if err != nil {
			continue
		}
		if keep[id] || id >= m.state.NextSSTableID {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		if err := m.fsys.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			problems = append(problems, fmt.Errorf("delete orphan SSTable %q: %w", path, err))
			continue
		}
		removed = true
	}

	if removed {
		if err := m.fsys.SyncDir(dir); err != nil {
			problems = append(problems, fmt.Errorf("make SSTable deletions in %q durable: %w", dir, err))
		}
	}
	return errors.Join(problems...)
}
