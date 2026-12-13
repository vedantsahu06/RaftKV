package raftkv

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"sync"

	"github.com/vedantsahu06/raftkv/internal/dbdir"
	"github.com/vedantsahu06/raftkv/internal/filesystem"
	"github.com/vedantsahu06/raftkv/internal/generation"
	"github.com/vedantsahu06/raftkv/internal/kverr"
	"github.com/vedantsahu06/raftkv/internal/memtable"
	"github.com/vedantsahu06/raftkv/internal/platform"
	"github.com/vedantsahu06/raftkv/internal/recovery"
	"github.com/vedantsahu06/raftkv/internal/wal"
)

type engineState uint8

const (
	stateOpen engineState = iota + 1
	stateClosing
	stateClosed
)

// Engine is a single-node RaftKV storage engine. It is safe for concurrent use
// and must not be copied.
//
// An Engine owns its database directory exclusively from Open until Close
// returns. Writes go through the generation Manager; a background goroutine
// flushes sealed generations to SSTables.
type Engine struct {
	cfg     Config
	fs      filesystem.FS
	layout  dbdir.Layout
	lock    io.Closer
	manager *generation.Manager

	// mu protects the fields below.
	mu    sync.Mutex
	state engineState

	// operations counts Put, Get and Delete calls in progress. An operation is
	// added only while mu is held and the state is open. Shutdown changes the
	// state under mu first, so its Wait can never race with an Add.
	operations sync.WaitGroup

	// flushErr is the first failed flush. Once it is set, writes are rejected
	// and no more flushes run, until the database is reopened.
	flushErr error

	// cleanupErr is the last cleanup failure. A later successful flush clears
	// it: cleanup is retried by every flush.
	cleanupErr error

	// stopFlushes is closed to stop the flush goroutine; flushesDone is closed
	// by the goroutine when it has stopped.
	stopFlushes chan struct{}
	flushesDone chan struct{}

	shutdownOnce sync.Once
	shutdownDone chan struct{}
	shutdownErr  error
}

// Open opens the database in cfg.Dir, creating it if it does not exist.
//
// The steps are:
//
//  1. validate cfg and qualify the volume as fixed local NTFS;
//  2. create the root directory, check that it holds nothing but a RaftKV
//     database, and take the ownership lock, before reading any database
//     state;
//  3. prepare the directory layout and run recovery;
//  4. start the write path with the recovered state, including one sealed
//     Memtable per unflushed generation;
//  5. start the flush goroutine, which flushes the recovered generations
//     first.
//
// If another Engine, in this or another process, owns the database, Open
// returns an error wrapping ErrDatabaseLocked and changes nothing. If recovery
// cannot prove a consistent state, Open fails and keeps every file.
func Open(cfg Config) (*Engine, error) {
	cfg = cfg.WithDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	root, err := filepath.Abs(cfg.Dir)
	if err != nil {
		return nil, fmt.Errorf("raftkv: resolve database directory %q: %w", cfg.Dir, err)
	}
	cfg.Dir = root

	fsys, err := platform.New(root)
	if err != nil {
		return nil, fmt.Errorf("raftkv: open %q: %w", root, err)
	}
	if err := dbdir.CreateRoot(fsys, root); err != nil {
		return nil, fmt.Errorf("raftkv: open %q: %w", root, err)
	}
	// Checked before the lock file is created, so a directory that is not a
	// database is left untouched.
	if err := dbdir.CheckRoot(fsys, root); err != nil {
		return nil, fmt.Errorf("raftkv: open %q: %w", root, err)
	}
	lock, err := platform.LockFile(filepath.Join(root, dbdir.LockFileName))
	if err != nil {
		return nil, fmt.Errorf("raftkv: open %q: %w", root, err)
	}

	engine, err := openLocked(cfg, fsys, root)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("raftkv: open %q: %w", root, err), lock.Close())
	}
	engine.lock = lock
	go engine.runFlushes()
	return engine, nil
}

// openLocked prepares, recovers and starts the database. The caller holds the
// ownership lock.
func openLocked(cfg Config, fsys filesystem.FS, root string) (*Engine, error) {
	layout, err := dbdir.Open(fsys, root)
	if err != nil {
		return nil, err
	}
	result, err := recovery.Recover(fsys, layout)
	if err != nil {
		return nil, fmt.Errorf("recovery: %w", err)
	}

	config := generation.Config{
		WALDir:      layout.WAL,
		SSTableDir:  layout.SSTables,
		ManifestDir: layout.Manifest,
		SegmentSize: cfg.WAL.SegmentSize,
		Writer: wal.WriterConfig{
			QueueCapacity:       cfg.WAL.QueueCapacity,
			MaxBatchRecords:     cfg.WAL.MaxBatchRecords,
			BatchByteTarget:     cfg.WAL.BatchByteTarget,
			GroupCommitInterval: cfg.WAL.GroupCommitInterval,
		},
		Memtable: memtable.Config{
			SwitchThreshold: cfg.Memtable.SwitchThreshold,
			HardLimit:       cfg.Memtable.HardLimit,
		},
	}
	// The new active segment continues after the highest recovered sequence.
	manager, err := generation.Open(
		fsys,
		config,
		result.NextSegmentID,
		result.NextSequence-1,
		result.Manifest,
		result.NextSSTableID,
		result.FlushedSegments,
		result.Generations,
	)
	if err != nil {
		return nil, err
	}

	return &Engine{
		cfg:          cfg,
		fs:           fsys,
		layout:       layout,
		manager:      manager,
		state:        stateOpen,
		stopFlushes:  make(chan struct{}),
		flushesDone:  make(chan struct{}),
		shutdownDone: make(chan struct{}),
	}, nil
}

// runFlushes flushes sealed generations whenever the Manager asks for it,
// until shutdown stops it.
//
// A failed flush stops writes (ErrFlushFailed) and this goroutine. Its data is
// kept in the WAL and the Memtable, and reopening the database recovers it. A
// failure that only affects cleanup of obsolete files does not stop writes;
// the next flush retries it.
func (e *Engine) runFlushes() {
	defer close(e.flushesDone)

	for {
		select {
		case <-e.stopFlushes:
			return
		case <-e.manager.FlushNeeded():
		}

		err := e.manager.Flush()
		flushFailed := err != nil && !errors.Is(err, generation.ErrCleanup)

		e.mu.Lock()
		if flushFailed {
			e.flushErr = err
		} else {
			e.cleanupErr = err
		}
		e.mu.Unlock()

		if flushFailed {
			return
		}
	}
}

// Close begins graceful shutdown and waits for it to complete or for ctx to
// expire.
//
// Context expiry stops only this caller's wait. Shutdown continues in the
// background, never force-closes resources, and a later Close waits for the
// same shutdown and returns its result.
func (e *Engine) Close(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("%w: nil context", kverr.ErrInvalidArgument)
	}
	e.shutdownOnce.Do(func() {
		// Steps 1 and 2: from now on new reads and writes are rejected.
		e.mu.Lock()
		e.state = stateClosing
		e.mu.Unlock()
		go e.shutdown()
	})

	select {
	case <-e.shutdownDone:
		return e.shutdownErr
	case <-ctx.Done():
		select {
		case <-e.shutdownDone:
			return e.shutdownErr
		default:
			return ctx.Err()
		}
	}
}

// shutdown runs the remaining steps of the graceful shutdown sequence
// (CONCURRENCY_AND_LIFECYCLE.md §10). Close has already done steps 1 and 2. It
// does not flush the remaining Memtables: their records are safe in the WAL
// and recovery replays them.
func (e *Engine) shutdown() {
	// Steps 3 to 5: close the admission gate, wait for a switch in progress,
	// and wait until every admitted write has finished its WAL Sync and
	// Memtable application. This also closes the active WAL segment.
	managerErr := e.manager.Close()

	// Steps 6 to 9: stop starting flushes, and let a running flush finish its
	// publication. A failed flush keeps its WAL and Memtable data; it is
	// reported below.
	close(e.stopFlushes)
	<-e.flushesDone

	// Step 10: wait for the reads (and returning writes) still in progress.
	// Each read releases its ReadView before it finishes.
	e.operations.Wait()

	// Step 11: the WAL is closed and SSTable lookups close their own files.
	// Ownership is released last, after nothing touches the database.
	lockErr := e.lock.Close()

	// Step 12: report every failure.
	e.mu.Lock()
	problems := []error{managerErr}
	if e.flushErr != nil {
		problems = append(problems, fmt.Errorf("%w: %w", kverr.ErrFlushFailed, e.flushErr))
	}
	problems = append(problems, e.cleanupErr, lockErr)
	e.shutdownErr = errors.Join(problems...)
	e.state = stateClosed
	e.mu.Unlock()
	close(e.shutdownDone)
}
