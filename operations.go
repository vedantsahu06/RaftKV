package raftkv

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"

	"github.com/vedantsahu06/raftkv/internal/generation"
	"github.com/vedantsahu06/raftkv/internal/kverr"
	"github.com/vedantsahu06/raftkv/internal/sstable"
	"github.com/vedantsahu06/raftkv/internal/types"
)

// Put stores value for key. It returns nil only after the write is durable in
// the WAL and visible to reads.
//
// ctx can cancel the write only before it is accepted by the WAL. After a
// background flush failed, Put returns an error wrapping ErrFlushFailed.
func (e *Engine) Put(ctx context.Context, key, value []byte) error {
	return e.write(ctx, types.EntryTypePut, key, value)
}

// Delete removes key. Like Put, it returns nil only after the deletion is
// durable and visible.
func (e *Engine) Delete(ctx context.Context, key []byte) error {
	return e.write(ctx, types.EntryTypeDelete, key, nil)
}

func (e *Engine) write(ctx context.Context, entryType types.EntryType, key, value []byte) error {
	if err := e.begin(ctx, key); err != nil {
		return err
	}
	defer e.operations.Done()

	e.mu.Lock()
	flushErr := e.flushErr
	e.mu.Unlock()
	if flushErr != nil {
		return fmt.Errorf("%w: %w", kverr.ErrFlushFailed, flushErr)
	}

	// Write returns only after WAL Sync and Memtable application, and puts the
	// Manager into fail-stop on any failure after the WAL accepted the record.
	_, err := e.manager.Write(ctx, entryType, key, value)
	return err
}

// Get returns the value of key, or an error wrapping ErrNotFound if the key
// does not exist or was deleted.
//
// The read uses one ReadView and one read sequence from start to end, so it
// sees a consistent state: the newest version at or below the read sequence,
// searched in the Memtables first (newest first) and then in the SSTables
// (newest first). The returned slice belongs to the caller.
func (e *Engine) Get(ctx context.Context, key []byte) ([]byte, error) {
	if err := e.begin(ctx, key); err != nil {
		return nil, err
	}
	defer e.operations.Done()

	// A failed Engine rejects new reads.
	if err := e.manager.Failure(); err != nil {
		return nil, err
	}

	view, readSequence := e.manager.Acquire()
	defer view.Release()

	entryType, value, found, err := e.lookup(view, key, readSequence)
	if err != nil {
		return nil, err
	}
	// A failure while the read ran may mean the view is not consistent, so
	// the result is not returned.
	if err := e.manager.Failure(); err != nil {
		return nil, err
	}
	if !found || entryType == types.EntryTypeDelete {
		return nil, kverr.ErrNotFound
	}
	return bytes.Clone(value), nil
}

// lookup finds the newest version of key at or below readSequence in view. A
// tombstone is a result: it hides every older version.
func (e *Engine) lookup(view *generation.ReadView, key []byte, readSequence types.Sequence) (types.EntryType, []byte, bool, error) {
	if entry, found := view.GetFromMemtables(key, readSequence); found {
		return entry.Type, entry.Value, true, nil
	}

	// Tables are listed in publication order, so the last one is the newest.
	tables := view.Tables()
	for i := len(tables) - 1; i >= 0; i-- {
		table := tables[i]
		path := filepath.Join(e.layout.SSTables, table.Filename)
		entry, found, err := sstable.Get(e.fs, path, table, key, readSequence)
		if err != nil {
			return 0, nil, false, fmt.Errorf("raftkv: get: %w", err)
		}
		if found {
			return entry.Type, entry.Value, true, nil
		}
	}
	return 0, nil, false, nil
}

// begin validates an operation and registers it, so shutdown waits for it.
// The caller must call e.operations.Done when the operation returns.
func (e *Engine) begin(ctx context.Context, key []byte) error {
	if ctx == nil {
		return fmt.Errorf("%w: nil context", kverr.ErrInvalidArgument)
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	if e.state != stateOpen {
		return kverr.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(key) == 0 {
		return fmt.Errorf("%w: key must not be empty", kverr.ErrInvalidArgument)
	}
	if len(key) > types.MaxKeySize {
		return fmt.Errorf("%w: key length %d exceeds maximum %d", kverr.ErrInvalidArgument, len(key), types.MaxKeySize)
	}
	e.operations.Add(1)
	return nil
}
