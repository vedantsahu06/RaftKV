package raftkv

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

// cancelledContext is a context whose wait is already over, so Close starts
// shutdown and returns at once.
func cancelledContext() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

func requireShutdownRunning(t *testing.T, engine *Engine) {
	t.Helper()
	select {
	case <-engine.shutdownDone:
		t.Fatal("shutdown finished while an operation it must wait for was paused")
	default:
	}
}

// requireKeys checks that keys key-0 .. key-(count-1) exist after a reopen and
// key-count does not: no acknowledged write is lost, and no failed write is
// reported as present.
func requireKeys(t *testing.T, dir string, count int) {
	t.Helper()
	reopened := openEngine(t, smallConfig(dir))
	defer func() {
		if err := reopened.Close(context.Background()); err != nil {
			t.Errorf("Close() after reopen = %v", err)
		}
	}()
	for i := range count {
		requireValue(t, reopened, fmt.Sprintf("key-%d", i), fmt.Sprintf("value-%d", i))
	}
	requireValue(t, reopened, fmt.Sprintf("key-%d", count), "")
}

// TestCloseWaitsForSwitchInProgress: Close while a generation switch is in
// the middle of creating the new WAL segment. Shutdown must wait for the
// switch, the write that started it must either succeed or fail without
// claiming success, and nothing acknowledged may be lost.
func TestCloseWaitsForSwitchInProgress(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	hooks, armed := pauseHooks("rename", ".wal") // publishing the new segment
	engine, err := openWithHooks(t, smallConfig(dir), hooks, true)
	if err != nil {
		t.Fatal(err)
	}
	pause := newPausePoint()
	armed.Store(pause)

	type writerResult struct {
		acknowledged int
		err          error
	}
	result := make(chan writerResult, 1)
	go func() {
		for i := 0; i < 1000; i++ {
			err := engine.Put(context.Background(), fmt.Appendf(nil, "key-%d", i), fmt.Appendf(nil, "value-%d", i))
			if err != nil {
				result <- writerResult{i, err}
				return
			}
		}
		result <- writerResult{1000, nil}
	}()

	pause.waitReached(t)
	if err := engine.Close(cancelledContext()); !errors.Is(err, context.Canceled) {
		t.Fatalf("Close(cancelled) = %v, want context.Canceled", err)
	}
	if err := engine.Put(context.Background(), []byte("late"), nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("Put() during shutdown = %v, want ErrClosed", err)
	}
	requireShutdownRunning(t, engine)

	pause.release <- nil
	if err := engine.Close(context.Background()); err != nil {
		t.Fatalf("Close() = %v", err)
	}
	writer := <-result
	if !errors.Is(writer.err, ErrClosed) {
		t.Fatalf("writer stopped with %v after %d writes, want ErrClosed", writer.err, writer.acknowledged)
	}
	requireKeys(t, dir, writer.acknowledged)
}

// TestCloseWaitsForRunningFlush: Close while a background flush is about to
// publish its SSTable. Shutdown must let the flush finish and report its
// result; either way every acknowledged write survives a reopen.
func TestCloseWaitsForRunningFlush(t *testing.T) {
	for _, test := range []struct {
		name      string
		flushErr  error
		wantClose error
	}{
		{name: "flush succeeds"},
		{name: "flush fails", flushErr: errInjected, wantClose: ErrFlushFailed},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "db")
			hooks, armed := pauseHooks("rename", ".sst") // publishing the SSTable name
			engine, err := openWithHooks(t, smallConfig(dir), hooks, true)
			if err != nil {
				t.Fatal(err)
			}
			pause := newPausePoint()
			armed.Store(pause)

			// Write until a switch hands a generation to the flush goroutine
			// and the flush reaches the pause. Writes do not wait for flushes.
			written := 0
			for ; ; written++ {
				select {
				case <-pause.reached:
				default:
					if written == 1000 {
						t.Fatal("no flush reached the pause")
					}
					mustPut(t, engine, fmt.Sprintf("key-%d", written), fmt.Sprintf("value-%d", written))
					continue
				}
				break
			}

			if err := engine.Close(cancelledContext()); !errors.Is(err, context.Canceled) {
				t.Fatalf("Close(cancelled) = %v, want context.Canceled", err)
			}
			requireShutdownRunning(t, engine)

			pause.release <- test.flushErr
			err = engine.Close(context.Background())
			if test.wantClose == nil && err != nil {
				t.Fatalf("Close() = %v, want nil", err)
			}
			if test.wantClose != nil && (!errors.Is(err, test.wantClose) || !errors.Is(err, test.flushErr)) {
				t.Fatalf("Close() = %v, want %v wrapping the flush error", err, test.wantClose)
			}
			requireKeys(t, dir, written)
		})
	}
}

// TestReadInProgressWhenEngineFails: a Get that is already reading an
// SSTable when the Engine fails must return the failure, not its result.
func TestReadInProgressWhenEngineFails(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	var failSync atomic.Bool
	var armed atomic.Pointer[pausePoint]
	hooks := &hookFS{before: func(op, path string) error {
		if op == "sync" && failSync.Load() {
			return errInjected
		}
		if op == "open" && strings.HasSuffix(path, ".sst") {
			if pause := armed.Swap(nil); pause != nil {
				return pause.wait()
			}
		}
		return nil
	}}
	// No background flushes: the only SSTable opens are the ones this test
	// causes.
	engine, err := openWithHooks(t, smallConfig(dir), hooks, false)
	if err != nil {
		t.Fatal(err)
	}

	// Put "a" into an SSTable, and nowhere else.
	mustPut(t, engine, "a", "1")
	for i := 0; ; i++ {
		if sealed, _, _ := viewShape(engine); sealed > 0 {
			break
		}
		if i == 1000 {
			t.Fatal("no generation switch happened")
		}
		mustPut(t, engine, fmt.Sprintf("filler-%d", i), strings.Repeat("x", 30))
	}
	flushNow(t, engine)
	requireValue(t, engine, "a", "1")

	pause := newPausePoint()
	armed.Store(pause)
	type getResult struct {
		value []byte
		err   error
	}
	result := make(chan getResult, 1)
	go func() {
		value, err := engine.Get(context.Background(), []byte("a"))
		result <- getResult{value, err}
	}()
	pause.waitReached(t)

	// The Engine fails while the read is in the SSTable.
	failSync.Store(true)
	if err := engine.Put(context.Background(), []byte("b"), []byte("2")); !errors.Is(err, ErrFailed) {
		t.Fatalf("Put() = %v, want ErrFailed", err)
	}
	pause.release <- nil

	got := <-result
	if !errors.Is(got.err, ErrFailed) {
		t.Fatalf("Get() in progress = %q, %v; want ErrFailed", got.value, got.err)
	}
	if err := engine.Close(context.Background()); !errors.Is(err, ErrFailed) {
		t.Fatalf("Close() = %v, want ErrFailed", err)
	}
}
