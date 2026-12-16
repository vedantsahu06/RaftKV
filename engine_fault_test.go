package raftkv

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
)

// These tests make one filesystem operation fail with an error, at every
// occurrence of each kind of operation, and check that:
//
//   - every failed Put or Delete reports ErrFailed or ErrFlushFailed, and no
//     write succeeds after one failed;
//   - the failure is reported somewhere (a write, Open or Close), except for a
//     failed cleanup step (a file removal, or the directory Sync after one):
//     the next flush retries cleanup, and at worst a removed file comes back,
//     which is safe;
//   - a restart recovers every acknowledged write.

// faultKinds are the operations a failure is injected into.
var faultKinds = []string{"create", "write", "sync", "rename", "syncdir", "remove", "truncate"}

// injection records what faultHooks did.
type injection struct {
	injected atomic.Bool
	// cleanupOnly is set when the failed operation was a cleanup step.
	cleanupOnly atomic.Bool
}

// faultHooks fails the n-th operation of kind once. counts, if not nil,
// counts the operations of every kind instead.
func faultHooks(kind string, n int64, result *injection, counts map[string]*atomic.Int64) *hookFS {
	var seen atomic.Int64
	var mu sync.Mutex
	// removedSinceSync[dir] is set when a file in dir was removed after the
	// last Sync of dir. The next Sync of dir then makes that cleanup durable.
	removedSinceSync := map[string]bool{}
	return &hookFS{before: func(op, path string) error {
		if counts != nil {
			if counter, ok := counts[op]; ok {
				counter.Add(1)
			}
			return nil
		}

		mu.Lock()
		defer mu.Unlock()
		cleanupSync := false
		switch op {
		case "remove":
			removedSinceSync[filepath.Dir(path)] = true
		case "syncdir":
			cleanupSync = removedSinceSync[path]
			removedSinceSync[path] = false
		}

		if op == kind && seen.Add(1) == n {
			result.injected.Store(true)
			result.cleanupOnly.Store(op == "remove" || cleanupSync)
			return fmt.Errorf("%w (%s %s)", errInjected, op, filepath.Base(path))
		}
		return nil
	}}
}

// runFaultWorkload runs mode ("write": the workload on a new database;
// "reopen": recovery of dir, a flush and Close) on hooks. It returns the
// expected state and whether any failure was reported.
func runFaultWorkload(t *testing.T, dir, mode string, hooks *hookFS, expected expectedState) bool {
	t.Helper()

	engine, err := openWithHooks(t, smallConfig(dir), hooks, true)
	if err != nil {
		return true // Open reported it
	}

	reported := false
	if mode == "write" {
		for i, op := range crashWorkload() {
			err := op.run(engine)
			switch {
			case err == nil && reported:
				t.Fatalf("operation %d succeeded after an earlier write failed", i)
			case err == nil:
				expected.apply(op, true)
			case !errors.Is(err, ErrFailed) && !errors.Is(err, ErrFlushFailed):
				t.Fatalf("operation %d = %v, want ErrFailed or ErrFlushFailed", i, err)
			case !reported:
				// The first failed write may have reached the WAL; later ones
				// are rejected before it.
				expected.apply(op, false)
				reported = true
			}
		}
	} else if err := engine.manager.Flush(); err != nil {
		reported = true
	}

	if err := engine.Close(context.Background()); err != nil {
		reported = true
	}
	return reported
}

func countOperations(t *testing.T, dir, mode string) map[string]int64 {
	t.Helper()
	counts := map[string]*atomic.Int64{}
	for _, kind := range faultKinds {
		counts[kind] = &atomic.Int64{}
	}
	ops := crashWorkload()
	if runFaultWorkload(t, dir, mode, faultHooks("", 0, nil, counts), newExpectedState(ops)) {
		t.Fatal("the counting run reported a failure")
	}
	result := map[string]int64{}
	for kind, counter := range counts {
		result[kind] = counter.Load()
	}
	return result
}

// faultPoints returns up to about 40 occurrences spread over 1..total, always
// including the first and the last.
func faultPoints(total int64) []int64 {
	step := max(total/40, 1)
	if testing.Short() {
		step = max(total/8, 1)
	}
	var points []int64
	for n := int64(1); n <= total; n += step {
		points = append(points, n)
	}
	if total > 0 && points[len(points)-1] != total {
		points = append(points, total)
	}
	return points
}

func testFaultMatrix(t *testing.T, mode string, prepare func(t *testing.T) (string, expectedState)) {
	countDir, _ := prepare(t)
	counts := countOperations(t, countDir, mode)
	t.Logf("operations: %v", counts)

	for _, kind := range faultKinds {
		for _, n := range faultPoints(counts[kind]) {
			t.Run(fmt.Sprintf("%s %d", kind, n), func(t *testing.T) {
				t.Parallel()
				dir, expected := prepare(t)
				var result injection
				reported := runFaultWorkload(t, dir, mode, faultHooks(kind, n, &result, nil), expected)
				if !result.injected.Load() {
					t.Skip("this run had fewer operations of this kind")
				}
				if !reported && !result.cleanupOnly.Load() {
					t.Fatalf("the failed %s was never reported", kind)
				}
				checkRecovered(t, dir, expected)
			})
		}
	}
}

// TestFaultAtEveryOperation injects one failure while writing.
func TestFaultAtEveryOperation(t *testing.T) {
	requireSupportedPlatform(t)
	testFaultMatrix(t, "write", func(t *testing.T) (string, expectedState) {
		return filepath.Join(t.TempDir(), "db"), newExpectedState(crashWorkload())
	})
}

// TestFaultDuringRecovery injects one failure into a recovery that truncates
// a torn WAL tail and flushes the recovered generations.
func TestFaultDuringRecovery(t *testing.T) {
	requireSupportedPlatform(t)
	prepared, expected := prepareCrashedDatabase(t)
	testFaultMatrix(t, "reopen", func(t *testing.T) (string, expectedState) {
		copied := expectedState{}
		for key, allowed := range expected {
			copied[key] = map[string]bool{}
			for value := range allowed {
				copied[key][value] = true
			}
		}
		return copyDatabase(t, prepared), copied
	})
}
