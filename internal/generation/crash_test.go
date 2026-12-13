package generation

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/vedantsahu06/raftkv/internal/kverr"
	"github.com/vedantsahu06/raftkv/internal/recovery"
	"github.com/vedantsahu06/raftkv/internal/types"
)

// switchSteps is every filesystem operation of a switch plus the first write
// into the new segment, in order.
var switchSteps = []string{
	"file.close", // seal the old segment
	"stat",       // check the WAL directory
	"create",     // temporary segment file
	"file.write", // segment header
	"file.sync",  // header Sync
	"file.close", // close before rename
	"rename",     // publish the segment name
	"syncdir",    // make the name durable
	"openfile",   // reopen for appends
	"file.seek",  // position after the header
	"file.write", // the triggering record
	"file.sync",  // its Sync
}

// TestCrashAtEverySwitchStep fails each step of a switch in turn. Every time,
// the write path must fail-stop, and recovery from the files left on disk must
// find every acknowledged write, in order, with nothing lost or moved.
func TestCrashAtEverySwitchStep(t *testing.T) {
	for step := 1; step <= len(switchSteps); step++ {
		t.Run(fmt.Sprintf("step %d %s", step, switchSteps[step-1]), func(t *testing.T) {
			env := newTestEnv(t)
			config := env.config()
			config.SegmentSize = types.WALSegmentHeaderSize + 3*recordSize("key-1", "value-1")
			m := env.open(config)

			acknowledged := map[types.Sequence]string{}
			for i := 1; i <= 3; i++ {
				key := fmt.Sprintf("key-%d", i)
				acknowledged[put(t, m, key, fmt.Sprintf("value-%d", i))] = key
			}

			// The fourth write does not fit and starts a switch.
			env.fs.armFailure(step)
			sequence, err := m.Write(context.Background(), types.EntryTypePut, []byte("key-4"), []byte("value-4"))
			steps, injected := env.fs.countedSteps()
			env.fs.armFailure(0)

			if !injected {
				t.Fatalf("the failure was never injected; steps were %v", steps)
			}
			// Cleanup after the failure (closing or removing the temporary
			// file) may add more steps, so compare up to the failed step.
			if len(steps) < step || !slices.Equal(steps[:step], switchSteps[:step]) {
				t.Fatalf("steps = %v, want them to start with %v", steps, switchSteps[:step])
			}
			if !errors.Is(err, kverr.ErrFailed) || !errors.Is(err, errInjected) {
				t.Fatalf("Write = %d, %v; want ErrFailed wrapping the injected error", sequence, err)
			}
			if _, err := m.Write(context.Background(), types.EntryTypePut, []byte("key-5"), []byte("v")); !errors.Is(err, kverr.ErrFailed) {
				t.Fatalf("Write after the failure = %v, want ErrFailed", err)
			}
			if err := m.Close(); !errors.Is(err, kverr.ErrFailed) {
				t.Fatalf("Close = %v, want ErrFailed", err)
			}

			// "Restart": recover from whatever is on disk.
			result, err := recovery.Recover(env.disk, env.layout)
			if err != nil {
				t.Fatalf("recovery after a failure at %s: %v", switchSteps[step-1], err)
			}

			var recovered []types.Sequence
			for _, generation := range result.Generations {
				for _, record := range generation.Records {
					recovered = append(recovered, record.Sequence)
					if key, ok := acknowledged[record.Sequence]; ok && string(record.Key) != key {
						t.Fatalf("sequence %d recovered with key %q, want %q", record.Sequence, record.Key, key)
					}
				}
			}
			// Sequences 1..3 were acknowledged and must all be there. The
			// unacknowledged fourth record may also be there, but only if its
			// bytes reached the file, which can happen when its Sync failed.
			want := []types.Sequence{1, 2, 3}
			if switchSteps[step-1] == "file.sync" && step == len(switchSteps) {
				want = append(want, 4)
			}
			if !slices.Equal(recovered, want) {
				t.Fatalf("recovered sequences = %v, want %v", recovered, want)
			}
		})
	}
}

// TestSwitchWithoutFailureUsesExactlyTheseSteps guards the step list above:
// if the switch protocol changes, the crash test must be updated with it.
func TestSwitchWithoutFailureUsesExactlyTheseSteps(t *testing.T) {
	env := newTestEnv(t)
	config := env.config()
	config.SegmentSize = types.WALSegmentHeaderSize + recordSize("key-1", "value-1")
	m := env.open(config)
	put(t, m, "key-1", "value-1")

	env.fs.armFailure(len(switchSteps) + 100) // count, but never fail
	put(t, m, "key-2", "value-2")
	steps, _ := env.fs.countedSteps()
	env.fs.armFailure(0)

	if !slices.Equal(steps, switchSteps) {
		t.Fatalf("switch steps = %v, want %v", steps, switchSteps)
	}
}

// setupFlushCrash builds two sealed generations and an active one:
// generation 1 holds sequences 1..2, generation 2 holds 3, generation 3 holds 4.
func setupFlushCrash(t *testing.T) (*testEnv, *Manager) {
	t.Helper()

	env := newTestEnv(t)
	m := env.open(env.config())
	put(t, m, "a", "1")
	put(t, m, "b", "2")
	forceSwitch(t, m)
	put(t, m, "c", "3")
	forceSwitch(t, m)
	put(t, m, "d", "4")
	return env, m
}

var flushCrashWrites = map[types.Sequence]string{1: "a=1", 2: "b=2", 3: "c=3", 4: "d=4"}

// TestCrashAtEveryFlushStep fails each filesystem step of a Flush in turn:
// building both SSTables, publishing both Manifests and the cleanup that
// deletes WAL segment 1. Every time:
//
//   - Flush reports the injected error and the write path keeps working;
//   - recovery from the files left on disk (a crash right there) finds every
//     acknowledged write exactly once;
//   - a retried Flush completes, and recovery still finds every write.
func TestCrashAtEveryFlushStep(t *testing.T) {
	// Count the steps of a Flush that does not fail.
	env, m := setupFlushCrash(t)
	env.fs.armFailure(1 << 30)
	err := m.Flush()
	steps, _ := env.fs.countedSteps()
	env.fs.armFailure(0)
	if err != nil {
		t.Fatalf("Flush without failure: %v", err)
	}
	if len(steps) < 10 {
		t.Fatalf("a Flush used only %d steps: %v", len(steps), steps)
	}

	for step := 1; step <= len(steps); step++ {
		t.Run(fmt.Sprintf("step %d %s", step, steps[step-1]), func(t *testing.T) {
			env, m := setupFlushCrash(t)

			env.fs.armFailure(step)
			err := m.Flush()
			_, injected := env.fs.countedSteps()
			failedPath := env.fs.failedPath()
			env.fs.armFailure(0)

			if !injected {
				t.Fatal("the failure was never injected")
			}
			// One kind of failure is absorbed on purpose: Manifest cleanup
			// fully validates the SSTables of each version, and a version
			// that fails validation is treated as invalid and kept. Keeping
			// a file is always safe, so Flush succeeds.
			validationRead := steps[step-1] == "stat" && strings.HasSuffix(failedPath, ".sst")
			if !errors.Is(err, errInjected) && !(err == nil && validationRead) {
				t.Fatalf("Flush = %v, want the injected failure", err)
			}
			if errors.Is(err, kverr.ErrFailed) {
				t.Fatalf("Flush = %v: a flush failure must not fail the write path", err)
			}
			if err := m.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			// A crash right after the failure.
			requireWrites(t, recoveredWrites(t, env), flushCrashWrites)

			// Or the process continues and retries.
			if err := m.Flush(); err != nil {
				t.Fatalf("retried Flush: %v", err)
			}
			requireWrites(t, recoveredWrites(t, env), flushCrashWrites)

			versions := env.manifestVersions()
			newest := env.readManifest(versions[len(versions)-1])
			if newest.FlushedThroughSeq != 3 || len(newest.SSTables) != 2 {
				t.Fatalf("newest Manifest = %+v, want both sealed generations published", newest)
			}
		})
	}
}
