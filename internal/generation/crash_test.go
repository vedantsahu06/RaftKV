package generation

import (
	"context"
	"errors"
	"fmt"
	"slices"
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
