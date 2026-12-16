package raftkv

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/vedantsahu06/raftkv/internal/dbdir"
	"github.com/vedantsahu06/raftkv/internal/wal"
)

// These tests crash a real child process at every filesystem operation that
// publishes or makes something durable, then check that recovery in a new
// process keeps every acknowledged write.
//
// The child is this test binary, started again with RAFTKV_CRASH_CHILD set.
// It "crashes" with os.Exit, which ends the process without any cleanup: open
// handles are closed by Windows, and data already written stays in the file
// system cache, exactly as when a process is killed. Power loss, where that
// cache is lost too, cannot be simulated here (see VALIDATION_STATUS.md).

const crashExitCode = 3

// crashCountedOps are the operations a crash point can be placed at: every
// step of a file creation, publication, deletion or truncation, and every Sync.
var crashCountedOps = map[string]bool{
	"create": true, "sync": true, "rename": true, "syncdir": true, "remove": true, "truncate": true,
}

// workloadOp is one Put (or Delete) of the crash and fault workloads.
type workloadOp struct {
	key    string
	value  string
	delete bool
}

// crashWorkload returns the same mix of overwrites and deletes every time. With
// smallConfig it switches generations and flushes many times.
func crashWorkload() []workloadOp {
	var ops []workloadOp
	for i := range 150 {
		ops = append(ops, workloadOp{key: fmt.Sprintf("key-%02d", i%40), value: fmt.Sprintf("value-%d", i)})
		if i%5 == 4 {
			ops = append(ops, workloadOp{key: fmt.Sprintf("key-%02d", (i*7)%40), delete: true})
		}
	}
	return ops
}

func (op workloadOp) run(engine *Engine) error {
	if op.delete {
		return engine.Delete(context.Background(), []byte(op.key))
	}
	return engine.Put(context.Background(), []byte(op.key), []byte(op.value))
}

// expectedState is, for every key, the values a read may return after
// recovery ("" means not found). An acknowledged operation leaves exactly one
// allowed value; an operation whose outcome is unknown (it failed, or the
// process crashed during it) adds its result as a second possibility.
type expectedState map[string]map[string]bool

func newExpectedState(ops []workloadOp) expectedState {
	state := expectedState{}
	for _, op := range ops {
		state[op.key] = map[string]bool{"": true}
	}
	return state
}

func (s expectedState) apply(op workloadOp, acknowledged bool) {
	result := op.value
	if op.delete {
		result = ""
	}
	if acknowledged {
		s[op.key] = map[string]bool{result: true}
	} else {
		s[op.key][result] = true
	}
}

func (s expectedState) check(t *testing.T, engine *Engine) {
	t.Helper()
	for key, allowed := range s {
		value, err := engine.Get(context.Background(), []byte(key))
		if err != nil && !errors.Is(err, ErrNotFound) {
			t.Fatalf("Get(%s) = %v", key, err)
		}
		if !allowed[string(value)] {
			t.Fatalf("Get(%s) = %q, want one of %v", key, value, slices.Sorted(mapKeys(allowed)))
		}
	}
}

func mapKeys(m map[string]bool) func(func(string) bool) {
	return func(yield func(string) bool) {
		for key := range m {
			if !yield(key) {
				return
			}
		}
	}
}

// checkRecovered opens dir normally, as after a restart, and checks it.
func checkRecovered(t *testing.T, dir string, expected expectedState) {
	t.Helper()
	engine, err := Open(smallConfig(dir))
	if err != nil {
		t.Fatalf("Open() after the crash = %v", err)
	}
	expected.check(t, engine)
	if err := engine.Close(context.Background()); err != nil {
		t.Fatalf("Close() after recovery = %v", err)
	}
}

// TestCrashChild is the child process. It does nothing in a normal test run.
//
// RAFTKV_CRASH_MODE is "write" (run the workload, printing "ack N" after
// operation N is acknowledged) or "reopen" (recover, flush everything, close).
// The process exits at the RAFTKV_CRASH_AT-th counted operation, before it
// runs or after it succeeded (RAFTKV_CRASH_WHEN). With RAFTKV_CRASH_AT=0 it
// does not crash and prints "ops N", the number of counted operations.
func TestCrashChild(t *testing.T) {
	if os.Getenv("RAFTKV_CRASH_CHILD") == "" {
		t.Skip("only runs as a crash test child process")
	}
	dir := os.Getenv("RAFTKV_CRASH_DIR")
	crashAt, _ := strconv.ParseInt(os.Getenv("RAFTKV_CRASH_AT"), 10, 64)
	crashAfter := os.Getenv("RAFTKV_CRASH_WHEN") == "after"

	var attempted, completed atomic.Int64
	hooks := &hookFS{
		before: func(op, path string) error {
			if crashCountedOps[op] && attempted.Add(1) == crashAt && !crashAfter {
				os.Exit(crashExitCode)
			}
			return nil
		},
		after: func(op, path string) {
			if crashCountedOps[op] && completed.Add(1) == crashAt && crashAfter {
				os.Exit(crashExitCode)
			}
		},
	}
	fail := func(format string, args ...any) {
		fmt.Printf("child error: "+format+"\n", args...)
		os.Exit(1)
	}

	engine, err := openWithHooks(t, smallConfig(dir), hooks, true)
	if err != nil {
		fail("open: %v", err)
	}
	switch os.Getenv("RAFTKV_CRASH_MODE") {
	case "write":
		for i, op := range crashWorkload() {
			if err := op.run(engine); err != nil {
				fail("operation %d: %v", i, err)
			}
			fmt.Printf("ack %d\n", i)
		}
	case "reopen":
		if err := engine.manager.Flush(); err != nil {
			fail("flush: %v", err)
		}
	}
	if err := engine.Close(context.Background()); err != nil {
		fail("close: %v", err)
	}
	fmt.Printf("ops %d\n", attempted.Load())
	os.Exit(0)
}

type childResult struct {
	lastAck int // index of the last acknowledged operation, -1 if none
	ops     int // counted operations, when the child did not crash
	crashed bool
}

func runCrashChild(t *testing.T, dir, mode string, crashAt int, when string) childResult {
	t.Helper()

	cmd := exec.Command(os.Args[0], "-test.run=^TestCrashChild$", "-test.count=1")
	cmd.Env = append(os.Environ(),
		"RAFTKV_CRASH_CHILD=1",
		"RAFTKV_CRASH_DIR="+dir,
		"RAFTKV_CRASH_MODE="+mode,
		"RAFTKV_CRASH_AT="+strconv.Itoa(crashAt),
		"RAFTKV_CRASH_WHEN="+when,
	)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()

	result := childResult{lastAck: -1}
	var exitErr *exec.ExitError
	switch {
	case err == nil:
	case errors.As(err, &exitErr) && exitErr.ExitCode() == crashExitCode:
		result.crashed = true
	default:
		t.Fatalf("child %s at %d %s: %v\nstdout:\n%s\nstderr:\n%s", mode, crashAt, when, err, stdout.String(), stderr.String())
	}

	scanner := bufio.NewScanner(&stdout)
	for scanner.Scan() {
		line := scanner.Text()
		if n, ok := strings.CutPrefix(line, "ack "); ok {
			result.lastAck, _ = strconv.Atoi(n)
		}
		if n, ok := strings.CutPrefix(line, "ops "); ok {
			result.ops, _ = strconv.Atoi(n)
		}
	}
	if !result.crashed && result.ops == 0 {
		t.Fatalf("child %s did not report its operation count\nstdout:\n%s", mode, stdout.String())
	}
	return result
}

// expectedAfterChild builds the expected state from a write child's
// acknowledgements. The operation after the last acknowledged one may or may
// not have happened.
func expectedAfterChild(result childResult) expectedState {
	ops := crashWorkload()
	expected := newExpectedState(ops)
	for i := 0; i <= result.lastAck; i++ {
		expected.apply(ops[i], true)
	}
	if next := result.lastAck + 1; next < len(ops) {
		expected.apply(ops[next], false)
	}
	return expected
}

// crashPoints returns 1..total, or a spread-out sample of them with -short.
func crashPoints(total int) []int {
	step := 1
	if testing.Short() {
		step = 7
	}
	var points []int
	for at := 1; at <= total; at += step {
		points = append(points, at)
	}
	return points
}

func requireSupportedPlatform(t *testing.T) {
	t.Helper()
	engine := openEngine(t, DefaultConfig(filepath.Join(t.TempDir(), "probe")))
	if err := engine.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// TestCrashAtEveryDurabilityStep crashes the writing process before and after
// each counted operation of the workload: segment creation, WAL Syncs, SSTable
// creation, Manifest publication, WAL deletion and cleanup.
func TestCrashAtEveryDurabilityStep(t *testing.T) {
	requireSupportedPlatform(t)

	trace := runCrashChild(t, filepath.Join(t.TempDir(), "db"), "write", 0, "")
	if trace.crashed || trace.lastAck != len(crashWorkload())-1 {
		t.Fatalf("trace run = %+v, want the whole workload acknowledged", trace)
	}
	t.Logf("%d counted operations", trace.ops)

	// Background flushes make the order of operations vary a little between
	// runs, so a late crash point can be past a run's end. Almost all must
	// crash, or the test is not testing crashes.
	var runs, crashes atomic.Int64
	t.Cleanup(func() {
		t.Logf("%d of %d children crashed", crashes.Load(), runs.Load())
		if crashes.Load()*10 < runs.Load()*9 {
			t.Errorf("only %d of %d children crashed", crashes.Load(), runs.Load())
		}
	})
	for _, when := range []string{"before", "after"} {
		for _, at := range crashPoints(trace.ops) {
			t.Run(fmt.Sprintf("%s %d", when, at), func(t *testing.T) {
				t.Parallel()
				dir := filepath.Join(t.TempDir(), "db")
				result := runCrashChild(t, dir, "write", at, when)
				runs.Add(1)
				if result.crashed {
					crashes.Add(1)
				}
				checkRecovered(t, dir, expectedAfterChild(result))
			})
		}
	}
}

// prepareCrashedDatabase leaves a database the way a crash in the middle of
// the workload does, and adds a torn final record to the newest WAL segment,
// so its recovery must truncate the WAL, rebuild unflushed generations,
// flush them and clean up.
func prepareCrashedDatabase(t *testing.T) (string, expectedState) {
	t.Helper()

	dir := filepath.Join(t.TempDir(), "db")
	trace := runCrashChild(t, filepath.Join(t.TempDir(), "trace"), "write", 0, "")
	result := runCrashChild(t, dir, "write", trace.ops*2/3, "after")
	if !result.crashed {
		t.Fatal("the preparing child did not crash")
	}

	walDir := filepath.Join(dir, dbdir.WALDirName)
	entries, err := os.ReadDir(walDir)
	if err != nil {
		t.Fatal(err)
	}
	newest := ""
	for _, entry := range entries {
		if _, err := wal.ParseSegmentFileName(entry.Name()); err == nil {
			newest = entry.Name() // names sort by ID
		}
	}
	if newest == "" {
		t.Fatal("no WAL segment to tear")
	}
	file, err := os.OpenFile(filepath.Join(walDir, newest), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	// Fewer bytes than a record header: an incomplete final record.
	if _, err := file.Write([]byte{1, 2, 3}); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	return dir, expectedAfterChild(result)
}

func copyDatabase(t *testing.T, from string) string {
	t.Helper()
	to := filepath.Join(t.TempDir(), "db")
	if err := os.CopyFS(to, os.DirFS(from)); err != nil {
		t.Fatal(err)
	}
	return to
}

// TestCrashDuringRecovery crashes the process at each counted operation of a
// recovery that truncates a torn WAL tail and then flushes the recovered
// generations. A second recovery must still find every acknowledged write.
func TestCrashDuringRecovery(t *testing.T) {
	requireSupportedPlatform(t)

	prepared, expected := prepareCrashedDatabase(t)
	trace := runCrashChild(t, copyDatabase(t, prepared), "reopen", 0, "")
	t.Logf("%d counted operations", trace.ops)

	for _, when := range []string{"before", "after"} {
		for _, at := range crashPoints(trace.ops) {
			t.Run(fmt.Sprintf("%s %d", when, at), func(t *testing.T) {
				t.Parallel()
				dir := copyDatabase(t, prepared)
				runCrashChild(t, dir, "reopen", at, when)
				checkRecovered(t, dir, expected)
			})
		}
	}
}
