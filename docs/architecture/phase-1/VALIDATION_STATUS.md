# Phase 1 — Validation status

This document records what the Phase 1 implementation has been **tested** to do,
and what it has **not**, as Milestone 11 requires ("every unsupported or
unverified platform guarantee is documented honestly"). It answers the
validation questions in [OPEN_QUESTIONS.md](OPEN_QUESTIONS.md) §4 as far as the
current evidence allows.

Tested platform: Windows 11, local fixed NTFS volume, Go 1.27.

## 1. Summary

| Guarantee | Status |
|---|---|
| Acknowledged writes survive a **process crash** at every durability step | Tested (§2) |
| Acknowledged writes survive a process crash **during recovery** | Tested (§2) |
| Injected I/O errors fail-stop or stop writes, are reported, and lose no acknowledged write | Tested (§3) |
| WAL, Manifest and SSTable parsers never panic on arbitrary input | Fuzzed (§4) |
| Concurrent reads, writes, switches, flushes and reopen keep reads correct | Tested (§5); **race detector not run** |
| Acknowledged writes survive **power loss / OS crash** | **Not verified** (§6) |
| Windows directory-entry durability mechanism (AQ-003) | **Not verified** (§6) |
| Memory estimator calibration (AQ-004) | **Not verified**; out of scope here |

No statement in this repository may claim power-loss durability on Windows
until §6 is completed.

## 2. Process crash tests (AQ-006, partial)

`engine_crash_test.go` starts the test binary again as a child process that runs
a fixed workload (150 Puts and 30 Deletes with 400-byte WAL segments, so it
switches generations, flushes, publishes Manifests and deletes WAL segments
many times). The child exits immediately — no cleanup, no Close — **before** or
**after** the N-th "counted" filesystem operation: file creation, every file
`Sync`, rename, directory `Sync`, removal and truncation. N covers every such
operation of the workload (about 490), in both positions.

After each crash a fresh process opens the database and checks every key:
each acknowledged operation must be visible, and only the one operation that
was in flight may have either outcome.

`TestCrashDuringRecovery` does the same for a recovery: a database left by a
crash, plus a torn final WAL record, is recovered (truncation, rebuild of
unflushed generations, flush, cleanup) and the recovering process is crashed
at each of its counted operations. A second recovery must still find every
acknowledged write.

Result: all crash points pass. The test also requires that at least 90% of the
children really crashed.

**Limit of this evidence.** A process crash keeps everything already written to
the Windows file cache. These tests therefore cannot detect a missing `Sync` or
directory `Sync`: such a bug is only visible after power loss or an OS crash.
For example, a deliberate bug that acknowledged WAL records before writing them
was *not* caught by the crash tests (it was caught by the WAL unit tests). The
crash tests prove the **ordering and recovery logic**, not the durability
barriers.

## 3. Fault injection

`engine_fault_test.go` makes one filesystem operation fail with an error at
every occurrence of each kind — create, write, `Sync`, rename, directory
`Sync`, remove and truncate — both while writing and during recovery (sampled
to about 40 occurrences per kind). Each run checks that:

- every failed Put/Delete returns `ErrFailed` or `ErrFlushFailed`, and no
  write succeeds after one failed;
- the failure is reported (by a write, `Open` or `Close`), except for a failed
  cleanup step — a removal, or the directory `Sync` after one — which is retried
  by the next flush and at worst leaves an extra file;
- a restart on an undamaged filesystem recovers every acknowledged write.

Package-level fault tests (`internal/wal`, `internal/manifest`,
`internal/sstable`, `internal/generation`) cover each component's failure
paths in more detail.

## 4. Fuzzing

| Target | Package | Property |
|---|---|---|
| `FuzzDecodeRecord` | `internal/wal` | no panic; accepted frames re-encode to the same bytes |
| `FuzzDecodeSegmentHeader` | `internal/wal` | no panic; canonical round trip |
| `FuzzReadSegment` | `internal/wal` | no panic; returned records are exactly the valid prefix |
| `FuzzDecode` | `internal/manifest` | no panic; canonical round trip |
| `FuzzValidateFile` | `internal/sstable` | no panic; a file that validates can be read and every key found |

Each target was run for 45 seconds without failures (millions of executions
for the in-memory decoders; about 7,500 for the two file-based targets, which
are limited by file I/O). A normal `go test` runs only the seeds. To fuzz
longer:

```text
go test ./internal/wal -run '^$' -fuzz FuzzDecodeRecord -fuzztime 10m
```

## 5. Concurrency and stress

`TestEngineStress` runs 8 workers with mixed Puts, Deletes and Gets while
generations switch and flush, then closes and reopens the database between
rounds and checks every acknowledged write. Other Engine tests cover Close
while a switch, a flush, a failing flush or a read is in progress.

**The race detector has not been run** on this machine: `go test -race` needs
a 64-bit C compiler (for example MinGW-w64), and the installed one is 32-bit
only. Once one is installed, run:

```text
go test -race ./...
go test -race -run 'TestEngineStress|Concurrent|Close' -count 20 .
```

Until then, the AQ-005 obligation "race and stress tests" is only partly met.

## 6. Not verified: power loss and directory durability (AQ-003, AQ-006)

The Windows backend makes a directory entry durable by opening the directory
with `FILE_FLAG_BACKUP_SEMANTICS` and calling `FlushFileBuffers`, and renames
with `MoveFileExW(MOVEFILE_WRITE_THROUGH)` without replacement
(`internal/fs/winfs`). The unit tests prove these calls succeed or fail
correctly on local NTFS. They do **not** prove that the directory entry
survives power loss: that cannot be observed without cutting power.

### Manual power-loss procedure

Run on a Windows VM whose power can be cut abruptly (for example Hyper-V
"Turn Off", not "Shut Down"), on a local NTFS disk, with the VM's disk write
cache settings recorded.

1. Build a small program that opens a database and writes `key-N = value-N`
   for N = 1, 2, 3, … without end, and after each successful `Put` appends `N`
   to a log file that is opened with write-through and synced after every line
   (this log is the list of acknowledged writes).
2. Use small WAL segments (for example 4 KiB) so switches, flushes, Manifest
   publications and WAL deletions happen continuously.
3. Start it, wait a random time between 1 and 60 seconds, and cut the power.
4. Boot, open the database with RaftKV, and check that every N in the log is
   present with the right value, and that `Open` succeeds.
5. Repeat at least 50 times, also with a heavy concurrent writer.

Record each run's result here. Until then, Phase 1 claims durability only
against process crashes.
