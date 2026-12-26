# Hollow Testing Architecture

Hollow uses a **3-Tier Execution Gate** backed by a **4-Layer Completeness Standard** and a single shared **5-Invariant Harness** (`internal/vfs/testharness_test.go`). The goal is to prevent ad-hoc test sprawl while keeping completeness quantitatively measurable.

## 1. Three-Tier Gate (`Makefile`)

| Tier | Command | Runtime | Race Detector | When to Run | What It Covers |
|---|---|---:|:---:|---|---|
| **Tier 0 (Fast)** | `make test-fast` | ~15s | `-race` | Every edit / local loop | All module unit tests (`cache`, `control`, `crypto`, `ignore`, `meta`, `store`), `Crash02` (all 9 crash/disk-full boundaries), short `Oracle01` (400 steps) & `Oracle02` (400ms), `Concur01/02/08`, fast `Weird` regressions (incl. offload rename/cancel, Evict/Pin CAS), short `cgofuse` POSIX Oracle (150 ops). |
| **Tier 1 (Gate)** | `make test-gate` | ~2–3m | `-race` | Before merge / release | 100% of Go tests: 3,800-step 21×21 `Oracle01`, 3s `Oracle02`, 18-pass `Crash01` + 9-boundary `Crash02`, all `Devil D1–D13`, all `Concur C1–C10`, all `Weird 1–13`, 6-device `internal/sync` CRDT Chaos Oracle (`TestSync01–07`), 3-node full-stack `TestVFSSync01–03`, 11-suite `internal/dirsync` native bidirectional sync & backup torture/chaos suite (`TestDirSync01–11`), its outage, crash, and partial-download tests (`faults_test.go`), its missing-disk tests (`root_test.go`), a crash before every single disk change or commit of a pass (`crash_test.go`), daemons killed and unplugged at random (`kill_test.go`; more histories with `HOLLOW_TEST_SEEDS="<first> <count> <rounds>"`), its file-event and idle-cost tests (`watch_test.go`), CLI end-to-end `cmd/hollow` suite, 1,000-op `cgofuse` POSIX Oracle, and all module suites. |
| **Coverage** | `make test-coverage` | ~50s | atomic | Periodic / PR audit | Deduplicated cross-package statement coverage across `./internal/...` (with `-tags cgofuse`). |
| **Tier 2 (Live)** | `make test-live-fskit` | ~5s | — | FUSE / VFS / kernel changes | Real macOS FSKit kernel mount (`scripts/test_fskit_fsx.sh`): POSIX ops, `mmap(MAP_SHARED)`, dirty & cold-cloud unlink-while-open, 8-thread parallel `fsx` Oracle (`FSX_OPS=4000`, set `FSX_OPS=10000` for full run), `flush` + `evict`, cold remount SHA-256 verify. |
| **Tier 2 (Cloud)** | `make test-live-gdrive` | ~30–60s | — | Store / Packer / GC / release | Real Google Drive + macOS FSKit (`scripts/test_gdrive_live.sh`): 8-way concurrent multi-chunk writes, 16-way cold thundering herd, churn + live Drive GC repack, cold remount SHA-256 verify, guaranteed unmount & Drive cleanup. |
| **Tier 2 (Windows)** | `scripts/test_winfsp_live.ps1` | ~25s | — | Windows / WinFsp / VFS changes | Real Windows 11 + WinFsp (`make test-live-winfsp`): W1–W9 covering `H:` drive mount, atomic overwrite-rename, 6-way parallel R/W, zero-copy `hollow cloud offload` with spaces + read-only `.git/objects` + NTFS Junction (`mklink /J`) + CoW edit, `hollow cloud restore`, `hollow cloud rm -r` + `hollow gc`, cold remount SHA-256 verify, directory mountpoint, **W8 live dual-drive (`H:` ↔ `I:`) WinFsp CRDT sync**, and **W9 native NTFS `hollow sync` (conflicts, read-only replace, Windows exclusive file-lock deferral) + one-way `hollow backup` & snapshot `restore`**. |

> Cross-platform notes:
> - On Linux hosts without `libfuse` C headers, pass `FUSE_TAGS=""` (e.g., `make test-fast FUSE_TAGS=""`).
> - On Windows 11 with WinFsp + MinGW/w64devkit GCC, production binaries build pure Go (`CGO_ENABLED=0`), while `go test -race` (`CGO_ENABLED=1`) links WinFsp headers/libs via `C_INCLUDE_PATH="C:\Program Files (x86)\WinFsp\inc\fuse"` and `LIBRARY_PATH="C:\Program Files (x86)\WinFsp\lib"`.

---

## 2. Four-Layer Completeness Standard

Instead of chasing arbitrary test counts, every core behavior must close a specific completeness dimension:

1. **Layer 1 — Behavioral Reference Oracle (`oracle_fuzz_test.go`, `fuse_posix_oracle_test.go`)**
   - `TestOracle01`: Deterministic state-machine fuzzer driving **21 operations** (`Create`, `OpenWrite`, `HandleWrite/Read/Truncate/Flush/Close`, `FSWriteAt/ReadAt/Truncate`, `Unlink`, `Rename`, `Mkdir`, `Rmdir`, `FlushAll`, `Evict`, `PinUnpin`, `SnapOp`, `RunGC`, `Restart`, `OffloadRestore`) against an in-memory POSIX reference oracle, measuring **21×21 = 441 transition-pair coverage** (~96%+).
   - `TestOracle02`: 16-goroutine concurrent chaos (12 data-plane + 4 control-plane + intermittent cloud 503 faults + context deadlines) checked against all global invariants and cold-restart bit-exact readback.
   - `TestFUSEPosixOracle`: 1,000-op deterministic differential oracle directly driving `cgofuse` callbacks (`Create`, `Open`, `Read`, `Write`, `Truncate`, `Unlink`, `Rename`, `Mkdir`, `Rmdir`, `Symlink`, `Readlink`, `Readdir`, unlink-while-open on both dirty & cold cloud files).
2. **Layer 2 — Crash & Fault Boundary Sweep (`crash_sweep_test.go`)**
   - `TestCrash01`: Deterministic Nth cloud I/O fault sweep across every single `PutPack`/`GetRange`/`DeletePack` call.
   - `TestCrash02`: Explicit power-loss & OS-error boundaries **B1–B9**:
     - `B1` post-PutPack / pre-CommitPack (cloud orphan reclaim)
     - `B2` post-CommitPack / pre-RemoveStaging (staging orphan cleanup)
     - `B3` post-CommitGC / pre-DeleteOldPacks (obsolete pack cleanup)
     - `B4` mid-WriteHandle `kill -9` (new & CoW reconciliation / rollback)
     - `B5+B6` partial `.cow`/`.tmp` files + corrupt `cache_index.json`
     - `B7` total local machine loss -> `RecoverMetaDB` from encrypted cloud snapshot
     - `B8` local disk-full / staging write failure -> original cloud file intact
     - `B9` mid-Offload `kill -9` -> full recovery & cloud upload
3. **Layer 3 — Resource-Envelope & Concurrency Torture (`devil_torture_test.go`, `concurrency_torture_test.go`, `weird_scenarios_test.go`)**
   - **D1–D13**: Oversized packs > RAM/SSD cap, write storms under slow cloud, giant CoW files, pinned > cache cap, phase-shift aging, low-disk floor trim, 10k-file directories, sparse holes.
   - **C1–C10**: Singleflight cancel poisoning, 64-way oversized-pack window thundering herd, 128-way cache contention, 64-writer staging backpressure, same-inode handle/truncate/close races, simultaneous control-plane storms, parallel offload + cancel.
   - **Weird 1–13**: Two-tier quiescence, tiny-pack GC compaction, double-offload basename collision, cancel-without-restore, offload rename-out + restore (`canceledInos` safety), Evict/Pin atomic `CompareAndSetState` vs concurrent writes.
4. **Layer 4 — Real Kernel & Live Cloud (`scripts/test_fskit_fsx.sh`, `scripts/test_winfsp_live.ps1`, `scripts/test_gdrive_live.sh`)**
   - Exercises real macOS kernel VFS page cache (`mmap(MAP_SHARED)`, FSKit upcalls), real Windows 11 + WinFsp kernel mounts (drive letters, directory mounts, NTFS Directory Junctions, read-only `.git/objects`), and live Google Drive OAuth/HTTP/Range-GET/GC.

---

## 3. Five Global System Invariants (`internal/vfs/testharness_test.go`)

Checked uniformly via `assertGlobalInvariants`:

- **INV-1 (Data Conservation)**: Live VFS tree + all snapshots match the Reference Oracle 100% byte-for-byte before and after eviction & cold restart.
- **INV-2 (Zero Staging / Orphan Leaks)**: After `FlushAll` with no open writers, `staging/` has **0 leaked bytes** and SQLite has **0 orphaned dirty rows**.
- **INV-3 (Strict Cache Bounds)**: `SSDUsed <= SSDCap` (unless pinned > cap) and `RAMUsed <= RAMCap + slack`; every extent references a live cloud blob/pack.
- **INV-4 (Zero Data Races)**: Entire Tier-0 and Tier-1 suites run under `go test -race`.
- **INV-5 (Liveness)**: Every `FlushAll`, backpressure wait, singleflight fetch, and GC pass completes within strict deadlines without deadlock.

---

## 4. Module Ownership & Statement Coverage Baseline

Measured via `make test-coverage` (deduplicated cross-package statement coverage):

| Package | Primary Test Files | Statement Coverage | Notes |
|---|---|---:|---|
| `internal/ignore` | `ignore_test.go` | **100.0%** | `.hollowignore` parser, globs, default build-cache matcher |
| `internal/pack` | Exercised via `internal/vfs/*_test.go` | **93.1%** | Adaptive packing, parallel dedup, framing, quiescence, large streams |
| `internal/cache` | `cache_test.go`, `s3gdsf_sim_test.go` | **89.0%** | S3-GDSF+GhostBig+SeqBypass, DRAM ring, index persistence, disk floor |
| `internal/vfs` | `vfs_test.go`, `gc_test.go`, `oracle_fuzz_test.go`, `crash_sweep_test.go`, `devil_torture_test.go`, `concurrency_torture_test.go`, `weird_scenarios_test.go` | **83.5%** | Core VFS, WriteHandle/ReadHandle, Offload/Restore, GC, Snapshots |
| `internal/crypto` | `crypto_test.go` | **81.8%** | XChaCha20-Poly1305 AEAD, BLAKE3, Zstd framing, snapshot encryption |
| `internal/control` | `control_test.go` | **77.3%** | All 15 UDS control-plane HTTP APIs + CLI client |
| `internal/meta` | `meta_test.go` | **76.1%** | SQLite WAL schema, CAS commits, snapshots, GC metadata, recovery |
| `internal/store` | `gdrive_test.go`, `localdir` via `vfs` | **73.7%** | Fake HTTP Drive server (OAuth refresh, 429/503 retry, 308 resumable, Range GET) |
| `internal/mount/fuse` | `fuse_cgofuse_test.go`, `fuse_posix_oracle_test.go` + Tier-2 `test_fskit_fsx.sh` | **46.5%** | Callback logic covered in Tier-0/1; OS mount bootstrap covered in Tier-2 |
| `internal/mount/nfs` | `nfs_test.go` | **87.8%** | NFSv3 server for macOS without extensions: protocol, durability, permissions, parallel writes, garbage input, a live mount |

---

## 5. Random Histories of Everything at Once

Most serious bugs were not in one feature but between two of them. These tests let several machines share a vault and do random things at the same time, and then compare every tree and every byte. Each history has a number, so that a failure can be repeated.

| Test | What happens in it |
|---|---|
| `TestEverythingTogether` (`internal/dirsync`) | 2–3 machines with synced and backed up folders: the same file made on several of them, edits, renames, permissions, links, rules, lost connections, read errors, killed processes, checkpoints that take the place of journals, garbage collection. Backups are restored and compared. |
| `TestMountsTogether` (`internal/vfs`) | 2–3 mounted drives with `--sync`: the same file made on several of them, edits, moves, deletions, hard links, conflicts, lost connections, restarts. |
| `TestCrashAtEveryStep`, `TestCrashWhileFilesLeave`, `TestKilledDaemonsLoseNothing`, `TestKilledBackupsLoseNothing` (`internal/dirsync`) | The process ends before every single change on the disk, or at any time. |
| `TestPagesRandomChanges` (`internal/dirsync`) | Databases and sparse files that change at random between snapshots. |
| `TestVaultWithManyMachinesAndGCs` (`internal/dirsync`) | Machines and drives that back up, sync, and collect garbage in one vault without any grace period. Also runs on Google Drive. |
| `TestRepackKeepsAllBlobs`, `TestRepackThatFails` (`internal/dirsync`) | A gc that moves blobs of random snapshots into new packs, and fails at any request. `TestRepackScale` shows the memory it needs. |
| `TestCheckpointsAtRandom` (`internal/sync`) | Machines that join, stay away, restart, or never come back while others write checkpoints and delete journals. Some of them announce their checkpoints like older versions, which is not at all. |
| `TestTwinsAtRandom` (`internal/sync`) | Several users edit, move, and delete files that are the same. |
| `TestDeltasRestoreTheEngine`, `TestManyChangesInSeveralJournals` (`internal/sync`) | The saved state and what is published in parts are the same as the whole. |
| `TestManyBlobsAtOnce` (`internal/meta`) | The index of a random vault is written in one go and row by row, and both databases are the same. |

```bash
HOLLOW_TEST_SEEDS="1000 100 30" go test -run TestEverythingTogether ./internal/dirsync   # first number, count, rounds
HOLLOW_TEST_FIRST_SEED=500 HOLLOW_TEST_SEEDS=100 go test -run TestPagesRandomChanges ./internal/dirsync
HOLLOW_TEST_SEEDS="1000 200" go test -run 'TestRepack(KeepsAllBlobs|ThatFails)' ./internal/dirsync
HOLLOW_TEST_LISTS="54 4 50000 50" go test -v -run TestRepackScale ./internal/dirsync   # snapshots, files, blobs per file, bytes per blob
HOLLOW_TEST_DRIVE=<rclone.conf>:<section>:<empty folder> go test -run TestVaultWithManyMachinesAndGCs ./internal/dirsync
```

`full_disk_test.go`, `cold_rounds_test.go`, and `power_cut_test.go` in `internal/vfs` cover a disk that fills up, the number of round trips of a cold read, and what is left after a power cut.
