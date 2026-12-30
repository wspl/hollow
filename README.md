# Hollow

[![CI](https://github.com/wspl/hollow/actions/workflows/ci.yml/badge.svg)](https://github.com/wspl/hollow/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/wspl/hollow)](https://github.com/wspl/hollow/releases/latest)
[![Platforms](https://img.shields.io/badge/platforms-macOS%20%7C%20Linux%20%7C%20Windows-blue)](#platform-mount-drivers)
[![Go](https://img.shields.io/github/go-mod/go-version/wspl/hollow)](go.mod)
[![License: MITNC-1.0](https://img.shields.io/badge/License-MITNC--1.0-red.svg)](LICENSE)

**English** | [简体中文](README.zh-CN.md)

Hollow is a serverless, local-first, end-to-end encrypted filesystem written in Go for high-latency cloud storage (such as Google Drive), unifying on-demand virtual cloud drives, bidirectional folder synchronization, and one-way snapshot backups.

All connected devices share a single encrypted vault with global BLAKE3 content deduplication, requiring no dedicated metadata or sync server.

## Key Capabilities

- **Client-Side End-to-End Encryption**: All data packs, directory metadata, synchronization journals, and snapshots are encrypted locally with XChaCha20-Poly1305 AEAD prior to upload.
- **High-RTT Pack Engine**: Directory-grouped `16–64 MiB` immutable `.hpk` packs eliminate per-file API request storms. Random-access 64 KiB encrypted frames and lazy copy-on-write (`O_RDWR`) minimize network amplification for partial reads and updates.
- **Local-Speed Metadata & Incremental Recovery**: An embedded SQLite WAL index and local staging keep `ls`, `stat`, `rename`, hard links, and foreground writes at local disk latency. Metadata is backed up via streaming `HLWS2` base snapshots and `HLWD1` encrypted incremental delta journals with automatic compaction.
- **Zero-Copy Directory Offload**: Moves local directories atomically into staging on the same volume, replaces them with symlinks or NTFS junctions, and reclaims local space incrementally as packs commit.
- **Consistent Server Backups & Read-Only Snapshot Mounts**: Supports consistent backup of live SQLite databases (without a temporary copy in WAL mode), sparse file preservation with FastCDC, low-memory `--snapshot-only` mode (`30.8 MiB` peak heap at 100K files) that uploads only the changed 4 KiB pages of databases and disk images, pre/post hooks, and instant read-only `/.backups/<id>/` mounting from any blank host.
- **Serverless Multi-Device Synchronization**: Lock-free per-device encrypted CRDT journals provide cycle-free directory moves, deterministic conflict preservation, checkpoint compaction, and multi-device-safe garbage collection.
- **Adaptive Tiered Caching & Zero-Decrypt Defragmentation**: Combines DRAM and SSD caching (`S3-GDSF V3`), per-directory prefetch locality detection, zero-bandwidth dead-pack garbage collection (Gear 1), and zero-decrypt sparse/tiny pack compaction across Cloud and Backup snapshots (Gear 2).

## Installation

```bash
# macOS / Linux
curl -fsSL https://raw.githubusercontent.com/wspl/hollow/main/scripts/install.sh | sh
```

```powershell
# Windows (PowerShell)
irm https://raw.githubusercontent.com/wspl/hollow/main/scripts/install.ps1 | iex
```

Run `hollow update` to upgrade in place (`--check`, or `--auto-update` on `mount` and `sync run`). Prebuilt release archives and SHA-256 checksums are published on [GitHub Releases](https://github.com/wspl/hollow/releases/latest). Building from source requires Go 1.27+ (`make build-all`).

## Usage Overview

Hollow exposes eight primary commands (`init`, `mount`, `cloud`, `sync`, `backup`, `status`, `gc`, `service`) across three storage modes:

| Mode | Local Footprint | Mount Driver Required | Direction | Primary Use Cases |
|---|---|---|---|---|
| **Cloud** (`mount` + `cloud`) | Zero at rest (bounded cache, `pin`/`evict`) | Yes (FUSE / WinFsp / NFS) | Bidirectional (`--sync`) | Cold repositories, media archives, disk expansion |
| **Sync** (`sync`) | Full native directory (offline access) | No | Bidirectional (CRDT) | Active workspaces, notes, cross-device files |
| **Backup** (`backup`) | Native directory (strictly read-only) | No | One-way + snapshots | Server datasets, photo libraries (`mirror` / `append-only`) |

### Initialize or Join a Vault

```bash
hollow init --backend gdrive --vault-folder hollow-vault                            # initialize a new vault
hollow init --master-key <64-hex-key> --backend gdrive --vault-folder hollow-vault  # join from another host
```

To keep a vault in a shared folder or a Shared Drive, pass `--root-folder-id <folder-id>` and/or `--drive-id <shared-drive-id>`. When omitted, `init` and `recover` take them from the rclone remote's `root_folder_id` and `team_drive` keys and print where the vault is anchored. If an existing vault lives at the My Drive root while your rclone remote sets `root_folder_id`, pass `--root-folder-id root` when joining or recovering it. They are then saved in the Hollow config, so later changes to the remote do not move an existing vault; configs without them stay at the My Drive root. Accessing shared folders or Shared Drives requires the rclone remote to use the full `drive` scope (`drive.file` only sees files Hollow created). In a Shared Drive, Content managers cannot hard-delete, so Hollow moves such files to Trash instead.

### Cloud Mode (Virtual Drive & Offload)

```bash
hollow mount --sync --device-id macbook --compression fast --auto-compact-tiny ~/HollowMnt  # macOS / Linux (use H: on Windows)
hollow service install --mount ~/HollowMnt                                          # mount at login (macOS / Linux)
hollow cloud offload ~/Projects/old-project                                         # zero-copy offload (--policy drop-caches --dry-run)
hollow cloud list --json && hollow cloud jobs --json
hollow cloud pin /offloads/old-project && hollow cloud evict /offloads/old-project
hollow cloud fetch --files-from list.txt                                            # fill the cache before many small files are read
hollow cloud restore ~/Projects/old-project                                         # hydrate back to a local directory
hollow cloud snap create before-cleanup                                             # browse read-only at <mount>/.snapshots/<name>/
hollow cloud rm -r /offloads/proj/node_modules                                      # atomic subtree deletion (bypasses FUSE)
hollow cloud purge /offloads/old-secret                                             # scrub from live tree, snapshots, and packs
hollow cloud db backup                                                              # incremental metadata delta (--full for base; cloud db recover to restore)
```

New files are written to the local disk first. You can copy more into the drive than the disk has free, at the speed of the upload, but each single file has to fit. With `--sync`, a hard link becomes a copy, because all machines know a file at one place.

### Sync Mode (Native Folder, No Mount Driver)

```bash
hollow sync add ~/Notes /notes
hollow sync now                                                                     # one-shot sync (--vfs to include mounted drive)
hollow sync run                                                                     # continuous background sync
hollow sync conflicts --json && hollow sync resolve /notes/file.conflict...
hollow sync devices --json
```

Sync folders leave out `*.tmp`, `*.swp`, `*.swo`, `.DS_Store`, `Thumbs.db`, `desktop.ini`, and the lock files of open office documents (`~$*`, `.~lock.*`). `.hollowignore`, which is synced itself, excludes more. A new rule only stops syncing: files that were already synced stay on every device, and deleting one of them no longer affects the others.

If a file changes on two machines at the same time, both versions stay: one keeps the name, and the other gets `(conflict-…)` added to it. If both have the same content, there is only one file. A file that cannot be read or written on one machine is left out there and reported by `hollow sync list`, while everything else goes on.

Every synced folder contains a small `.hollow-folder` file. If it is missing because a disk is not connected or the folder was moved, that folder pauses, deletes nothing elsewhere, and resumes on its own once it is back.

### Backup Mode (One-Way Snapshots)

```bash
hollow backup add ~/Photos /backups/photos --policy mirror --snapshot=true          # or --policy append-only
hollow backup add /srv/blobs /backups/blobs --snapshot-only --pre-hook "./freeze.sh" --post-hook "./thaw.sh"
hollow backup run                                                                   # or --watch --interval 5m
hollow backup snapshots --json
sqlite3 ~/HollowMnt/.backups/<snapshot-id>/app.sqlite "SELECT COUNT(*) FROM events;"  # query historical snapshots without full restore
hollow backup restore <snapshot-id> ./restored-photos
hollow backup delete <snapshot-id>
hollow backup prune --keep-hourly 48 --keep-daily 30 --keep-monthly -1 --dry-run    # thin out old snapshots; -1 keeps all
```

A backup contains every file, except the lock files of open office documents (`~$*`, `.~lock.*`), sockets, pipes, and devices, and what `.hollowignore`, `--ignore`, or `--ignore-defaults` exclude. The report lists all of these with the rule that applied. The `-wal` and `-shm` files of SQLite databases are not listed: their content is part of the stored database. A restore does not download files that are already there with the same content.

If a file cannot be backed up, the rest still is. The report names the file and the reason, and `hollow backup run` exits with an error when waiting will not help or the file has been missing for over an hour. `hollow backup list` shows what is missing.

### Status & Garbage Collection

```bash
hollow status --json
hollow gc --dry-run                                                                 # show what would be removed
hollow gc --dead-only                                                               # Gear 1: remove packs that nothing uses (zero data transfer)
hollow gc --min-live 0.60 --min-pack-mb 4                                           # Gear 2: zero-decrypt compaction (Cloud & Backup)
hollow gc --max-move-mb 4096                                                        # compact at most 4 GiB now, the emptiest packs first
hollow gc --scan-orphans                                                            # also remove what machines that are gone have left behind
```

> **Note:** Hollow does not read `.gitignore`, so untracked files such as `.env` or private keys are included. Configure exclusions via `.hollowignore`, `--ignore-defaults`, or `--policy drop-caches`.

## Benchmarks & Comparison

### Feature Comparison

| Capability | **Hollow** | **rclone (+ crypt)** | **JuiceFS** | **Syncthing** | **Restic** |
|---|---|---|---|---|---|
| On-demand virtual drive | FSKit / FUSE3 / WinFsp / NFS | FUSE / WinFsp | FUSE | No | Read-only |
| Native bidirectional sync | Yes (`sync`) | Experimental (`bisync`) | No | Yes | No |
| One-way backup & snapshots | Yes (`backup`) | External scripts | Snapshots | Send-only | Yes |
| Small-file pack aggregation | `16–64 MiB` `.hpk` | No (1 object/file) | 4 MiB chunks | Peer-to-peer | Packs |
| Always-on E2EE & dedup | Yes | E2EE only (`crypt`) | Optional | TLS only | Yes |
| External metadata server | None | None | Redis / SQL / TiKV | None | None |
| Zero-copy folder offload | Yes | No | No | No | No |
| Live SQLite online backup | Automatic | No (corruption risk) | No | No | External scripts |
| Sparse images & CDC | Yes (sparse restore) | No (dense) | Fixed 4 MiB | Blocks only | CDC (dense restore) |
| Mountable encrypted snapshots | `/.backups/<id>/` (any host) | No | Local only | No | `restic mount` (RO) |

### Challenging Cloud Workloads

All four systems were evaluated offline on **Linux FUSE3** with client-side E2EE enabled against the same deterministic harsh-cloud emulator (`scripts/harshcloud`: **800 ms RTT, 25 req/s quota, 100 Mbps bandwidth**) using identical high-entropy datasets:

| Workload | **Hollow** | **JuiceFS** | **rclone + crypt** | **Restic** |
|---|---:|---:|---:|---:|
| 64 MiB Parquet 1-col / 1-RG query (`duckdb`) | 2.47 s / **327 KiB** | 3.51 s / 28.0 MiB | 5.61 s / 20.7 MiB | **1.65 s** / 2.27 MiB |
| 60 MiB MP4 (`moov` at EOF): `ffprobe` + `ffmpeg -ss 30` | 3.35 s / **1.85 MiB** | 4.70 s / 20.7 MiB | 6.15 s / 66.8 MiB | **2.56 s** / 3.04 MiB |
| Direct `sqlite3` `SELECT` on 64 MiB cloud DB | 2.43 s / **192 KiB** | 3.37 s / 20.0 MiB | 3.94 s / 47.0 MiB | **1.63 s** / 896 KiB |
| Extract 1 file from 64 MiB cloud ZIP | 2.44 s / **1.38 MiB** | **1.71 s** / 8.13 MiB | 5.50 s / 39.5 MiB | 2.44 s / 3.84 MiB |
| 128 MiB sparse image (4 MiB data) + 8×4 KiB delta | 4.01 / 1.07 MiB *(sparse restore)* | 4.00 MiB / **34 KiB** *(dense)* | 132 / 128 MiB *(dense)* | 4.00 / 3.76 MiB *(dense)* |
| Live 32 MiB WAL SQLite DB + 20 KiB WAL append | **38 KiB** *(online `ok`)* | 32.2 MiB *(raw copy)* | 32.2 MiB *(raw copy)* | 33 KiB *(corrupt live)* |
| Blank-host RO `sqlite3` on WAL backup | **2.44 s / 344 KiB** | `disk I/O error` | — | Unsafe *(corrupt / drops WAL)* |
| 100K-file backup + 10-file incr *(peak RSS)* | 26.2 / **8.6 s** (**228 / 36 MiB**) | Stalls (`39/100K` in 30 s) | Stalls (`288/100K` in 30 s) | **21.2** / 11.8 s (358 / 140 MiB) |
| 60-round churn (retain 7) + GC / defrag *(40 MiB live)* | **42.5 s** / **40.1 MiB** (**2 packs**) | No pack defrag (1,400 objs) | — | 49.9 s / **40.1 MiB** (4 packs) |

*Methodology notes: Sparse restore measures actual allocated disk blocks (`4.0 MiB` on Hollow vs. `128.0 MiB` dense on JuiceFS, rclone, and Restic; JuiceFS delta used in-place FUSE writes). The SQLite row uses `--snapshot-only`; the default backup mode uploads about 370 KiB. Live WAL SQLite consistency was verified under a concurrent writer with `wal_checkpoint(PASSIVE)`: Hollow passes `PRAGMA integrity_check = ok` by reading one consistent state and normalizes WAL headers for read-only `/.backups/` queries, whereas raw copies in Restic produced B-tree corruption and `?immutable=1` omitted uncommitted WAL rows. JuiceFS requires an external metadata service and returned `disk I/O error` on read-only WAL queries; rclone lacks snapshots and pack defragmentation.*

### Deterministic Harsh-Cloud Benchmark

Evaluated on **Linux FUSE3** with client-side E2EE against `scripts/harshcloud` (**800 ms RTT, 25 req/s quota, 100 Mbps bandwidth**) using incompressible random data (`200 × 64 KiB` across 2 directories plus `2 × 64 MiB`). Reproducible via `scripts/bench_harsh_cloud_linux.sh` (or `scripts/bench_harsh_cloud.sh` on macOS FSKit).

| Workload (Cold Cache) | **Hollow** | **JuiceFS** | **rclone + crypt** | **Restic** |
|---|---:|---:|---:|---:|
| Upload `200 × 64 KiB` | **5.61 s** | 10.56 s | 24.28 s | 12.02 s |
| Cold `ls -la` (200 files) | **0.01 s** | **0.01 s** | 2.50 s | 0.95 s |
| Cold serial read (30 thumbnails) | **1.90 s** | 24.22 s | 24.21 s | 24.20 s |
| Cold 16-way concurrent read (100 thumbnails) | **1.10 s** | 5.68 s | 7.27 s | 16.10 s |
| Cold 4 KiB random read (32 ops @ 16-way) | **1.62 s** | 7.62 s | 12.42 s | 10.85 s |
| Random-read wire traffic (`32 × 4 KiB`) | **1.9 MiB** | 84.0 MiB | 100.1 MiB | 53.3 MiB |
| Cold sequential read (64 MiB) | 8.7 MB/s | **9.1 MB/s** | 7.5 MB/s | 1.7 MB/s |
| Warm re-read (30 thumbnails) | **0.005 s** | 0.006 s | 0.042 s | 25.03 s |
| Foreground `rm -rf` (100 files) | **0.02 s** | **0.02 s** | 80.54 s | — |

*Restic mount is read-only (`rm -rf` not applicable). JuiceFS used SQLite metadata + S3 + RSA E2EE; rclone used S3 + crypt with `--vfs-cache-mode full --use-server-modtime`; Restic used REST Server v2.*

### Cache Eviction Policy Benchmark

Five eviction policies evaluated across 12 representative desktop and build workloads (`Hit Rate / SSD Write Amplification`, where Write Amp = `SSD bytes written / cache capacity`; lower is better):

| Workload (Cache Capacity) | Plain LRU | ZFS ARC | S3-FIFO | Pure GDSF | **Hollow S3-GDSF V3** |
|---|---:|---:|---:|---:|---:|
| Desktop + 6 GB video + grep (512 MiB) | 0.0% / 13.3 | 100.0% / 12.8 | 100.0% / 12.8 | 94.9% / 12.9 | **100.0% / 0.8** |
| Over-capacity cyclic scan (256 MiB) | 0.0% / 7.8 | 0.0% / 7.8 | 53.7% / 4.7 | 19.5% / 6.5 | **59.8% / 4.5** |
| 50K small-file grep storm (256 MiB) | 0.0% / 3.8 | 100.0% / 3.4 | 100.0% / 3.4 | 0.0% / 3.8 | **100.0% / 3.4** |
| Working-set shift 16 KiB → 256 KiB (64 MiB) | 100.0% / 1.4 | 100.0% / 2.0 | 100.0% / 2.0 | 0.0% / 18.3 | **100.0% / 2.7** |
| Video edit scrub + export (32 MiB) | 19.3% / 90.6 | 98.6% / 82.4 | 99.3% / 82.2 | 99.0% / 81.7 | **100.0% / 6.4** |
| Cargo / Node build storm (32 MiB) | 34.2% / 19.5 | 85.8% / 16.9 | 90.1% / 16.7 | 73.8% / 20.6 | **93.6% / 16.6** |
| **12-Workload Mean Hit Rate** | 44.5% | 81.5% | 86.1% | 53.0% | **86.9%** |
| **12-Workload Total SSD Write Amp** | 323.3 | 306.6 | 306.0 | 356.1 | **60.9** |

## Architecture

```text
     ┌───────────────────────────────┐     ┌───────────────────────────────┐
     │         Virtual Drive         │     │    Local Folders (no FUSE)    │
     │  FSKit / FUSE3 / WinFsp / NFS │     │         sync / backup         │
     └───────────────┬───────────────┘     └───────────────┬───────────────┘
                     └──────────────────┬──────────────────┘
                                        ▼
  ┌───────────────────────────────────────────────────────────────────────────┐
  │                              Hollow (Local)                               │
  │                                                                           │
  │  ┌───────────────────────────────┐     ┌───────────────────────────────┐  │
  │  │     Local Cache & Staging     │     │       SQLite WAL Index        │  │
  │  │    RAM + SSD, local writes    │◄───►│   file tree, sync baseline    │  │
  │  └───────────────┬───────────────┘     └───────────────┬───────────────┘  │
  │                  │ chunk, BLAKE3 dedup                 │ CRDT ops         │
  │                  ▼ Zstd + XChaCha20                    ▼ (no server)      │
  │  ┌───────────────────────────────┐     ┌───────────────────────────────┐  │
  │  │      Packer & Decryptor       │     │       CRDT Sync Engine        │  │
  │  │  16-64 MiB immutable packs    │◄───►│    journals, conflicts, GC    │  │
  │  └───────────────┬───────────────┘     └───────────────┬───────────────┘  │
  └──────────────────┼─────────────────────────────────────┼──────────────────┘
                     │ PUT packs / Range GET               │ PUT / poll logs
                     ▼                                     ▼
  ┌───────────────────────────────────────────────────────────────────────────┐
  │              Cloud Object Storage (Google Drive / localdir)               │
  │                                                                           │
  │  ┌───────────────────────────────┐     ┌───────────────────────────────┐  │
  │  │  Encrypted Data Packs (.hpk)  │     │  Encrypted Journals & Snaps   │  │
  │  │       content-addressed       │     │     per-device, lock-free     │  │
  │  └───────────────▲───────────────┘     └───────────────▲───────────────┘  │
  └──────────────────┼─────────────────────────────────────┼──────────────────┘
                     │                                     │
                     └──────────────────┬──────────────────┘
                                        │  same vault + master key
                               ┌────────┴────────┐
                               │  Other Devices  │
                               │  Mac/Win/Linux  │
                               └─────────────────┘
```

## Platform Mount Drivers

| Platform | Driver | Prerequisite | Offload Link |
|---|---|---|---|
| **Linux** | Pure Go FUSE3 (`hanwen/go-fuse/v2`) | `/dev/fuse`, `fuse3` package | Symlink |
| **macOS (FUSE)** | `cgofuse` → macFUSE 5.5+ (FSKit) / FUSE-T | `brew install --cask macfuse` | Symlink |
| **macOS (Zero-dep)** | Loopback NFSv3 (`--mode nfs`) | None | Symlink |
| **Windows** | Pure Go `cgofuse` → WinFsp | `winget install WinFsp.WinFsp` | NTFS Junction (no admin) |

## Testing & License

- [Testing Architecture](docs/testing.md) — Three-tier verification suite (`make test-fast`, `make test-gate`, `make test-coverage`, plus live FSKit, WinFsp, and Google Drive integration suites).
- Licensed under the [MIT + NO CLAUDE License (MITNC-1.0)](LICENSE) (`LicenseRef-MITNC-1.0`).
