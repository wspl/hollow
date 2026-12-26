# Hollow

[![CI](https://github.com/wspl/hollow/actions/workflows/ci.yml/badge.svg)](https://github.com/wspl/hollow/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/wspl/hollow)](https://github.com/wspl/hollow/releases/latest)
[![Platforms](https://img.shields.io/badge/platforms-macOS%20%7C%20Linux%20%7C%20Windows-blue)](#平台挂载驱动)
[![Go](https://img.shields.io/github/go-mod/go-version/wspl/hollow)](go.mod)
[![License: MITNC-1.0](https://img.shields.io/badge/License-MITNC--1.0-red.svg)](LICENSE)

[English](README.md) | **简体中文**

Hollow 是一个使用 Go 编写的无服务端、本地优先、端到端加密文件系统，面向高延迟云存储（如 Google Drive），集按需虚拟云盘、双向目录同步与单向快照备份于一体。

所有接入设备共享同一个加密仓库（Vault）及全局 BLAKE3 内容去重，无需部署任何中心元数据或同步服务端。

## 核心特性

- **客户端端到端加密**：所有数据包、目录元数据、同步日志及快照均在上传前通过 XChaCha20-Poly1305 AEAD 完成本地加密。
- **面向高延迟的打包引擎**：按目录聚合生成 `16–64 MiB` 不可变 `.hpk` 数据包，消除海量小文件带来的 API 请求风暴；配合 64 KiB 可随机寻址加密帧与延迟写时复制（`O_RDWR`），将随机读与局部修改的网络放大降至最低。
- **本地级元数据性能与增量灾备**：内置 SQLite WAL 索引与本地暂存区，使 `ls`、`stat`、`rename`、硬链接及前台写入保持本地磁盘延迟；元数据通过 `HLWS2` 流式全量基线与 `HLWD1` 加密增量日志持续备份并自动压缩。
- **零拷贝目录卸载（Offload）**：在同一卷内将本地目录原子移入暂存区，在原路径保留符号链接或 NTFS Junction，随数据包上传完成逐包即时释放本地磁盘空间。
- **一致性服务端备份与只读快照挂载**：支持热写中的 SQLite 一致性备份（WAL 模式无需临时副本）、原生稀疏文件空洞保留与 FastCDC 分块、低内存 `--snapshot-only` 直传模式（10 万文件峰值堆内存 `30.8 MiB`，数据库与磁盘镜像仅上传发生变化的 4 KiB 页）、中断安全钩子，以及在任意空白主机上即刻只读挂载 `/.backups/<id>/`。
- **无服务端多端双向同步**：基于按设备隔离的无锁加密 CRDT 日志，提供无环目录移动、确定性冲突保留、检查点日志裁剪以及多端安全垃圾回收。
- **自适应分级缓存与免解密碎片整理**：融合 DRAM 与 SSD 两级缓存（`S3-GDSF V3`）、按目录粒度的预读局部性检测、零带宽死包清理（Gear 1），以及跨 Cloud 与 Backup 快照的免解密稀疏包/小包整理（Gear 2）。

## 安装

```bash
# macOS / Linux
curl -fsSL https://raw.githubusercontent.com/wspl/hollow/main/scripts/install.sh | sh
```

```powershell
# Windows (PowerShell)
irm https://raw.githubusercontent.com/wspl/hollow/main/scripts/install.ps1 | iex
```

执行 `hollow update` 可原地更新（支持 `--check`，亦可在 `mount` 与 `sync run` 中启用 `--auto-update`）。各平台预编译包及 SHA-256 校验和发布于 [GitHub Releases](https://github.com/wspl/hollow/releases/latest)；从源码构建需 Go 1.27+，执行 `make build-all` 即可。

## 快速开始

Hollow 提供八个顶层命令（`init`、`mount`、`cloud`、`sync`、`backup`、`status`、`gc`、`service`），覆盖三种目录工作模式：

| 模式 | 本地空间占用 | 是否需要挂载驱动 | 同步方向 | 适用场景 |
|---|---|---|---|---|
| **Cloud**（`mount` + `cloud`） | 静默期为 0（有界缓存，支持 `pin`/`evict`） | 是（FUSE / WinFsp / NFS） | 双向（`--sync`） | 冷项目归档、媒体库、本地磁盘扩容 |
| **Sync**（`sync`） | 完整原生目录（支持离线本地读写） | 否 | 双向（CRDT） | 笔记、活跃工作区、日常跨设备文件 |
| **Backup**（`backup`） | 原生目录（严格只读） | 否 | 单向 + 历史快照 | 服务端数据、相册库（`mirror` / `append-only`） |

### 初始化或加入仓库

```bash
hollow init --backend gdrive --vault-folder hollow-vault                            # 首次初始化仓库
hollow init --master-key <64-hex-key> --backend gdrive --vault-folder hollow-vault  # 在其他设备加入同一仓库
```

### Cloud 模式（虚拟云盘与目录卸载）

```bash
hollow mount --sync --device-id macbook --compression fast --auto-compact-tiny ~/HollowMnt  # macOS / Linux（Windows 使用盘符如 H:）
hollow service install --mount ~/HollowMnt                                          # 登录时自动挂载（macOS / Linux）
hollow cloud offload ~/Projects/old-project                                         # 零拷贝卸载（支持 --policy drop-caches --dry-run）
hollow cloud list --json && hollow cloud jobs --json
hollow cloud pin /offloads/old-project && hollow cloud evict /offloads/old-project
hollow cloud fetch --files-from list.txt                                            # 大量读取小文件之前，先一次取到缓存
hollow cloud restore ~/Projects/old-project                                         # 拉回并还原为本地目录
hollow cloud snap create before-cleanup                                             # 于 <mount>/.snapshots/<name>/ 只读浏览
hollow cloud rm -r /offloads/proj/node_modules                                      # 原子子树删除（绕过 FUSE 开销）
hollow cloud purge /offloads/old-secret                                             # 从现网目录、快照及数据包中彻底清除
hollow cloud db backup                                                              # 增量元数据备份（--full 强制全量；恢复使用 cloud db recover）
```

新文件会先写入本地磁盘。拷入云盘的总量可以超过本地剩余空间，此时速度取决于上传；但单个文件必须能放进本地磁盘。启用 `--sync` 后，硬链接会变成独立的副本，因为各设备只按一个路径识别一个文件。

### Sync 模式（原生目录双向同步，无需 FUSE）

```bash
hollow sync add ~/Notes /notes
hollow sync now                                                                     # 单次同步（加 --vfs 可同步已挂载云盘）
hollow sync run                                                                     # 持续后台同步
hollow sync conflicts --json && hollow sync resolve /notes/file.conflict...
hollow sync devices --json
```

同步目录不会同步 `*.tmp`、`*.swp`、`*.swo`、`.DS_Store`、`Thumbs.db`、`desktop.ini`，以及办公软件打开文档时生成的锁文件（`~$*`、`.~lock.*`）。可用 `.hollowignore` 排除更多内容，该文件本身也会同步。新增规则只会停止同步：已同步过的文件仍保留在各设备上，此后在某一设备上删除它们，不会影响其他设备。

同一文件在两台设备上同时被修改时，两个版本都会保留：一个沿用原名，另一个的文件名会加上 `(conflict-…)`；如果内容相同，则只保留一个文件。某台设备上无法读取或写入的文件会被跳过，并由 `hollow sync list` 列出，其余文件照常同步。

每个同步目录中都有一个 `.hollow-folder` 小文件。若因磁盘未连接或目录被移走而找不到该文件，该目录会暂停同步，不会删除其他设备上的文件；目录恢复后自动继续。

### Backup 模式（单向只读备份与快照）

```bash
hollow backup add ~/Photos /backups/photos --policy mirror --snapshot=true          # 或使用 --policy append-only
hollow backup add /srv/blobs /backups/blobs --snapshot-only --pre-hook "./freeze.sh" --post-hook "./thaw.sh"
hollow backup run                                                                   # 或使用 --watch --interval 5m
hollow backup snapshots --json
sqlite3 ~/HollowMnt/.backups/<snapshot-id>/app.sqlite "SELECT COUNT(*) FROM events;"  # 无需全量恢复即可直接查询历史快照
hollow backup restore <snapshot-id> ./restored-photos
hollow backup delete <snapshot-id>
hollow backup prune --keep-hourly 48 --keep-daily 30 --keep-monthly -1 --dry-run    # 按规则清理旧快照；-1 表示全部保留
```

备份包含目录中的所有文件，仅以下内容除外：办公软件的锁文件（`~$*`、`.~lock.*`），套接字、管道与设备文件，以及由 `.hollowignore`、`--ignore` 或 `--ignore-defaults` 排除的内容。报告会列出所有被跳过的内容及对应规则。SQLite 数据库的 `-wal` 与 `-shm` 文件不单独列出，其内容已包含在备份的数据库中。恢复时，目标目录中内容相同的文件不会重复下载。

若某个文件无法备份，其余文件仍会正常备份。报告会列出该文件及原因；若等待无法解决，或该文件已连续缺失超过一小时，`hollow backup run` 将返回错误。`hollow backup list` 可查看当前缺失的文件。

### 状态查看与垃圾回收

```bash
hollow status --json
hollow gc --dry-run                                                                 # 仅显示将被清理的内容
hollow gc --dead-only                                                               # Gear 1：清理不再使用的数据包（零流量传输）
hollow gc --min-live 0.60 --min-pack-mb 4                                           # Gear 2：免解密稀疏包与小包整理（覆盖 Cloud 与 Backup）
hollow gc --max-move-mb 4096                                                        # 本次最多整理 4 GiB，优先处理有效数据最少的数据包
hollow gc --scan-orphans                                                            # 同时清理已停用设备遗留的数据包
```

> **注意**：Hollow 不会读取 `.gitignore`，因此 `.env`、私钥等未纳入版本控制的文件同样会被包含在内。如需过滤，请显式配置 `.hollowignore`、`--ignore-defaults` 或 `--policy drop-caches`。

## 基准测试与对比

### 功能对比

| 维度 | **Hollow** | **rclone (+ crypt)** | **JuiceFS** | **Syncthing** | **Restic** |
|---|---|---|---|---|---|
| 按需虚拟云盘 | FSKit / FUSE3 / WinFsp / NFS | FUSE / WinFsp | FUSE | 不支持 | 仅只读 |
| 原生双向同步 | 支持（`sync`） | 实验性（`bisync`） | 不支持 | 支持 | 不支持 |
| 单向备份与历史快照 | 支持（`backup`） | 需外部脚本 | 支持快照 | 仅单向发送 | 支持 |
| 小文件聚合打包 | `16–64 MiB` `.hpk` | 不支持（一文件一对象） | 4 MiB 分块 | 点对点 | Pack 包 |
| 全链路 E2EE + 去重 | 支持 | 仅 E2EE（`crypt`） | 可选 | 仅传输层 TLS | 支持 |
| 外部元数据服务依赖 | 无 | 无 | Redis / SQL / TiKV | 无 | 无 |
| 零拷贝目录卸载 | 支持 | 不支持 | 不支持 | 不支持 | 不支持 |
| 热写 SQLite 在线备份 | 自动 | 不支持（存在损坏风险） | 不支持 | 不支持 | 需外部脚本 |
| 稀疏镜像与变长分块 | 支持（稀疏还原） | 不支持（稠密） | 固定 4 MiB | 仅块级 | CDC（稠密还原） |
| 加密备份快照即时挂载 | `/.backups/<id>/`（任意主机） | 不支持 | 仅本地 | 不支持 | `restic mount`（只读） |

### 典型高难度云端负载测试

四款工具均在 **Linux FUSE3** 上开启客户端端到端加密，接入同一确定性高延迟云端模拟器（`scripts/harshcloud`：**800 ms RTT、25 req/s 配额、100 Mbps 带宽**），使用完全一致的高熵数据集运行：

| 负载场景 | **Hollow** | **JuiceFS** | **rclone + crypt** | **Restic** |
|---|---:|---:|---:|---:|
| 64 MiB Parquet 单列 / 单 RowGroup 查询（`duckdb`） | 2.47 s / **327 KiB** | 3.51 s / 28.0 MiB | 5.61 s / 20.7 MiB | **1.65 s** / 2.27 MiB |
| 60 MiB MP4（`moov` 位于文件尾）：`ffprobe` + `ffmpeg -ss 30` | 3.35 s / **1.85 MiB** | 4.70 s / 20.7 MiB | 6.15 s / 66.8 MiB | **2.56 s** / 3.04 MiB |
| 直接对 64 MiB 云端 SQLite 执行 `SELECT` | 2.43 s / **192 KiB** | 3.37 s / 20.0 MiB | 3.94 s / 47.0 MiB | **1.63 s** / 896 KiB |
| 从 64 MiB 云端 ZIP 中解压单个文件 | 2.44 s / **1.38 MiB** | **1.71 s** / 8.13 MiB | 5.50 s / 39.5 MiB | 2.44 s / 3.84 MiB |
| 128 MiB 稀疏镜像（4 MiB 有效数据）+ 8×4 KiB 增量 | 4.01 / 1.07 MiB *（稀疏还原）* | 4.00 MiB / **34 KiB** *（稠密）* | 132 / 128 MiB *（稠密）* | 4.00 / 3.76 MiB *（稠密）* |
| 热写 32 MiB WAL SQLite + 20 KiB WAL 追加 | **38 KiB** *（在线 `ok`）* | 32.2 MiB *（原始复制）* | 32.2 MiB *（原始复制）* | 33 KiB *（热备损坏）* |
| 空白主机对 WAL 备份执行只读 `sqlite3` 查询 | **2.44 s / 344 KiB** | `disk I/O error` | — | 不安全 *（损坏或丢失 WAL）* |
| 10 万小文件全量备份 + 10 文件增量 *（峰值 RSS）* | 26.2 / **8.6 s**（**228 / 36 MiB**） | 卡死（30 s 仅 39/100K） | 卡死（30 s 仅 288/100K） | **21.2** / 11.8 s（358 / 140 MiB） |
| 60 轮高频增删（保留 7 份）+ GC 整理 *（40 MiB 存活）* | **42.5 s** / **40.1 MiB**（**2 packs**） | 无包整理（1,400 对象） | — | 49.9 s / **40.1 MiB**（4 packs） |

*测试说明：稀疏还原检测还原后的实际磁盘块分配（Hollow 为 `4.0 MiB`，JuiceFS / rclone / Restic 均为 `128.0 MiB` 稠密文件；JuiceFS 增量测试采用原地 FUSE 写入）。SQLite 一行采用 `--snapshot-only` 模式，默认备份模式约上传 370 KiB。热写 WAL SQLite 一致性在并发写入 + `wal_checkpoint(PASSIVE)` 条件下验证：Hollow 读取同一时刻的一致状态，通过 `PRAGMA integrity_check = ok` 并规范化 WAL 头部以支持 `/.backups/` 只读查询；Restic 原始拷贝出现 B-tree 损坏且 `?immutable=1` 丢失未 checkpoint 的 WAL 行；JuiceFS 依赖外部元数据服务且只读 WAL 查询报 `disk I/O error`；rclone 不支持快照与包整理。*

### 确定性高延迟云端基准测试

在 **Linux FUSE3** + 客户端 E2EE 环境下接入 `scripts/harshcloud`（**800 ms RTT、25 req/s 配额、100 Mbps 带宽**），数据集为不可压缩随机字节（2 个目录共 `200 × 64 KiB` + `2 × 64 MiB`）。可通过 `scripts/bench_harsh_cloud_linux.sh`（macOS FSKit 使用 `scripts/bench_harsh_cloud.sh`）完整复现。

| 负载项（冷缓存） | **Hollow** | **JuiceFS** | **rclone + crypt** | **Restic** |
|---|---:|---:|---:|---:|
| 上传 `200 × 64 KiB` | **5.61 s** | 10.56 s | 24.28 s | 12.02 s |
| 冷目录 `ls -la`（200 文件） | **0.01 s** | **0.01 s** | 2.50 s | 0.95 s |
| 冷串行读取（30 张缩略图） | **1.90 s** | 24.22 s | 24.21 s | 24.20 s |
| 冷 16 并发读取（100 张缩略图） | **1.10 s** | 5.68 s | 7.27 s | 16.10 s |
| 冷 4 KiB 随机读（32 次，16 并发） | **1.62 s** | 7.62 s | 12.42 s | 10.85 s |
| 随机读实际网络流量（`32 × 4 KiB`） | **1.9 MiB** | 84.0 MiB | 100.1 MiB | 53.3 MiB |
| 冷顺序读取（64 MiB） | 8.7 MB/s | **9.1 MB/s** | 7.5 MB/s | 1.7 MB/s |
| 热缓存复读（30 张缩略图） | **0.005 s** | 0.006 s | 0.042 s | 25.03 s |
| 前台 `rm -rf`（100 文件） | **0.02 s** | **0.02 s** | 80.54 s | — |

*Restic 挂载为只读模式（`rm -rf` 不适用）。JuiceFS 采用 SQLite 元数据 + S3 + RSA E2EE；rclone 采用 S3 + crypt 配合 `--vfs-cache-mode full --use-server-modtime`；Restic 采用 REST Server v2。*

### 缓存淘汰策略基准测试

在 12 种典型桌面与构建负载下评测五种淘汰策略（指标格式：`命中率 / SSD 写放大`，写放大 = `SSD 写入总量 / 缓存容量`，越低越优）：

| 负载场景（缓存上限） | Plain LRU | ZFS ARC | S3-FIFO | Pure GDSF | **Hollow S3-GDSF V3** |
|---|---:|---:|---:|---:|---:|
| 桌面日常 + 6 GB 视频 + grep（512 MiB） | 0.0% / 13.3 | 100.0% / 12.8 | 100.0% / 12.8 | 94.9% / 12.9 | **100.0% / 0.8** |
| 超容量循环扫描（256 MiB） | 0.0% / 7.8 | 0.0% / 7.8 | 53.7% / 4.7 | 19.5% / 6.5 | **59.8% / 4.5** |
| 5 万小文件 grep 风暴（256 MiB） | 0.0% / 3.8 | 100.0% / 3.4 | 100.0% / 3.4 | 0.0% / 3.8 | **100.0% / 3.4** |
| 工作集相变 16 KiB → 256 KiB（64 MiB） | 100.0% / 1.4 | 100.0% / 2.0 | 100.0% / 2.0 | 0.0% / 18.3 | **100.0% / 2.7** |
| 视频剪辑拖动预览 + 导出（32 MiB） | 19.3% / 90.6 | 98.6% / 82.4 | 99.3% / 82.2 | 99.0% / 81.7 | **100.0% / 6.4** |
| Cargo / Node 构建风暴（32 MiB） | 34.2% / 19.5 | 85.8% / 16.9 | 90.1% / 16.7 | 73.8% / 20.6 | **93.6% / 16.6** |
| **12 项负载平均命中率** | 44.5% | 81.5% | 86.1% | 53.0% | **86.9%** |
| **12 项负载累计 SSD 写放大** | 323.3 | 306.6 | 306.0 | 356.1 | **60.9** |

## 系统架构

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

## 平台挂载驱动

| 平台 | 驱动实现 | 前置依赖 | 卸载链接形式 |
|---|---|---|---|
| **Linux** | 纯 Go FUSE3（`hanwen/go-fuse/v2`） | `/dev/fuse`、`fuse3` 软件包 | 符号链接（Symlink） |
| **macOS（FUSE）** | `cgofuse` → macFUSE 5.5+（FSKit）/ FUSE-T | `brew install --cask macfuse` | 符号链接（Symlink） |
| **macOS（零依赖）** | 本地回环 NFSv3（`--mode nfs`） | 无 | 符号链接（Symlink） |
| **Windows** | 纯 Go `cgofuse` → WinFsp | `winget install WinFsp.WinFsp` | NTFS Junction（无需管理员权限） |

## 测试与许可协议

- [测试体系文档](docs/testing.md) — 三级测试门禁（`make test-fast`、`make test-gate`、`make test-coverage`，以及 FSKit、WinFsp 与 Google Drive 实机集成套件）。
- 本项目依据 [MIT + NO CLAUDE License (MITNC-1.0)](LICENSE)（`LicenseRef-MITNC-1.0`）发布。
