package vfs

import (
	"context"
	"errors"
	"fmt"
	"path"
	"sort"
	"strings"
	"time"

	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/store"
	hsync "github.com/wspl/hollow/internal/sync"
)

// ImportBackupOptions controls zero-reupload import of a cloud BackupSnapshot into a Cloud Drive's meta.db.
type ImportBackupOptions struct {
	SnapshotID string // explicit snapshot ID, or "" / "latest" for newest
	Prefix     string // optional remote prefix filter when SnapshotID is "" or "latest"
	DestPath   string // target directory inside Cloud Drive (default "/")
	Overwrite  bool   // update existing files/symlinks instead of failing on ErrExists
	OnProgress func(doneShards, totalShards, files int)
}

// ImportBackupResult summarizes a completed zero-reupload BackupSnapshot import.
type ImportBackupResult struct {
	SnapshotID   string `json:"snapshot_id"`
	RemotePrefix string `json:"remote_prefix"`
	DestPath     string `json:"dest_path"`
	Files        int    `json:"files"`
	Dirs         int    `json:"dirs"`
	Symlinks     int    `json:"symlinks"`
	Bytes        int64  `json:"bytes"`
	Packs        int    `json:"packs"`
	Blobs        int    `json:"blobs"`
	Shards       int    `json:"shards"`
	DurationMS   int64  `json:"duration_ms"`
}

// ImportBackupSnapshot streams a cloud BackupSnapshot (V1 inline or V2 Merkle-sharded) directly
// into metaStore as CLOUD_ONLY inodes/dents/packs/blobs/extents with 0 bytes re-uploaded and
// O(1-shard) RAM even on 1M+ file snapshots.
func ImportBackupSnapshot(
	ctx context.Context,
	masterKey [32]byte,
	backend store.Backend,
	metaStore *meta.Store,
	opts ImportBackupOptions,
) (*ImportBackupResult, error) {
	t0 := time.Now()
	objStore, err := hsync.NewBackendObjectStore(backend)
	if err != nil {
		return nil, fmt.Errorf("backup import requires SyncObjectStore backend: %w", err)
	}

	destPath := path.Clean("/" + strings.TrimSpace(opts.DestPath))
	if destPath == "/.snapshots" || strings.HasPrefix(destPath, "/.snapshots/") ||
		destPath == "/.backups" || strings.HasPrefix(destPath, "/.backups/") {
		return nil, fmt.Errorf("cannot import into reserved virtual namespace %q", destPath)
	}

	var destRoot *meta.Inode
	if destPath == "/" {
		destRoot, err = metaStore.GetInode(1)
	} else {
		destRoot, err = metaStore.MkdirAll(strings.TrimPrefix(destPath, "/"), 0o755)
	}
	if err != nil {
		return nil, fmt.Errorf("prepare dest %q: %w", destPath, err)
	}

	// Best-effort fetch of exact remote .hpk sizes so GC LiveRatio is exact immediately after import.
	knownPackSizes := make(map[string]int64)
	knownPackModNS := make(map[string]int64)
	if rpacks, lerr := backend.ListPacks(ctx); lerr == nil {
		for _, rp := range rpacks {
			pid := strings.TrimSuffix(path.Base(rp.Name), ".hpk")
			if pid != "" {
				if rp.Size > 0 {
					knownPackSizes[pid] = rp.Size
				}
				if !rp.ModTime.IsZero() {
					knownPackModNS[pid] = rp.ModTime.UnixNano()
				}
			}
		}
	}

	dirCache := map[string]int64{"": destRoot.Ino}
	dirExplicit := make(map[string]bool)
	seenPacks := make(map[string]bool)
	res := &ImportBackupResult{DestPath: destPath}

	ensureDir := func(relDir string) (int64, error) {
		relDir = strings.Trim(path.Clean("/"+relDir), "/")
		if relDir == "" || relDir == "." {
			return destRoot.Ino, nil
		}
		if ino, ok := dirCache[relDir]; ok {
			return ino, nil
		}
		parts := strings.Split(relDir, "/")
		curPath := ""
		curIno := destRoot.Ino
		for _, part := range parts {
			if part == "" || part == "." || part == ".." {
				return 0, fmt.Errorf("invalid directory segment %q in %q", part, relDir)
			}
			if curPath == "" {
				curPath = part
			} else {
				curPath = curPath + "/" + part
			}
			if cached, ok := dirCache[curPath]; ok {
				curIno = cached
				continue
			}
			n, lerr := metaStore.Lookup(curIno, part)
			if errors.Is(lerr, meta.ErrNotFound) {
				n, lerr = metaStore.Mkdir(curIno, part, 0o755)
				if errors.Is(lerr, meta.ErrExists) {
					n, lerr = metaStore.Lookup(curIno, part)
				}
			}
			if lerr != nil {
				return 0, lerr
			}
			if n.Kind != meta.KindDir {
				return 0, fmt.Errorf("destination component %q is not a directory", curPath)
			}
			dirCache[curPath] = n.Ino
			curIno = n.Ino
		}
		return curIno, nil
	}

	shardsDone := 0
	snap, err := hsync.StreamBackupSnapshot(ctx, objStore, masterKey, opts.SnapshotID, opts.Prefix, func(_ int, totalShards int, shard *hsync.BackupTreeShard) error {
		// 1. Separate directories (apply exact mode/mtime even if created earlier by a child in another shard)
		//    from files & symlinks.
		var dirs []hsync.BackupEntry
		var leaves []hsync.BackupEntry
		for _, ent := range shard.Entries {
			cleanRel := strings.Trim(path.Clean("/"+strings.ReplaceAll(ent.RelPath, "\\", "/")), "/")
			if cleanRel == "" || cleanRel == "." || strings.HasPrefix(cleanRel, "..") {
				continue
			}
			ent.RelPath = cleanRel
			if ent.Kind == meta.KindDir {
				dirs = append(dirs, ent)
			} else {
				leaves = append(leaves, ent)
			}
		}

		sort.Slice(dirs, func(i, j int) bool {
			di := strings.Count(dirs[i].RelPath, "/")
			dj := strings.Count(dirs[j].RelPath, "/")
			if di != dj {
				return di < dj
			}
			return dirs[i].RelPath < dirs[j].RelPath
		})
		for _, d := range dirs {
			ino, derr := ensureDir(d.RelPath)
			if derr != nil {
				return derr
			}
			mode := d.Mode & 0o7777
			if mode == 0 {
				mode = 0o755
			}
			var mtPtr *int64
			if d.MtimeNS > 0 {
				mt := d.MtimeNS
				mtPtr = &mt
			}
			if err := metaStore.SetAttr(ino, &mode, mtPtr); err != nil {
				return err
			}
			if !dirExplicit[d.RelPath] {
				dirExplicit[d.RelPath] = true
				res.Dirs++
			}
		}

		// 2. Collect unique packs & blobs introduced by this shard.
		var batchPacks []meta.Pack
		var batchBlobs []meta.Blob
		for h, br := range shard.Blobs {
			if br.PackID != "" && !seenPacks[br.PackID] {
				seenPacks[br.PackID] = true
				sz := knownPackSizes[br.PackID]
				if end := br.PackOffset + br.EncLen; end > sz {
					sz = end
				}
				batchPacks = append(batchPacks, meta.Pack{
					PackID:    br.PackID,
					RemoteID:  br.RemoteID,
					Size:      sz,
					BlobCount: 0,
					CreatedNS: knownPackModNS[br.PackID],
				})
				res.Packs++
			}
			batchBlobs = append(batchBlobs, meta.Blob{
				Hash:       h,
				PackID:     br.PackID,
				RemoteID:   br.RemoteID,
				PackOffset: br.PackOffset,
				EncLen:     br.EncLen,
				RawLen:     br.RawLen,
				Flags:      br.Flags,
			})
		}

		// 3. Build batch of file/symlink ImportedNodeSpecs and commit this shard in 1 SQLite tx.
		batchNodes := make([]meta.ImportedNodeSpec, 0, len(leaves))
		var shardBytes int64
		for _, ent := range leaves {
			dirRel := path.Dir(ent.RelPath)
			if dirRel == "." {
				dirRel = ""
			}
			baseName := path.Base(ent.RelPath)
			pIno, derr := ensureDir(dirRel)
			if derr != nil {
				return derr
			}
			var exts []meta.Extent
			if ent.Kind == meta.KindFile && len(ent.Extents) > 0 {
				exts = make([]meta.Extent, len(ent.Extents))
				for i, ex := range ent.Extents {
					exts[i] = meta.Extent{
						FileOffset: ex.FileOffset,
						Length:     ex.Length,
						BlobHash:   ex.BlobHash,
						BlobOffset: ex.BlobOffset,
					}
				}
				shardBytes += ent.Size
			}
			batchNodes = append(batchNodes, meta.ImportedNodeSpec{
				ParentIno: pIno,
				Name:      baseName,
				Kind:      ent.Kind,
				Mode:      ent.Mode,
				Size:      ent.Size,
				MtimeNS:   ent.MtimeNS,
				Target:    ent.Target,
				Extents:   exts,
			})
		}

		impF, impS, berr := metaStore.BatchImportCloudNodes(batchPacks, batchBlobs, batchNodes, opts.Overwrite)
		if berr != nil {
			return berr
		}
		res.Files += impF
		res.Symlinks += impS
		res.Bytes += shardBytes
		shardsDone++
		res.Shards = shardsDone
		if opts.OnProgress != nil {
			opts.OnProgress(shardsDone, totalShards, res.Files)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	if err := metaStore.FinalizeImportedPacks(knownPackSizes); err != nil {
		return nil, fmt.Errorf("finalize imported packs: %w", err)
	}
	if st, serr := metaStore.Stats(); serr == nil && st != nil {
		res.Blobs = int(st.BlobCount)
	}
	metaStore.CompactDB()
	// From now on the drive needs the packs, whatever happens to the backup.
	if err := storeDriveList(ctx, objStore, masterKey, metaStore, false); err != nil {
		return nil, err
	}

	res.SnapshotID = snap.ID
	res.RemotePrefix = snap.RemotePrefix
	res.DurationMS = time.Since(t0).Milliseconds()
	return res, nil
}
