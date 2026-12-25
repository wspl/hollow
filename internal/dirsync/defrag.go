package dirsync

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/store"
	hsync "github.com/wspl/hollow/internal/sync"
)

type defragPackInfo struct {
	packID    string
	remoteID  string
	size      int64
	createdNS int64
	isCRDT    bool
	liveBlobs []hsync.BlobRecord
	liveBytes int64
	liveRatio float64
}

// runGear2DefragLocked performs zero-decrypt ciphertext defragmentation for sparse (< MinLiveRatio)
// and tiny (< MinPackSize) packs across backup snapshots and CRDT sync folders:
//  1. Builds the live blob reference & (FolderID, RelPath, FileOffset) locality graph across ALL live
//     BackupSnapshots + CRDT LiveBlobs.
//  2. Extracts live ciphertexts (zero decryption/re-encryption) sorted by locality into fresh TargetPackSize
//     packs so scattered SQLite / sparse-image extents and directory small files pack contiguously again.
//  3. Commits new packs -> updates local SQLite catalog & publishes CRDT PackRecords -> atomically rewrites affected
//     V1/V2 BackupSnapshots (deduplicating shared rewritten V2 shards across snapshots!) -> removes old packs, or
//     leaves them to a later gc while other devices do not know yet that their blobs have moved.
func (m *Manager) runGear2DefragLocked(
	ctx context.Context,
	opt GCOptions,
	grace time.Duration,
	rep *GCReport,
	vault *hsync.VaultReader,
	listed []store.SnapshotInfo,
	fixed map[string]bool, // packs that must stay as they are
) (syncChanged bool, err error) {
	minLive := opt.MinLiveRatio
	if minLive <= 0 || minLive > 1.0 {
		minLive = 0.60
	}
	minPack := opt.MinPackSize
	if minPack < 0 {
		minPack = 0
	}
	targetPack := opt.TargetPackSize
	if targetPack <= 0 {
		targetPack = m.cfg.TargetPackSize
	}
	if targetPack <= 0 {
		targetPack = 16 << 20
	}

	// 1. Load all live backup snapshots & their deduplicated V2 shards.
	loadedSnaps, loadedShards, err := hsync.LoadAllBackupSnapshotsForDefrag(ctx, m.syncStore, m.cfg.MasterKey)
	if err != nil {
		return false, fmt.Errorf("defrag: load backup snapshots: %w", err)
	}

	crdtProj := m.eng.Project()
	crdtLive := crdtProj.LiveBlobs

	// Build:
	//  - blobLoc[hash]     -> "(FolderID, RelPath, FileOffset)" from newest snapshot (or CRDT path)
	//  - liveByPack[pid]   -> deduplicated live BlobRecords currently stored in pack pid
	blobLoc := make(map[string]string)
	liveByPack := make(map[string]map[string]hsync.BlobRecord)

	recordLive := func(br hsync.BlobRecord, loc string) {
		if br.Hash == "" || br.PackID == "" {
			return
		}
		if loc != "" {
			if _, exists := blobLoc[br.Hash]; !exists {
				blobLoc[br.Hash] = loc
			}
		}
		pm := liveByPack[br.PackID]
		if pm == nil {
			pm = make(map[string]hsync.BlobRecord)
			liveByPack[br.PackID] = pm
		}
		if _, exists := pm[br.Hash]; !exists {
			pm[br.Hash] = br
		}
	}

	// Walk snapshots newest-first so locality reflects the most recent file layout.
	for _, ls := range loadedSnaps {
		sn := ls.Snap
		if sn.Version == hsync.BackupSnapshotVersionMerkle {
			for _, shHash := range sn.TreeShards {
				sh := loadedShards[shHash]
				if sh == nil {
					continue
				}
				for _, ent := range sh.Entries {
					for _, ex := range ent.Extents {
						if ex.BlobHash == "" {
							continue
						}
						if br, ok := sh.Blobs[ex.BlobHash]; ok {
							loc := fmt.Sprintf("b\x00%s\x00%s\x00%016d", sn.FolderID, ent.RelPath, ex.FileOffset)
							recordLive(br, loc)
						}
					}
				}
			}
		} else {
			for _, ent := range sn.Entries {
				for _, ex := range ent.Extents {
					if ex.BlobHash == "" {
						continue
					}
					if br, ok := sn.Blobs[ex.BlobHash]; ok {
						loc := fmt.Sprintf("b\x00%s\x00%s\x00%016d", sn.FolderID, ent.RelPath, ex.FileOffset)
						recordLive(br, loc)
					}
				}
			}
		}
	}

	// Also include live CRDT blobs + their path locality.
	for relPath, pe := range crdtProj.ByPath {
		for _, ex := range pe.Extents {
			if ex.BlobHash == "" {
				continue
			}
			if br, ok := m.eng.LookupLiveBlob(ex.BlobHash); ok {
				loc := fmt.Sprintf("c\x00%s\x00%016d", relPath, ex.FileOffset)
				recordLive(br, loc)
			}
		}
	}

	// Build unified candidate pack inventory from snapshot_packs + CRDT KnownPacks.
	nowNS := m.cfg.NowFn().UnixNano()
	packMeta := make(map[string]*defragPackInfo)

	if snapPacks, serr := m.state.ListSnapshotPacks(); serr == nil {
		for _, sp := range snapPacks {
			packMeta[sp.PackID] = &defragPackInfo{
				packID:    sp.PackID,
				remoteID:  sp.RemoteID,
				size:      sp.Size,
				createdNS: sp.CreatedNS,
			}
		}
	}
	for _, pk := range m.eng.KnownPacks() {
		info, exists := packMeta[pk.PackID]
		if !exists {
			info = &defragPackInfo{
				packID:    pk.PackID,
				remoteID:  pk.RemoteID,
				size:      pk.Size,
				createdNS: pk.CreatedNS,
			}
			packMeta[pk.PackID] = info
		}
		info.isCRDT = true
		if info.remoteID == "" {
			info.remoteID = pk.RemoteID
		}
		if info.size == 0 {
			info.size = pk.Size
		}
		// The paths above may lack live blobs. One that is read from another pack is not live here:
		// after a repack, the old packs stay until all devices know the new ones.
		for _, br := range pk.Blobs {
			if at, ok := m.eng.LookupLiveBlob(br.Hash); crdtLive[br.Hash] && ok && at.PackID == pk.PackID {
				recordLive(br, "")
			}
		}
	}

	// Also discover any pack referenced by live BackupSnapshots that wasn't tracked locally
	// (e.g., backups uploaded from another server into the same vault!).
	present := make(map[string]bool, len(listed))
	for _, rp := range listed {
		pid := strings.TrimSuffix(rp.Name, ".hpk")
		present[pid] = true
		if _, ok := packMeta[pid]; !ok && len(liveByPack[pid]) > 0 {
			if opt.GracePeriod == nil && nowNS-rp.ModTime.UnixNano() < foreignGrace.Nanoseconds() {
				continue
			}
			packMeta[pid] = &defragPackInfo{
				packID:    pid,
				remoteID:  rp.RemoteID,
				size:      rp.Size,
				createdNS: rp.ModTime.UnixNano(),
			}
		}
	}

	var sparsePacks []*defragPackInfo
	var tinyCandidates []*defragPackInfo
	var tinyLiveBytes int64

	for pid, info := range packMeta {
		liveMap := liveByPack[pid]
		if len(liveMap) == 0 || info.size <= 0 || fixed[pid] {
			continue
		}
		if !present[pid] {
			continue // a snapshot lacks it, which its machine will notice
		}
		if grace > 0 && info.createdNS > 0 && nowNS-info.createdNS < grace.Nanoseconds() {
			continue
		}
		info.liveBlobs = make([]hsync.BlobRecord, 0, len(liveMap))
		var liveBytes int64
		for _, br := range liveMap {
			info.liveBlobs = append(info.liveBlobs, br)
			liveBytes += br.EncLen
		}
		sort.Slice(info.liveBlobs, func(i, j int) bool {
			return info.liveBlobs[i].PackOffset < info.liveBlobs[j].PackOffset
		})
		info.liveBytes = liveBytes
		info.liveRatio = float64(liveBytes) / float64(info.size)
		if info.liveRatio > 1.0 {
			info.liveRatio = 1.0
		}

		if info.liveRatio < minLive {
			sparsePacks = append(sparsePacks, info)
		} else if minPack > 0 && info.size < minPack {
			tinyCandidates = append(tinyCandidates, info)
			tinyLiveBytes += info.liveBytes
		}
	}

	rep.SparsePacks = len(sparsePacks)

	var tinyPacks []*defragPackInfo
	estMergedTiny := (tinyLiveBytes + targetPack - 1) / targetPack
	if (len(tinyCandidates) >= 2 && estMergedTiny < int64(len(tinyCandidates))) ||
		(len(tinyCandidates) >= 1 && len(sparsePacks) >= 1) {
		tinyPacks = tinyCandidates
		rep.TinyPacks = len(tinyPacks)
	}

	repackPacks := make([]*defragPackInfo, 0, len(sparsePacks)+len(tinyPacks))
	repackPacks = append(repackPacks, sparsePacks...)
	repackPacks = append(repackPacks, tinyPacks...)
	if len(repackPacks) == 0 {
		return false, nil
	}

	// Deterministic ordering + dry-run estimates.
	sort.Slice(repackPacks, func(i, j int) bool { return repackPacks[i].packID < repackPacks[j].packID })

	var estDown, estUp, estOldTotal int64
	uniqueMoveHashes := make(map[string]bool)
	for _, p := range repackPacks {
		estOldTotal += p.size
		if len(p.liveBlobs) >= 4 {
			estDown += p.size
		} else {
			estDown += p.liveBytes
		}
		for _, b := range p.liveBlobs {
			if !uniqueMoveHashes[b.Hash] {
				uniqueMoveHashes[b.Hash] = true
				estUp += b.EncLen
			}
		}
	}

	rep.RepackedPacks = len(repackPacks)
	rep.MovedBlobs = len(uniqueMoveHashes)
	if opt.DryRun {
		rep.DownloadBytes = estDown
		rep.UploadBytes = estUp
		if estOldTotal > estUp {
			rep.ReclaimedBytes += estOldTotal - estUp
		}
		return false, nil
	}

	// 2. Wave-streamed zero-decrypt ciphertext extraction & locality-sorted repacking!
	//    Pre-sort packs by primary blob locality so sibling extents of the same file land in the same wave.
	blobLocKey := func(b hsync.BlobRecord) string {
		if lk := blobLoc[b.Hash]; lk != "" {
			return lk
		}
		return fmt.Sprintf("z\x00%s\x00%016d", b.PackID, b.PackOffset)
	}
	packPrimaryLoc := make(map[string]string, len(repackPacks))
	for _, p := range repackPacks {
		best := ""
		for _, b := range p.liveBlobs {
			lk := blobLocKey(b)
			if best == "" || lk < best {
				best = lk
			}
		}
		packPrimaryLoc[p.packID] = best
	}
	sort.Slice(repackPacks, func(i, j int) bool {
		return packPrimaryLoc[repackPacks[i].packID] < packPrimaryLoc[repackPacks[j].packID]
	})

	waveBudget := max(4*targetPack, int64(16<<20))
	var waves [][]*defragPackInfo
	var curWave []*defragPackInfo
	var curWaveBytes int64
	for _, p := range repackPacks {
		if len(curWave) > 0 && curWaveBytes+p.liveBytes > waveBudget {
			waves = append(waves, curWave)
			curWave = nil
			curWaveBytes = 0
		}
		curWave = append(curWave, p)
		curWaveBytes += p.liveBytes
	}
	if len(curWave) > 0 {
		waves = append(waves, curWave)
	}

	type fetchedCipher struct {
		blob   hsync.BlobRecord
		cipher []byte
		locKey string
	}

	var (
		actualDown atomic.Int64
		actualUp   atomic.Int64
		newPacks   []hsync.PackRecord
		movedBlobs = make(map[string]hsync.BlobRecord, len(uniqueMoveHashes))
		seenPacked = make(map[string]bool, len(uniqueMoveHashes))
	)

	var (
		curBuf   bytes.Buffer
		curBlobs []hsync.BlobRecord
		curID    = newPackID()
	)

	flushNewPack := func() error {
		if len(curBlobs) == 0 {
			return nil
		}
		payload := make([]byte, curBuf.Len())
		copy(payload, curBuf.Bytes())
		pid := curID
		rid, perr := m.backend.PutPack(ctx, pid, payload)
		if perr != nil {
			return fmt.Errorf("defrag: upload repacked pack %s: %w", pid, perr)
		}
		actualUp.Add(int64(len(payload)))
		blobsCopy := make([]hsync.BlobRecord, len(curBlobs))
		for i, br := range curBlobs {
			br.PackID = pid
			br.RemoteID = rid
			blobsCopy[i] = br
			movedBlobs[br.Hash] = br
		}
		newPacks = append(newPacks, hsync.PackRecord{
			PackID:       pid,
			RemoteID:     rid,
			Size:         int64(len(payload)),
			BlobCount:    len(blobsCopy),
			CreatedNS:    m.cfg.NowFn().UnixNano(),
			OriginDevice: m.eng.DeviceID(),
			Blobs:        blobsCopy,
		})
		curBuf.Reset()
		curBlobs = nil
		curID = newPackID()
		return nil
	}

	const fetchConcurrency = 16
	for _, wave := range waves {
		var (
			fetchMu   sync.Mutex
			fetchWG   sync.WaitGroup
			fetchErr  error
			waveItems []fetchedCipher
		)
		sem := make(chan struct{}, fetchConcurrency)
		for _, p := range wave {
			p := p
			sem <- struct{}{}
			fetchWG.Add(1)
			go func() {
				defer fetchWG.Done()
				defer func() { <-sem }()
				fetchMu.Lock()
				if fetchErr != nil {
					fetchMu.Unlock()
					return
				}
				fetchMu.Unlock()

				local := make([]fetchedCipher, 0, len(p.liveBlobs))
				if len(p.liveBlobs) >= 4 {
					rawPack, gerr := m.backend.GetRange(ctx, p.remoteID, 0, -1)
					if gerr != nil {
						fetchMu.Lock()
						if fetchErr == nil {
							fetchErr = fmt.Errorf("defrag: fetch pack %s: %w", p.packID, gerr)
						}
						fetchMu.Unlock()
						return
					}
					actualDown.Add(int64(len(rawPack)))
					for _, b := range p.liveBlobs {
						end := b.PackOffset + b.EncLen
						if b.PackOffset < 0 || end > int64(len(rawPack)) {
							fetchMu.Lock()
							if fetchErr == nil {
								fetchErr = fmt.Errorf("defrag: blob %s out of range in pack %s", b.Hash, p.packID)
							}
							fetchMu.Unlock()
							return
						}
						c := make([]byte, b.EncLen)
						copy(c, rawPack[b.PackOffset:end])
						local = append(local, fetchedCipher{blob: b, cipher: c, locKey: blobLocKey(b)})
					}
				} else {
					for _, b := range p.liveBlobs {
						c, gerr := m.backend.GetRange(ctx, p.remoteID, b.PackOffset, b.EncLen)
						if gerr != nil {
							fetchMu.Lock()
							if fetchErr == nil {
								fetchErr = fmt.Errorf("defrag: fetch range %s in %s: %w", b.Hash, p.packID, gerr)
							}
							fetchMu.Unlock()
							return
						}
						actualDown.Add(int64(len(c)))
						local = append(local, fetchedCipher{blob: b, cipher: c, locKey: blobLocKey(b)})
					}
				}
				fetchMu.Lock()
				waveItems = append(waveItems, local...)
				fetchMu.Unlock()
			}()
		}
		fetchWG.Wait()
		if fetchErr != nil {
			return false, fetchErr
		}

		// Sort live ciphertext strictly by (FolderID, RelPath, FileOffset) so every fragmented file
		// (like app.sqlite or sparse disk images) becomes contiguous in a single pack!
		sort.Slice(waveItems, func(i, j int) bool {
			if waveItems[i].locKey != waveItems[j].locKey {
				return waveItems[i].locKey < waveItems[j].locKey
			}
			return waveItems[i].blob.Hash < waveItems[j].blob.Hash
		})

		const maxBlobsPerRepack = 16384
		for _, it := range waveItems {
			if seenPacked[it.blob.Hash] {
				continue
			}
			seenPacked[it.blob.Hash] = true
			if curBuf.Len() > 0 && (int64(curBuf.Len()+len(it.cipher)) > targetPack+64*1024 || len(curBlobs) >= maxBlobsPerRepack) {
				if err := flushNewPack(); err != nil {
					return false, err
				}
			}
			off := int64(curBuf.Len())
			curBuf.Write(it.cipher)
			br := it.blob
			br.PackID = curID
			br.PackOffset = off
			br.EncLen = int64(len(it.cipher))
			curBlobs = append(curBlobs, br)
		}
		waveItems = nil
	}
	if err := flushNewPack(); err != nil {
		return false, err
	}

	// 3. Commit new packs & updated blob pointers into SQLite snapshot_packs + snapshot_blobs FIRST.
	if err := m.state.CommitDefragNewPacks(newPacks); err != nil {
		return false, fmt.Errorf("defrag: commit new packs to sqlite: %w", err)
	}

	// Register any new pack containing CRDT-referenced blobs into hsync.Engine BEFORE tombstoning old packs!
	for _, np := range newPacks {
		hasCRDT := false
		for _, br := range np.Blobs {
			if crdtLive[br.Hash] {
				hasCRDT = true
				break
			}
		}
		if hasCRDT {
			m.eng.RegisterLocalPack(np)
			syncChanged = true
		}
	}
	for _, p := range repackPacks {
		if p.isCRDT {
			m.eng.TombstonePack(p.packID)
			syncChanged = true
		}
	}
	// Before any old pack goes away, the vault has to know where its blobs are now.
	if syncChanged {
		if err := m.publishGC(ctx); err != nil {
			return true, fmt.Errorf("defrag: %w", err)
		}
	}

	// 4. Atomically rewrite every live BackupSnapshot referencing any moved blob.
	//    Phase 4a: Encode all unique dirty V2 shards and upload them concurrently (bounded workers).
	//    Phase 4b: Replace all affected V1/V2 snapshot manifests concurrently ONLY AFTER every shard is durable.
	rewrittenShardMap := make(map[string]string)
	rewrittenFolders := make(map[string]bool)

	type shardUpload struct {
		newHash string
		enc     []byte
	}
	var shardUploads []shardUpload
	uploadedNewHash := make(map[string]bool)

	type snapReplaceTask struct {
		remoteID string
		snap     hsync.BackupSnapshot
		folderID string
	}
	var snapReplaces []snapReplaceTask

	for _, ls := range loadedSnaps {
		sn := ls.Snap
		if sn.Version == hsync.BackupSnapshotVersionMerkle {
			snapChanged := false
			newShardList := make([]string, len(sn.TreeShards))
			for i, oldHash := range sn.TreeShards {
				if mapped, ok := rewrittenShardMap[oldHash]; ok {
					newShardList[i] = mapped
					if mapped != oldHash {
						snapChanged = true
					}
					continue
				}
				sh := loadedShards[oldHash]
				if sh == nil {
					newShardList[i] = oldHash
					rewrittenShardMap[oldHash] = oldHash
					continue
				}
				shardDirty := false
				for h := range sh.Blobs {
					if _, moved := movedBlobs[h]; moved {
						shardDirty = true
						break
					}
				}
				if !shardDirty {
					newShardList[i] = oldHash
					rewrittenShardMap[oldHash] = oldHash
					continue
				}
				newBlobs := make(map[string]hsync.BlobRecord, len(sh.Blobs))
				for h, br := range sh.Blobs {
					if nb, moved := movedBlobs[h]; moved {
						newBlobs[h] = nb
					} else {
						newBlobs[h] = br
					}
				}
				newHash, enc, eerr := hsync.EncodeBackupTreeShard(m.cfg.MasterKey, &hsync.BackupTreeShard{
					Version: hsync.BackupSnapshotVersionMerkle,
					Entries: sh.Entries,
					Blobs:   newBlobs,
				})
				if eerr != nil {
					return syncChanged, fmt.Errorf("defrag: encode rewritten shard %s: %w", oldHash, eerr)
				}
				if newHash != oldHash {
					if !uploadedNewHash[newHash] {
						uploadedNewHash[newHash] = true
						shardUploads = append(shardUploads, shardUpload{newHash: newHash, enc: enc})
					}
					snapChanged = true
				}
				rewrittenShardMap[oldHash] = newHash
				newShardList[i] = newHash
			}
			if snapChanged {
				cpSnap := *sn
				cpSnap.TreeShards = newShardList
				snapReplaces = append(snapReplaces, snapReplaceTask{
					remoteID: ls.RemoteID,
					snap:     cpSnap,
					folderID: sn.FolderID,
				})
			}
		} else {
			snapChanged := false
			for h := range sn.Blobs {
				if _, moved := movedBlobs[h]; moved {
					snapChanged = true
					break
				}
			}
			if snapChanged {
				cpSnap := *sn
				newBlobs := make(map[string]hsync.BlobRecord, len(sn.Blobs))
				for h, br := range sn.Blobs {
					if nb, moved := movedBlobs[h]; moved {
						newBlobs[h] = nb
					} else {
						newBlobs[h] = br
					}
				}
				cpSnap.Blobs = newBlobs
				snapReplaces = append(snapReplaces, snapReplaceTask{
					remoteID: ls.RemoteID,
					snap:     cpSnap,
				})
			}
		}
	}

	// Phase 4a: Upload all rewritten V2 tree shards in parallel.
	if len(shardUploads) > 0 {
		uctx, ucancel := context.WithCancel(ctx)
		defer ucancel()
		ch := make(chan shardUpload, len(shardUploads))
		for _, su := range shardUploads {
			ch <- su
		}
		close(ch)
		var upMu sync.Mutex
		var upErr error
		workers := min(16, len(shardUploads))
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for su := range ch {
					if uctx.Err() != nil {
						return
					}
					if _, perr := m.syncStore.PutObject(uctx, hsync.BackupTreeShardObjectPath(su.newHash), su.enc); perr != nil {
						upMu.Lock()
						if upErr == nil {
							upErr = fmt.Errorf("defrag: upload rewritten shard %s: %w", su.newHash, perr)
							ucancel()
						}
						upMu.Unlock()
						return
					}
				}
			}()
		}
		wg.Wait()
		if upErr != nil {
			return syncChanged, upErr
		}
	}

	// Phase 4b: Replace all affected snapshot manifests in parallel.
	if len(snapReplaces) > 0 {
		rctx, rcancel := context.WithCancel(ctx)
		defer rcancel()
		ch := make(chan snapReplaceTask, len(snapReplaces))
		for _, sr := range snapReplaces {
			ch <- sr
		}
		close(ch)
		var rMu sync.Mutex
		var rErr error
		workers := min(8, len(snapReplaces))
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for sr := range ch {
					if rctx.Err() != nil {
						return
					}
					sCopy := sr.snap
					if _, rerr := hsync.ReplaceBackupSnapshot(rctx, m.syncStore, m.cfg.MasterKey, sr.remoteID, &sCopy); rerr != nil {
						rMu.Lock()
						if rErr == nil {
							rErr = fmt.Errorf("defrag: replace snapshot %s: %w", sr.snap.ID, rerr)
							rcancel()
						}
						rMu.Unlock()
						return
					}
					rMu.Lock()
					rep.RewrittenSnapshots++
					if sr.folderID != "" {
						rewrittenFolders[sr.folderID] = true
					}
					rMu.Unlock()
				}
			}()
		}
		wg.Wait()
		// Some may have been deleted since they were read, and are back now.
		if err := hsync.FinishSnapshotDeletions(ctx, m.syncStore); err != nil {
			rErr = errors.Join(rErr, fmt.Errorf("defrag: %w", err))
		}
		if rErr != nil {
			return syncChanged, rErr
		}
	}

	// Keep local snapshot_shards cache synced with rewritten V2 shard hashes so the next incremental
	// --snapshot-only backup does not need to rebuild untouched shards!
	for fid := range rewrittenFolders {
		_ = m.state.UpdateSnapshotShardsAfterDefrag(fid, rewrittenShardMap)
		// Recompute & persist kvLastTreePfx so an idle run doesn't emit a redundant snapshot.
		if err := m.refreshSnapshotOnlyTreeHashLocked(fid); err != nil {
			// Non-fatal: worst case next run updates kvLastTreePfx.
			_ = err
		}
	}

	// 5. Remove superseded old packs in parallel (ONLY AFTER all new packs & snapshots are durably committed!).
	var deletedOldBytes int64
	if len(repackPacks) > 0 {
		var old []hsync.PackRef
		byID := make(map[string]*defragPackInfo, len(repackPacks))
		for _, oldP := range repackPacks {
			if oldP.isCRDT {
				if _, canHard, _ := m.eng.GCPackSafety(oldP.packID, nil); !canHard {
					rep.TombstonedPacks++ // a later gc removes it
					continue
				}
			}
			byID[oldP.packID] = oldP
			old = append(old, hsync.PackRef{PackID: oldP.packID, RemoteID: oldP.remoteID, Size: oldP.size})
		}
		// Another machine may have started to use one of them after the vault was read.
		inUse := m.orSynced(vault.Reading(hsync.ReadScope{}, (*hsync.PackUse).Outside), func(id string) bool {
			return byID[id] != nil && byID[id].isCRDT
		})
		removed, err := vault.Remove(ctx, old, opt.Permanent, inUse)
		gone := make(map[string]bool, len(removed))
		for _, p := range removed {
			gone[p.PackID] = true
			rep.HardDeleted++
			deletedOldBytes += p.Size
			if byID[p.PackID].isCRDT {
				m.eng.MarkPackHardDeleted(p.PackID)
			}
		}
		if _, ferr := m.forgetPacks(gone); ferr != nil {
			err = errors.Join(err, ferr)
		}
		if err != nil {
			return syncChanged, fmt.Errorf("defrag: remove old packs: %w", err)
		}
	}

	rep.NewPacks = len(newPacks)
	rep.DownloadBytes = actualDown.Load()
	rep.UploadBytes = actualUp.Load()
	if netReclaimed := deletedOldBytes - rep.UploadBytes; netReclaimed > 0 {
		rep.ReclaimedBytes += netReclaimed
	}
	return syncChanged, nil
}

func (m *Manager) refreshSnapshotOnlyTreeHashLocked(folderID string) error {
	rawF, _ := m.state.LoadKV(kvSnapFanoutPfx + folderID)
	if len(rawF) == 0 {
		return nil
	}
	rows, err := m.state.db.Query(
		`SELECT shard_idx, shard_hash FROM snapshot_shards WHERE folder_id = ? ORDER BY shard_idx`,
		folderID,
	)
	if err != nil {
		return err
	}
	var b bytes.Buffer
	for rows.Next() {
		var idx int
		var sh string
		if err := rows.Scan(&idx, &sh); err == nil && sh != "" {
			fmt.Fprintf(&b, "%d:%s\n", idx, sh)
		}
	}
	_ = rows.Close()
	if b.Len() == 0 {
		return nil
	}
	treeHash := crypto.HashHex(crypto.HashBytes(b.Bytes()))
	return m.state.SaveKV(kvLastTreePfx+folderID, []byte(treeHash))
}
