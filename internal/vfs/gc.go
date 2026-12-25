package vfs

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wspl/hollow/internal/durable"
	"github.com/wspl/hollow/internal/meta"
	hsync "github.com/wspl/hollow/internal/sync"
)

const (
	// Virtual inode encoding for read-only /.snapshots/<name>/... browsing.
	snapRootIno int64 = 1 << 57
	snapBit     int64 = 1 << 56
	snapInoMask int64 = (1 << 36) - 1
)

func isSnapIno(ino int64) bool {
	return ino == snapRootIno || (ino&snapBit) != 0
}

func encodeSnapIno(snapID, origIno int64) int64 {
	return snapBit | (snapID << 36) | (origIno & snapInoMask)
}

func decodeSnapIno(ino int64) (snapID, origIno int64) {
	return (ino &^ snapBit) >> 36, ino & snapInoMask
}

// GCOptions controls hollow gc behavior.
type GCOptions struct {
	DryRun           bool            // compute plan without modifying DB or cloud
	MinLiveRatio     float64         // sparse packs with 0 < liveRatio < MinLiveRatio get repacked (default 0.60)
	MinPackSize      int64           // compact healthy tiny packs smaller than this threshold when >= MinTinyPacks exist (0 = disabled; CLI defaults 4 MiB)
	MinTinyPacks     int             // minimum tiny packs required to trigger standalone tiny-pack compaction (default 2)
	TinyOnlyRepack   bool            // when AllowRepack is true, repack only tiny packs (leave large sparse packs untouched)
	TargetPackSize   int64           // target repacked .hpk size (default 32 MiB)
	Permanent        bool            // false = move old packs to Drive Trash (30-day undo); true = permanent DELETE
	AllowRepack      bool            // false = Gear-1 dead-pack-only (0 bandwidth); true = dead + sparse + tiny repack
	GracePeriod      time.Duration   // skip packs newer than GracePeriod (e.g. 24h for Auto-GC, 0 for manual)
	FilterPackIDs    map[string]bool // if non-nil, only consider packs in this set (used by Purge)
	ScanCloudOrphans bool            // also remove packs that nothing in the vault uses, whoever uploaded them
	OrphanMinAge     *time.Duration  // how old such packs must be (default hsync.OrphanMinAge)
	SkipSnapshot     bool            // only for internal unit tests; production ALWAYS uploads cloud snapshot first!
	SkipBackupScan   bool            // only honored when DryRun is true (used by hollow status for fast 0-network local summary)
	MaxMemoryBytes   int64           // optional ciphertext RAM budget per repack wave (default max(4*TargetPackSize, 4 MiB))
}

type GCReport struct {
	DryRun           bool  `json:"dry_run"`
	DeadPacks        int   `json:"dead_packs"`
	SparsePacks      int   `json:"sparse_packs"`
	TinyPacks        int   `json:"tiny_packs"`
	HealthyPacks     int   `json:"healthy_packs"`
	SkippedGrace     int   `json:"skipped_grace"`
	NewPacks         int   `json:"new_packs"`
	MovedBlobs       int   `json:"moved_blobs"`
	DeletedBlobs     int   `json:"deleted_blobs"`
	CloudOrphans     int   `json:"cloud_orphans"`
	OrphansRecent    int   `json:"orphans_recent,omitempty"`  // too new to be removed
	OrphansUnclear   int   `json:"orphans_unclear,omitempty"` // another drive may use them
	ReclaimableBytes int64 `json:"reclaimable_bytes"`
	ReclaimedBytes   int64 `json:"reclaimed_bytes"`
	DownloadBytes    int64 `json:"download_bytes"`
	UploadBytes      int64 `json:"upload_bytes"`
	SnapshotUploaded bool  `json:"snapshot_uploaded"`
}

// orphanScope is everything that can use a pack.
var orphanScope = hsync.ReadScope{OldDrives: true, Devices: true}

func newGCPackID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return "p_" + hex.EncodeToString(b[:])
}

// RunGC performs 3-stage garbage collection and zero-decrypt ciphertext defragmentation:
//  1. Mark purely in local SQLite (0 network requests): Dead (0% live), Sparse (< MinLiveRatio), Healthy.
//  2. Zero-decrypt repack of Sparse packs' live blobs (sorted by directory locality; AEAD does not bind pack_id/offset).
//  3. Two-phase atomic commit: CommitGC -> MANDATORY cloud metadata snapshot -> Trash/Delete old packs!
func (f *FS) RunGC(ctx context.Context, opt GCOptions) (*GCReport, error) {
	f.gcMu.Lock()
	defer f.gcMu.Unlock()

	if opt.MinLiveRatio <= 0 || opt.MinLiveRatio > 1.0 {
		opt.MinLiveRatio = 0.60
	}
	if opt.TargetPackSize <= 0 {
		opt.TargetPackSize = 32 * 1024 * 1024
	}

	summaries, err := f.meta.AnalyzeGCSummary()
	if err != nil {
		return nil, fmt.Errorf("analyze gc: %w", err)
	}

	nowNS := time.Now().UnixNano()
	graceCutoff := nowNS - opt.GracePeriod.Nanoseconds()

	if f.syncEng != nil && !opt.DryRun {
		_, _ = f.SyncPull(ctx)
	}

	// What else uses a pack is looked up only once there is one to remove or repack: a healthy vault
	// and a dry run for the status cost no request.
	vault, err := f.vaultReader()
	if err != nil {
		return nil, fmt.Errorf("gc: %w", err)
	}
	var usedOutside map[string]bool
	packUsedOutside := func(packID string) (bool, error) {
		if usedOutside == nil {
			if opt.DryRun && opt.SkipBackupScan {
				return false, nil
			}
			use, err := vault.Read(ctx, hsync.ReadScope{})
			if err != nil {
				return false, fmt.Errorf("gc: find out what the vault uses: %w", err)
			}
			usedOutside = use.Outside()
		}
		return usedOutside[packID], nil
	}

	// Lazily load per-pack blob lists ONLY for packs needing backup-pin checks or actual GC work
	// so healthy vaults with 1M+ blobs use O(packs) RAM (~250 KiB) instead of loading all blobs.
	loadedInfo := make(map[string]meta.PackGCInfo)
	loadPackInfo := func(packID string) (meta.PackGCInfo, error) {
		if info, ok := loadedInfo[packID]; ok {
			return info, nil
		}
		info, gerr := f.meta.GetPackGCInfo(packID)
		if gerr != nil {
			return info, gerr
		}
		loadedInfo[packID] = info
		return info, nil
	}
	packHardAllowed := make(map[string]bool)

	rep := &GCReport{DryRun: opt.DryRun}
	var deadSums []meta.PackGCSummary
	var sparseSums []meta.PackGCSummary
	var tinyCandidates []meta.PackGCSummary
	var tinyLiveBytes int64

	tinyCutoff := opt.MinPackSize
	if tinyCutoff > opt.TargetPackSize/2 {
		tinyCutoff = opt.TargetPackSize / 2
	}

	for _, sum := range summaries {
		if opt.FilterPackIDs != nil && !opt.FilterPackIDs[sum.Pack.PackID] {
			continue
		}
		if opt.GracePeriod > 0 && sum.Pack.CreatedNS > graceCutoff {
			rep.SkippedGrace++
			continue
		}
		if sum.LiveBlobCount == 0 {
			pinned, perr := packUsedOutside(sum.Pack.PackID)
			if perr != nil {
				return nil, perr
			}
			if pinned {
				rep.SkippedGrace++
				continue
			}
			if f.syncEng != nil {
				canTomb, canHard, _ := f.syncEng.GCPackSafety(sum.Pack.PackID, usedOutside)
				if !canTomb && !canHard {
					rep.SkippedGrace++
					continue
				}
				packHardAllowed[sum.Pack.PackID] = canHard
			}
			deadSums = append(deadSums, sum)
			rep.DeadPacks++
			rep.ReclaimableBytes += sum.Pack.Size
			rep.DeletedBlobs += sum.DeadBlobCount
		} else if sum.LiveRatio < opt.MinLiveRatio {
			// Skip cloud backup-pin scan for sparse packs when Gear-1 dead-only GC will not touch them.
			if (opt.AllowRepack && !opt.TinyOnlyRepack) || (opt.DryRun && !opt.SkipBackupScan) {
				pinned, perr := packUsedOutside(sum.Pack.PackID)
				if perr != nil {
					return nil, perr
				}
				if pinned {
					// BackupSnapshot manifests embed immutable (RemoteID, PackOffset) pointers;
					// VFS Gear-2 must not relocate/delete packs pinned by backup snapshots.
					rep.SkippedGrace++
					continue
				}
			}
			sparseSums = append(sparseSums, sum)
			rep.SparsePacks++
			if opt.AllowRepack && !opt.TinyOnlyRepack {
				rep.ReclaimableBytes += sum.DeadBytes
				if sum.LiveBlobCount >= 4 {
					rep.DownloadBytes += sum.Pack.Size
				} else {
					rep.DownloadBytes += sum.LiveBytes
				}
				rep.UploadBytes += sum.LiveBytes
				rep.MovedBlobs += sum.LiveBlobCount
				rep.DeletedBlobs += sum.DeadBlobCount
			}
		} else if opt.FilterPackIDs == nil && tinyCutoff > 0 && sum.Pack.Size < tinyCutoff {
			if opt.AllowRepack || (opt.DryRun && !opt.SkipBackupScan) {
				pinned, perr := packUsedOutside(sum.Pack.PackID)
				if perr != nil {
					return nil, perr
				}
				if pinned {
					rep.SkippedGrace++
					continue
				}
			}
			tinyCandidates = append(tinyCandidates, sum)
			tinyLiveBytes += sum.LiveBytes
		} else {
			rep.HealthyPacks++
		}
	}

	// Only compact tiny packs when doing so strictly reduces cloud pack count
	// (>= MinTinyPacks that merge into fewer packs, or piggybacking on sparse repack).
	minTiny := opt.MinTinyPacks
	if minTiny < 2 {
		minTiny = 2
	}
	var tinySums []meta.PackGCSummary
	estMergedTiny := (tinyLiveBytes + opt.TargetPackSize - 1) / opt.TargetPackSize
	if (len(tinyCandidates) >= minTiny && estMergedTiny < int64(len(tinyCandidates))) ||
		(!opt.TinyOnlyRepack && len(tinyCandidates) >= 1 && len(sparseSums) >= 1) {
		tinySums = tinyCandidates
		rep.TinyPacks = len(tinySums)
		if opt.AllowRepack {
			for _, tp := range tinySums {
				rep.ReclaimableBytes += tp.DeadBytes
				if tp.LiveBlobCount >= 4 {
					rep.DownloadBytes += tp.Pack.Size
				} else {
					rep.DownloadBytes += tp.LiveBytes
				}
				rep.UploadBytes += tp.LiveBytes
				rep.MovedBlobs += tp.LiveBlobCount
				rep.DeletedBlobs += tp.DeadBlobCount
			}
		}
	} else {
		rep.HealthyPacks += len(tinyCandidates)
	}

	var cloudOrphans []hsync.PackRef
	if opt.ScanCloudOrphans {
		if st := f.backupSyncStore(); st != nil && !opt.DryRun {
			host, _ := os.Hostname()
			locked, unlock, err := hsync.LockGC(ctx, st, f.masterKey, host)
			if err != nil {
				return nil, fmt.Errorf("gc: %w", err)
			}
			defer unlock()
			ctx = locked
		}
		// In this order: what is uploaded from here on is not in the list.
		listed, err := f.backend.ListPacks(ctx)
		if err != nil {
			return nil, fmt.Errorf("gc: list packs: %w", err)
		}
		use, err := vault.Read(ctx, orphanScope)
		if err != nil {
			return nil, fmt.Errorf("gc: find out what the vault uses: %w", err)
		}
		own, err := f.meta.PackIDs()
		if err != nil {
			return nil, err
		}
		minAge := hsync.OrphanMinAge
		if opt.OrphanMinAge != nil {
			minAge = *opt.OrphanMinAge
		}
		found := use.Orphans(listed, func(id string) bool {
			_, ok := slices.BinarySearch(own, id)
			return ok
		}, minAge, time.Now())
		cloudOrphans = found.Packs
		rep.CloudOrphans, rep.OrphansRecent, rep.OrphansUnclear = len(found.Packs), found.Recent, found.Unclear
		rep.ReclaimableBytes += found.Size
	}

	if opt.DryRun {
		return rep, nil
	}
	if !opt.AllowRepack {
		sparseSums = nil
		tinySums = nil
	} else if opt.TinyOnlyRepack {
		sparseSums = nil
	}
	repackSums := make([]meta.PackGCSummary, 0, len(sparseSums)+len(tinySums))
	repackSums = append(repackSums, sparseSums...)
	repackSums = append(repackSums, tinySums...)
	if len(deadSums) == 0 && len(repackSums) == 0 && len(cloudOrphans) == 0 {
		return rep, nil
	}

	deadPacks := make([]meta.PackGCInfo, 0, len(deadSums))
	for _, ds := range deadSums {
		info, gerr := loadPackInfo(ds.Pack.PackID)
		if gerr != nil {
			if errors.Is(gerr, meta.ErrNotFound) {
				continue
			}
			return nil, fmt.Errorf("gc load dead pack %s: %w", ds.Pack.PackID, gerr)
		}
		if len(info.LiveBlobs) > 0 {
			// A concurrent dedup revived a blob in this pack; skip deleting it.
			continue
		}
		deadPacks = append(deadPacks, info)
	}
	repackPacks := make([]meta.PackGCInfo, 0, len(repackSums))
	for _, rs := range repackSums {
		info, gerr := loadPackInfo(rs.Pack.PackID)
		if gerr != nil {
			if errors.Is(gerr, meta.ErrNotFound) {
				continue
			}
			return nil, fmt.Errorf("gc load repack pack %s: %w", rs.Pack.PackID, gerr)
		}
		repackPacks = append(repackPacks, info)
	}
	if len(deadPacks) == 0 && len(repackPacks) == 0 && len(cloudOrphans) == 0 {
		return rep, nil
	}

	// Stage 2: Wave-streamed zero-decrypt ciphertext repack with bounded RAM & concurrent uploads!
	// Packs are pre-sorted by primary directory locality and processed in memory-bounded waves
	// (<= waveBudget live ciphertext bytes per wave), carrying only a single partial tail buffer
	// across wave boundaries so RAM stays O(waveBudget) even on 100+ GB vaults with zero fragmentation.
	type fetchedCipher struct {
		blob   meta.Blob
		cipher []byte
		locKey string
	}
	var newPacks []meta.Pack
	var moves []meta.BlobMove
	var actualDownload atomic.Int64
	var actualUpload atomic.Int64

	if len(repackPacks) > 0 {
		var liveHashes []string
		for _, sp := range repackPacks {
			for _, b := range sp.LiveBlobs {
				liveHashes = append(liveHashes, b.Hash)
			}
		}
		locKeys, _ := f.meta.BlobLocalityKeys(liveHashes)

		blobLocKey := func(b meta.Blob) string {
			if lk := locKeys[b.Hash]; lk != "" {
				return lk
			}
			return fmt.Sprintf("z_%s_%016d", b.PackID, b.PackOffset)
		}
		// Pre-sort repackPacks by their primary directory locality so sibling-directory blobs land in the same wave.
		packLoc := make(map[string]string, len(repackPacks))
		for _, sp := range repackPacks {
			best := ""
			for _, b := range sp.LiveBlobs {
				lk := blobLocKey(b)
				if best == "" || lk < best {
					best = lk
				}
			}
			if best == "" {
				best = "z_" + sp.Pack.PackID
			}
			packLoc[sp.Pack.PackID] = best
		}
		sort.Slice(repackPacks, func(i, j int) bool {
			return packLoc[repackPacks[i].Pack.PackID] < packLoc[repackPacks[j].Pack.PackID]
		})

		waveBudget := opt.MaxMemoryBytes
		if waveBudget <= 0 {
			waveBudget = max(4*opt.TargetPackSize, int64(4<<20))
		}
		var waves [][]meta.PackGCInfo
		var curWave []meta.PackGCInfo
		var curWaveBytes int64
		for _, sp := range repackPacks {
			if len(curWave) > 0 && curWaveBytes+sp.LiveBytes > waveBudget {
				waves = append(waves, curWave)
				curWave = nil
				curWaveBytes = 0
			}
			curWave = append(curWave, sp)
			curWaveBytes += sp.LiveBytes
		}
		if len(curWave) > 0 {
			waves = append(waves, curWave)
		}

		// Concurrent compacted-pack upload pool (4 parallel PutPacks, zero decryption/re-encryption).
		const gcUploadConcurrency = 4
		const gcFetchConcurrency = 8
		uploadSem := make(chan struct{}, gcUploadConcurrency)
		var uploadMu sync.Mutex
		var uploadWG sync.WaitGroup
		var uploadErr error

		var curBuf bytes.Buffer
		var curMoves []meta.BlobMove
		curID := newGCPackID()

		hasUploadErr := func() error {
			uploadMu.Lock()
			e := uploadErr
			uploadMu.Unlock()
			return e
		}

		dispatchCur := func() {
			if len(curMoves) == 0 {
				return
			}
			pid := curID
			payload := curBuf.Bytes() // transfer ownership directly to upload goroutine (zero copy)
			pMoves := curMoves
			curID = newGCPackID()
			curBuf = bytes.Buffer{}
			curMoves = nil

			uploadSem <- struct{}{}
			if hasUploadErr() != nil || ctx.Err() != nil {
				<-uploadSem
				return
			}
			uploadWG.Add(1)
			go func() {
				defer uploadWG.Done()
				defer func() { <-uploadSem }()
				err := f.ensureListed(ctx)
				var rid string
				if err == nil {
					rid, err = f.backend.PutPack(ctx, pid, payload)
				}
				if err != nil {
					uploadMu.Lock()
					if uploadErr == nil {
						uploadErr = fmt.Errorf("gc upload compacted pack %s: %w", pid, err)
					}
					uploadMu.Unlock()
					return
				}
				actualUpload.Add(int64(len(payload)))
				uploadMu.Lock()
				newPacks = append(newPacks, meta.Pack{
					PackID:    pid,
					RemoteID:  rid,
					Size:      int64(len(payload)),
					BlobCount: len(pMoves),
					CreatedNS: time.Now().UnixNano(),
				})
				moves = append(moves, pMoves...)
				uploadMu.Unlock()
			}()
		}

		fetchSem := make(chan struct{}, gcFetchConcurrency)
		for _, wave := range waves {
			if err := hasUploadErr(); err != nil {
				uploadWG.Wait()
				return nil, err
			}
			if err := ctx.Err(); err != nil {
				uploadWG.Wait()
				return nil, err
			}

			var fetchMu sync.Mutex
			var fetchWG sync.WaitGroup
			var fetchErr error
			var waveLive []fetchedCipher

			for _, sp := range wave {
				sp := sp
				fetchSem <- struct{}{}
				fetchWG.Add(1)
				go func() {
					defer fetchWG.Done()
					defer func() { <-fetchSem }()
					if len(sp.LiveBlobs) >= 4 {
						// 1 HTTP GET for the whole old pack, slice live ciphertexts in RAM.
						rawPack, err := f.backend.GetRange(ctx, sp.Pack.RemoteID, 0, -1)
						if err != nil {
							fetchMu.Lock()
							if fetchErr == nil {
								fetchErr = fmt.Errorf("gc fetch sparse pack %s: %w", sp.Pack.PackID, err)
							}
							fetchMu.Unlock()
							return
						}
						actualDownload.Add(int64(len(rawPack)))
						local := make([]fetchedCipher, 0, len(sp.LiveBlobs))
						for _, b := range sp.LiveBlobs {
							if b.PackOffset+b.EncLen > int64(len(rawPack)) {
								fetchMu.Lock()
								if fetchErr == nil {
									fetchErr = fmt.Errorf("gc blob %s out of range in pack %s", b.Hash, sp.Pack.PackID)
								}
								fetchMu.Unlock()
								return
							}
							c := append([]byte(nil), rawPack[b.PackOffset:b.PackOffset+b.EncLen]...)
							local = append(local, fetchedCipher{blob: b, cipher: c, locKey: blobLocKey(b)})
						}
						fetchMu.Lock()
						waveLive = append(waveLive, local...)
						fetchMu.Unlock()
					} else {
						// <= 3 live blobs: exact Range-GET per live blob!
						local := make([]fetchedCipher, 0, len(sp.LiveBlobs))
						for _, b := range sp.LiveBlobs {
							c, err := f.backend.GetRange(ctx, sp.Pack.RemoteID, b.PackOffset, b.EncLen)
							if err != nil {
								fetchMu.Lock()
								if fetchErr == nil {
									fetchErr = fmt.Errorf("gc range fetch blob %s: %w", b.Hash, err)
								}
								fetchMu.Unlock()
								return
							}
							actualDownload.Add(int64(len(c)))
							local = append(local, fetchedCipher{blob: b, cipher: c, locKey: blobLocKey(b)})
						}
						fetchMu.Lock()
						waveLive = append(waveLive, local...)
						fetchMu.Unlock()
					}
				}()
			}
			fetchWG.Wait()
			if fetchErr != nil {
				uploadWG.Wait()
				return nil, fetchErr
			}

			// Re-cluster this wave's live blobs by directory locality, then stream into concurrent uploads.
			sort.Slice(waveLive, func(i, j int) bool {
				return waveLive[i].locKey < waveLive[j].locKey
			})
			for _, fc := range waveLive {
				if int64(curBuf.Len()) > 0 && int64(curBuf.Len()+len(fc.cipher)) > opt.TargetPackSize+64*1024 {
					dispatchCur()
					if err := hasUploadErr(); err != nil {
						uploadWG.Wait()
						return nil, err
					}
				}
				off := int64(curBuf.Len())
				curBuf.Write(fc.cipher)
				curMoves = append(curMoves, meta.BlobMove{
					Hash:      fc.blob.Hash,
					NewPackID: curID,
					NewOffset: off,
				})
			}
			waveLive = nil // release ciphertext memory before fetching the next wave
		}
		dispatchCur()
		uploadWG.Wait()
		if err := hasUploadErr(); err != nil {
			return nil, err
		}
	}

	// Collect dead blobs and obsolete old packs.
	var deadBlobHashes []string
	var oldPackIDs []string
	oldPackByID := make(map[string]meta.Pack)
	for _, dp := range deadPacks {
		oldPackIDs = append(oldPackIDs, dp.Pack.PackID)
		oldPackByID[dp.Pack.PackID] = dp.Pack
		for _, b := range dp.DeadBlobs {
			deadBlobHashes = append(deadBlobHashes, b.Hash)
		}
	}
	for _, sp := range repackPacks {
		oldPackIDs = append(oldPackIDs, sp.Pack.PackID)
		oldPackByID[sp.Pack.PackID] = sp.Pack
		for _, b := range sp.DeadBlobs {
			deadBlobHashes = append(deadBlobHashes, b.Hash)
		}
	}

	// Stage 3a: Atomic SQLite switch linearized against Packer's dedup/large-file blob pins
	// so live GC can NEVER delete a blob an in-flight upload is referencing!
	var removedPackIDs []string
	var deletedBlobs []string
	err = f.packer.WithGCCommitLock(func(isPinned func(string) bool) error {
		var cerr error
		removedPackIDs, deletedBlobs, cerr = f.meta.CommitGCProtected(newPacks, moves, deadBlobHashes, oldPackIDs, isPinned)
		return cerr
	})
	if err != nil {
		return nil, fmt.Errorf("commit gc: %w", err)
	}

	// Invalidate in-memory extent & pack caches immediately so readers use the new pack locations.
	f.invalidateAllCaches()

	if f.syncEng != nil && (len(newPacks) > 0 || len(removedPackIDs) > 0) {
		for _, np := range newPacks {
			if npBlobs, _, berr := f.meta.GetPackBlobs(np.PackID); berr == nil {
				f.syncOnPackUploaded(np, npBlobs)
			}
		}
		f.syncMu.Lock()
		for _, pid := range removedPackIDs {
			f.syncEng.TombstonePack(pid)
		}
		f.persistSyncStateLocked()
		f.syncMu.Unlock()
		if _, err := f.SyncPush(ctx); err != nil {
			return nil, fmt.Errorf("gc keeps the old packs because it could not tell other devices: %w", err)
		}
	}

	// Stage 3b: MANDATORY cloud metadata snapshot BEFORE removing any old pack on cloud!
	// If this fails, we keep old packs intact so disaster recovery can never see dangling pack IDs.
	if !opt.SkipSnapshot && len(removedPackIDs) > 0 {
		if _, err := f.SnapshotMetaIncremental(ctx); err != nil {
			return nil, fmt.Errorf("gc aborted cloud pack deletion because metadata snapshot upload failed: %w", err)
		}
		rep.SnapshotUploaded = true
	}

	// A power cut must not bring back metadata that names the packs that go now.
	if err := f.meta.Flush(); err != nil {
		return nil, fmt.Errorf("gc keeps the old packs: flush the metadata: %w", err)
	}

	// Stage 3c: remove the obsolete packs and the orphans, to the trash unless opt.Permanent.
	var forGood, toTrash []hsync.PackRef
	for _, pid := range removedPackIDs {
		p := oldPackByID[pid]
		ref := hsync.PackRef{PackID: pid, RemoteID: p.RemoteID, Size: p.Size}
		if opt.Permanent && (f.syncEng == nil || packHardAllowed[pid]) {
			forGood = append(forGood, ref)
		} else {
			toTrash = append(toTrash, ref)
		}
	}
	var reclaimed int64
	remove := func(packs []hsync.PackRef, permanent bool, scope hsync.ReadScope, inUse func(*hsync.PackUse) map[string]bool) {
		removed, err := vault.Remove(ctx, packs, permanent, vault.Reading(scope, inUse))
		if err != nil {
			log.Printf("gc: warning: %v", err)
		}
		for _, p := range removed {
			reclaimed += p.Size
		}
	}
	remove(forGood, true, hsync.ReadScope{}, (*hsync.PackUse).Outside)
	remove(toTrash, false, hsync.ReadScope{}, (*hsync.PackUse).Outside)
	remove(cloudOrphans, opt.Permanent, orphanScope, (*hsync.PackUse).All)
	for _, h := range deletedBlobs {
		f.cache.EvictBlob(h)
	}

	// Best-effort cleanup of obsolete pre-checkpoint CRDT journals & local SQLite freelist/WAL.
	if f.syncEng != nil {
		jGrace := opt.GracePeriod
		if jGrace < 0 {
			jGrace = 0
		}
		_, _, _ = f.syncEng.PruneObsoleteJournals(ctx, jGrace)
		_, _ = f.syncEng.SweepHeartbeats(ctx, "", 8)
	}
	f.meta.CompactDB()

	ulBytes := actualUpload.Load()
	rep.NewPacks = len(newPacks)
	rep.DownloadBytes = actualDownload.Load()
	rep.UploadBytes = ulBytes
	rep.ReclaimedBytes = reclaimed - ulBytes
	if rep.ReclaimedBytes < 0 {
		rep.ReclaimedBytes = 0
	}
	return rep, nil
}

// PurgePath removes relPath from active tree AND every historical snapshot, then runs
// targeted GC on all affected packs so purged ciphertext is scrubbed out of cloud storage.
func (f *FS) PurgePath(ctx context.Context, relPath string, permanent bool) (removedNodes int, rep *GCReport, err error) {
	// Collect any active dirty/local-only files before PurgePath deletes them from SQLite
	// so their staging files are cleaned up cleanly without leaking local disk space.
	var stagedRefs []meta.StagedRef
	if target, lerr := f.LookupPath(relPath); lerr == nil {
		if target.Kind == meta.KindDir {
			if nodes, serr := f.meta.ListSubtreeInodes(target.Ino); serr == nil {
				for _, n := range nodes {
					if n.Kind == meta.KindFile {
						stagedRefs = append(stagedRefs, meta.StagedRef{Ino: n.Ino, State: n.State, LocalPath: n.LocalPath})
					}
				}
			}
		} else if target.Kind == meta.KindFile {
			stagedRefs = append(stagedRefs, meta.StagedRef{Ino: target.Ino, State: target.State, LocalPath: target.LocalPath})
		}
	}
	removedNodes, affectedPacks, err := f.meta.PurgePath(relPath)
	if err != nil {
		return 0, nil, err
	}
	for _, r := range stagedRefs {
		if r.State == meta.StateLocalDirty || r.State == meta.StateLocalOnly || f.isOpenForWrite(r.Ino) {
			f.unstage(r.Ino, -1, r.LocalPath)
		}
	}
	f.clearCanceledInos(stagedRefs)
	f.invalidateAllCaches()
	if len(affectedPacks) == 0 {
		return removedNodes, &GCReport{}, nil
	}
	// MinLiveRatio=1.0 forces repacking any pack that lost even 1 byte from the purged path!
	rep, err = f.RunGC(ctx, GCOptions{
		DryRun:        false,
		MinLiveRatio:  1.0,
		Permanent:     permanent,
		AllowRepack:   true,
		GracePeriod:   0,
		FilterPackIDs: affectedPacks,
	})
	return removedNodes, rep, err
}

func (f *FS) invalidateAllCaches() {
	f.invalidateDirCache()
	f.extMu.Lock()
	f.extCache = make(map[int64]extCacheEntry)
	f.extMu.Unlock()
	f.packInfoMu.Lock()
	f.packBlobs = make(map[string][]meta.Blob)
	f.packBlobsCount = 0
	f.packInfoMu.Unlock()
	f.hitMu.Lock()
	f.packHits = make(map[string]*packHitRecord)
	f.hitMu.Unlock()
	f.refreshPinnedBlobs()
}

// RestoreLocalDir reverses OffloadLocalDir: hydrates every file in the offloaded subtree
// back into a real local directory, verifies sizes, and atomically replaces the symlink/junction.
func (f *FS) RestoreLocalDir(ctx context.Context, origPath string) (fileCount int, totalBytes int64, err error) {
	absOrig, err := canonicalizePath(origPath)
	if err != nil {
		return 0, 0, err
	}
	rec, err := f.meta.GetOffload(absOrig)
	if err != nil {
		// Fallback to uncanonicalized Abs for records created prior to canonicalization.
		if alt, aerr := filepath.Abs(origPath); aerr == nil && alt != absOrig {
			if rec2, err2 := f.meta.GetOffload(alt); err2 == nil {
				absOrig = alt
				rec = rec2
				err = nil
			}
		}
		if err != nil {
			return 0, 0, fmt.Errorf("no offload record for %s: %w", absOrig, err)
		}
	}
	// Stop scheduling any new uploads for this offload immediately.
	canceledInos := f.cancelJobsForOrigPath(absOrig, rec.RootIno)
	fi, err := os.Lstat(absOrig)
	if err != nil && !os.IsNotExist(err) { // a restore that was interrupted may have removed the link
		return 0, 0, err
	}
	// Ensure origPath is still a link/reparse point before replacing it.
	if err == nil && fi.Mode()&os.ModeSymlink == 0 && fi.Mode().IsDir() {
		// On Windows, NTFS Junctions report ModeSymlink or ModeIrregular; if it's a normal real dir, abort safely!
		if _, rerr := os.Readlink(absOrig); rerr != nil {
			return 0, 0, fmt.Errorf("%s appears to be a real directory already, refusing to overwrite", absOrig)
		}
	}

	tmpDir := fmt.Sprintf("%s.hollow-restore-%d", absOrig, time.Now().UnixNano())
	if err := os.MkdirAll(tmpDir, 0o755); err != nil {
		return 0, 0, err
	}
	defer func() {
		if err != nil {
			_ = os.RemoveAll(tmpDir)
		}
	}()

	var walkRestore func(ino int64, dstDir string) error
	walkRestore = func(ino int64, dstDir string) error {
		entries, err := f.meta.ListDir(ino)
		if err != nil {
			return err
		}
		for _, e := range entries {
			dst := filepath.Join(dstDir, e.Name)
			switch e.Inode.Kind {
			case meta.KindDir:
				if err := os.MkdirAll(dst, os.FileMode(e.Inode.Mode&0o7777)); err != nil {
					return err
				}
				if err := walkRestore(e.Inode.Ino, dst); err != nil {
					return err
				}
			case meta.KindSymlink:
				if err := os.Symlink(e.Inode.Target, dst); err != nil {
					return err
				}
			case meta.KindFile:
				outF, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, os.FileMode(e.Inode.Mode&0o7777))
				if err != nil {
					return err
				}
				buf := make([]byte, 1<<20)
				var off int64
				for off < e.Inode.Size {
					want := min(int64(len(buf)), e.Inode.Size-off)
					n, rerr := f.ReadAt(ctx, e.Inode.Ino, buf[:want], off)
					if n > 0 {
						if _, werr := outF.Write(buf[:n]); werr != nil {
							_ = outF.Close()
							return werr
						}
						off += int64(n)
					}
					if errors.Is(rerr, io.EOF) {
						break
					}
					if rerr != nil {
						_ = outF.Close()
						return rerr
					}
				}
				if cerr := outF.Close(); cerr != nil {
					return cerr
				}
				if off != e.Inode.Size {
					return fmt.Errorf("%s: got %d of %d bytes", e.Name, off, e.Inode.Size)
				}
				mt := time.Unix(0, e.Inode.MtimeNS)
				_ = os.Chtimes(dst, mt, mt)
				fileCount++
				totalBytes += off
			}
		}
		return nil
	}

	if err = walkRestore(rec.RootIno, tmpDir); err != nil {
		return 0, 0, fmt.Errorf("hydrate restore %s: %w", absOrig, err)
	}

	if err = makeRestoredDurable(ctx, tmpDir); err != nil {
		return 0, 0, fmt.Errorf("flush %s: %w", tmpDir, err)
	}

	// Swap symlink/junction -> real restored directory.
	if err = os.Remove(absOrig); err != nil && !os.IsNotExist(err) {
		return 0, 0, fmt.Errorf("remove link %s: %w", absOrig, err)
	}
	if err = os.Rename(tmpDir, absOrig); err != nil {
		return 0, 0, fmt.Errorf("rename restored dir into %s: %w", absOrig, err)
	}
	if err := durable.Names(filepath.Dir(absOrig)); err != nil {
		return 0, 0, fmt.Errorf("%s is restored, but its copy in the vault stays: %w", absOrig, err)
	}
	_ = f.meta.RemoveOffload(absOrig)
	if refs, derr := f.meta.DeleteSubtreeWithRefs(rec.RootIno); derr == nil {
		for _, r := range refs {
			f.unstage(r.Ino, -1, r.LocalPath)
		}
		f.finishUnstaging()
		f.clearCanceledInos(refs, canceledInos...)
	} else {
		f.clearCanceledInos(nil, canceledInos...)
	}
	f.invalidateAllCaches()
	return fileCount, totalBytes, nil
}

// Virtual /.snapshots/<name>/... read-only lookup helpers called by vfs.go.
func (f *FS) snapGetAttr(ino int64) (*meta.Inode, error) {
	if ino == snapRootIno {
		now := time.Now().UnixNano()
		return &meta.Inode{Ino: snapRootIno, Kind: meta.KindDir, Mode: 0o555, MtimeNS: now, CtimeNS: now, State: meta.StateCloudOnly}, nil
	}
	sid, origIno := decodeSnapIno(ino)
	n, err := f.meta.SnapGetInode(sid, origIno)
	if err != nil {
		return nil, err
	}
	n.Ino = ino
	return n, nil
}

func (f *FS) snapLookup(parentIno int64, name string) (*meta.Inode, error) {
	if parentIno == snapRootIno {
		rec, err := f.meta.GetSnapshotByName(name)
		if err != nil {
			return nil, err
		}
		n, err := f.meta.SnapGetInode(rec.SnapID, 1)
		if err != nil {
			return nil, err
		}
		n.Ino = encodeSnapIno(rec.SnapID, 1)
		return n, nil
	}
	sid, origParent := decodeSnapIno(parentIno)
	n, err := f.meta.SnapLookup(sid, origParent, name)
	if err != nil {
		return nil, err
	}
	n.Ino = encodeSnapIno(sid, n.Ino)
	return n, nil
}

func (f *FS) snapReadDir(parentIno int64) ([]meta.DirEntry, error) {
	if parentIno == snapRootIno {
		snaps, err := f.meta.ListSnapshots()
		if err != nil {
			return nil, err
		}
		out := make([]meta.DirEntry, 0, len(snaps))
		for _, s := range snaps {
			out = append(out, meta.DirEntry{
				Name: s.Name,
				Inode: meta.Inode{
					Ino:     encodeSnapIno(s.SnapID, 1),
					Kind:    meta.KindDir,
					Mode:    0o555,
					MtimeNS: s.CreatedNS,
					CtimeNS: s.CreatedNS,
					State:   meta.StateCloudOnly,
				},
			})
		}
		return out, nil
	}
	sid, origParent := decodeSnapIno(parentIno)
	entries, err := f.meta.SnapListDir(sid, origParent)
	if err != nil {
		return nil, err
	}
	for i := range entries {
		entries[i].Inode.Ino = encodeSnapIno(sid, entries[i].Inode.Ino)
	}
	return entries, nil
}

func (f *FS) snapLookupPath(relPath string) (*meta.Inode, error) {
	clean := path.Clean("/" + relPath)
	trimmed := strings.TrimPrefix(clean, "/.snapshots")
	if trimmed == "" || trimmed == "/" {
		return f.snapGetAttr(snapRootIno)
	}
	parts := strings.Split(strings.TrimPrefix(trimmed, "/"), "/")
	cur := snapRootIno
	var node *meta.Inode
	var err error
	for _, p := range parts {
		if p == "" {
			continue
		}
		node, err = f.snapLookup(cur, p)
		if err != nil {
			return nil, err
		}
		cur = node.Ino
	}
	return node, nil
}

// Background maintenance: debounced auto-snapshot after uploads + safe Gear-1 Auto-GC (dead packs only).
func (f *FS) startMaintenance(ctx context.Context) {
	f.maintStop = make(chan struct{})
	if f.syncEng != nil {
		// Versions up to v0.4.2 left a heartbeat behind with every sync.
		f.maintWG.Add(1)
		go func() {
			defer f.maintWG.Done()
			if n, _ := f.syncEng.SweepHeartbeats(f.stopCtx, f.syncEng.DeviceID(), 4); n > 0 {
				log.Printf("auto-sync: removed %d outdated heartbeats of this device from the cloud", n)
			}
		}()
	}
	f.maintWG.Add(1)
	go func() {
		defer f.maintWG.Done()
		tickPeriod := 15 * time.Second
		if f.syncEng != nil && f.cfg.SyncInterval > 0 && f.cfg.SyncInterval < tickPeriod {
			tickPeriod = f.cfg.SyncInterval
		}
		if f.cfg.AutoGCInterval > 0 && f.cfg.AutoGCInterval < tickPeriod {
			tickPeriod = f.cfg.AutoGCInterval
		}
		if f.cfg.AutoSnapshot && f.cfg.AutoSnapshotMinInterval > 0 && f.cfg.AutoSnapshotMinInterval/2 < tickPeriod {
			tickPeriod = f.cfg.AutoSnapshotMinInterval / 2
		}
		if tickPeriod < 50*time.Millisecond {
			tickPeriod = 50 * time.Millisecond
		}
		ticker := time.NewTicker(tickPeriod)
		defer ticker.Stop()
		maintStartedAt := time.Now()
		lastAutoGC := time.Now()
		lastIndexSave := time.Now()
		lastSync := time.Now()

		for {
			select {
			case <-ctx.Done():
				return
			case <-f.maintStop:
				return
			case <-ticker.C:
				f.refreshList(ctx)
				// 1. Auto-snapshot: upload incremental HLWD1 metadata deltas (or compact to a fresh
				//    HLWS2 base when compaction triggers) once active uploads settle and cooldown elapses.
				//    Under continuous nonstop writes, cap settle deferral at minInt+1m so RPO stays bounded.
				if f.cfg.AutoSnapshot {
					f.snapDirtyMu.Lock()
					minInt := f.cfg.AutoSnapshotMinInterval
					settleWin := 30 * time.Second
					starveSlack := time.Minute
					if minInt > 0 {
						if w := max(minInt/2, 50*time.Millisecond); w < settleWin {
							settleWin = w
						}
						if s := max(minInt, 100*time.Millisecond); s < starveSlack {
							starveSlack = s
						}
					}
					sinceLast := time.Since(maintStartedAt)
					if !f.lastAutoSnapAt.IsZero() {
						sinceLast = time.Since(f.lastAutoSnapAt)
					}
					cooldownOK := minInt <= 0 || f.lastAutoSnapAt.IsZero() || sinceLast >= minInt
					settled := !f.metaDirtyForSnap || time.Since(f.lastCommitAt) >= settleWin
					wasDirty := f.metaDirtyForSnap
					starved := minInt > 0 && sinceLast >= minInt+starveSlack
					f.snapDirtyMu.Unlock()

					uploadsIdle := f.packer.ActiveUploads() == 0
					if cooldownOK && ((uploadsIdle && settled) || starved) && (wasDirty || f.NeedsAutoSnapshot()) {
						if wasDirty {
							f.snapDirtyMu.Lock()
							f.metaDirtyForSnap = false
							f.snapDirtyMu.Unlock()
						}
						if res, err := f.SnapshotMetaIncremental(ctx); err != nil {
							log.Printf("auto-snapshot warning: %v", err)
							if wasDirty {
								f.snapDirtyMu.Lock()
								f.metaDirtyForSnap = true
								f.snapDirtyMu.Unlock()
							}
						} else if res.Kind == "base" {
							log.Printf("auto-snapshot compacted base %s (raw %.1f MiB -> enc %.1f MiB, seq=%d)",
								res.Name, float64(res.RawBytes)/(1<<20), float64(res.EncBytes)/(1<<20), res.ToSeq)
						} else if res.Kind == "delta" {
							log.Printf("auto-snapshot uploaded delta %s (%d ops, seq=%d..%d, %.1f KiB)",
								res.Name, res.OpCount, res.FromSeq, res.ToSeq, float64(res.EncBytes)/1024)
						}
					}
				}
				// 1b. Periodically persist S3-GDSF cache index so hotness survives daemon restarts/crashes.
				if time.Since(lastIndexSave) >= 60*time.Second {
					lastIndexSave = time.Now()
					_ = f.cache.SaveIndex()
				}
				// 1c. Periodic serverless multi-device sync (Pull remote journals + Push committed outbox).
				if f.syncEng != nil && f.cfg.SyncInterval > 0 && time.Since(lastSync) >= f.cfg.SyncInterval {
					lastSync = time.Now()
					if _, serr := f.SyncNow(ctx, false); serr != nil {
						log.Printf("auto-sync warning: %v", serr)
					}
				}
				// 2. Auto-GC: Gear-1 dead packs (0 bandwidth) + optional Gear-2 sparse/tiny-pack compaction.
				if f.cfg.AutoGCInterval > 0 && time.Since(lastAutoGC) >= f.cfg.AutoGCInterval && f.packer.ActiveUploads() == 0 {
					lastAutoGC = time.Now()
					gcOpt := GCOptions{
						DryRun:         false,
						AllowRepack:    f.cfg.AutoRepack || f.cfg.AutoCompactTiny,
						TinyOnlyRepack: !f.cfg.AutoRepack && f.cfg.AutoCompactTiny,
						MinLiveRatio:   0.60,
						Permanent:      false, // always use Drive Trash 30-day safety net for automatic GC
						GracePeriod:    f.cfg.AutoGCGrace,
					}
					if f.cfg.AutoCompactTiny {
						gcOpt.MinPackSize = f.cfg.AutoCompactTinyMaxSize
						if gcOpt.MinPackSize <= 0 {
							gcOpt.MinPackSize = 4 * 1024 * 1024
						}
						gcOpt.MinTinyPacks = f.cfg.AutoCompactTinyMinPacks
						if gcOpt.MinTinyPacks <= 0 {
							gcOpt.MinTinyPacks = 16
						}
					} else if f.cfg.AutoRepack {
						gcOpt.MinPackSize = 4 * 1024 * 1024
					}
					rep, err := f.RunGC(ctx, gcOpt)
					if err != nil {
						log.Printf("auto-gc warning: %v", err)
					} else if rep.DeadPacks > 0 || rep.NewPacks > 0 {
						log.Printf("auto-gc: reclaimed %.1f MiB (%d dead packs, %d tiny compacted, %d new packs)",
							float64(rep.ReclaimedBytes)/(1<<20), rep.DeadPacks, rep.TinyPacks, rep.NewPacks)
					}
				}
			}
		}
	}()
}
