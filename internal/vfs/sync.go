package vfs

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"os"
	"runtime"
	"strings"
	"time"

	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	hsync "github.com/wspl/hollow/internal/sync"
)

const syncEngineKVKey = "engine_state_v1"

// SyncReport summarizes a SyncNow / SyncPull / SyncPush pass.
type SyncReport struct {
	DeviceID   string `json:"device_id"`
	PulledOps  int    `json:"pulled_ops"`
	PushedOps  int    `json:"pushed_ops"`
	Conflicts  int    `json:"conflicts"`
	ActiveDevs int    `json:"active_devices"`
	Checkpoint string `json:"checkpoint,omitempty"`
}

// ConflictInfo describes one projected conflict entry visible in the filesystem.
type ConflictInfo struct {
	Path        string `json:"path"`
	PrimaryPath string `json:"primary_path"`
	Kind        string `json:"kind"` // content, name, case
	ObjID       string `json:"obj_id"`
	RevID       string `json:"rev_id,omitempty"`
	Size        int64  `json:"size"`
}

func (f *FS) initSyncEngine() {
	if !f.cfg.SyncEnabled {
		return
	}
	st, err := hsync.NewBackendObjectStore(f.backend)
	if err != nil {
		log.Printf("sync: disabled because backend lacks SyncObjectStore: %v", err)
		return
	}
	devID := f.cfg.DeviceID
	if devID == "" {
		if saved, err := f.meta.LoadSyncKV("device_id"); err == nil && len(saved) > 0 {
			devID = string(saved)
		} else {
			host, _ := os.Hostname()
			devID = hsync.NewDeviceID(host)
			_ = f.meta.SaveSyncKV("device_id", []byte(devID))
		}
	} else {
		_ = f.meta.SaveSyncKV("device_id", []byte(devID))
	}

	projOpt := f.cfg.SyncProjOpts
	if !f.cfg.SyncProjOptsExplicit {
		projOpt = hsync.ProjectionOptions{
			CaseInsensitive: runtime.GOOS == "darwin" || runtime.GOOS == "windows",
			WindowsNames:    runtime.GOOS == "windows",
		}
	}
	host, _ := os.Hostname()
	eng := hsync.NewEngine(hsync.EngineConfig{
		DeviceID:        devID,
		Hostname:        host,
		OS:              runtime.GOOS,
		MasterKey:       f.masterKey,
		NowFn:           f.cfg.SyncNowFn,
		DeviceActiveTTL: f.cfg.SyncDeviceActiveTTL,
		PackGrace:       f.cfg.SyncPackGrace,
		TombstoneGrace:  f.cfg.SyncTombstoneGrace,
		DedupLeaseTTL:   f.cfg.SyncDedupLeaseTTL,
		ProjOptions:     projOpt,
	}, st)

	if raw, err := f.meta.LoadSyncKV(syncEngineKVKey); err == nil && len(raw) > 0 {
		if uerr := eng.UnmarshalSnapshot(raw); uerr != nil {
			log.Printf("sync: warning loading persisted engine state: %v", uerr)
		}
	}

	f.syncEng = eng
	f.packer.SetPackUploadedCallback(f.syncOnPackUploaded)
	f.packer.SetBlobDedupGuard(f.syncCanDedupBlob)
}

func (f *FS) SyncEnabled() bool { return f.syncEng != nil }

func (f *FS) SyncEngine() *hsync.Engine { return f.syncEng }

func (f *FS) persistSyncStateLocked() {
	if f.syncEng == nil {
		return
	}
	version := f.syncEng.SaveVersion()
	if version == f.syncSaved {
		return
	}
	raw, err := f.syncEng.MarshalSnapshot()
	if err != nil {
		log.Printf("sync: marshal snapshot warning: %v", err)
		return
	}
	if err := f.meta.SaveSyncKV(syncEngineKVKey, raw); err != nil {
		log.Printf("sync: save snapshot warning: %v", err)
		return
	}
	f.syncSaved = version
}

// flushSyncStateLocked runs before changes are published: this device must not use their numbers again
// for others after a power cut.
func (f *FS) flushSyncStateLocked() error {
	if !f.syncEng.HasPending() {
		return nil
	}
	f.persistSyncStateLocked()
	if err := f.meta.Flush(); err != nil {
		return fmt.Errorf("sync: flush the metadata: %w", err)
	}
	return nil
}

func (f *FS) syncCanDedupBlob(hash string) bool {
	if f.syncEng == nil {
		return true
	}
	_, ok := f.syncEng.CanDedupAgainstBlob(hash)
	return ok
}

func (f *FS) syncOnPackUploaded(pk meta.Pack, blobs []meta.Blob) {
	if f.syncEng == nil {
		return
	}
	recs := make([]hsync.BlobRecord, len(blobs))
	for i, b := range blobs {
		recs[i] = hsync.BlobRecord{
			Hash:       b.Hash,
			PackID:     pk.PackID,
			RemoteID:   pk.RemoteID,
			PackOffset: b.PackOffset,
			EncLen:     b.EncLen,
			RawLen:     b.RawLen,
			Flags:      b.Flags,
		}
	}
	f.syncMu.Lock()
	f.syncEng.RegisterLocalPack(hsync.PackRecord{
		PackID:       pk.PackID,
		RemoteID:     pk.RemoteID,
		Size:         pk.Size,
		BlobCount:    pk.BlobCount,
		CreatedNS:    pk.CreatedNS,
		OriginDevice: f.syncEng.DeviceID(),
		Blobs:        recs,
	})
	f.persistSyncStateLocked()
	f.syncMu.Unlock()
}

func (f *FS) parentObjIDFor(parentIno int64) string {
	if parentIno <= 1 {
		return hsync.RootObjID
	}
	p, err := f.meta.GetInode(parentIno)
	if err != nil || p.ObjID == "" {
		return hsync.RootObjID
	}
	return p.ObjID
}

func objIDsForNode(objID, mergedObjs string) []string {
	if mergedObjs != "" {
		parts := strings.Split(mergedObjs, ",")
		out := make([]string, 0, len(parts))
		for _, p := range parts {
			if p != "" {
				out = append(out, p)
			}
		}
		if len(out) > 0 {
			return out
		}
	}
	if objID == "" {
		return nil
	}
	return []string{objID}
}

func (f *FS) syncOnMkdir(parentIno int64, n *meta.Inode, name string) {
	if f.syncEng == nil || n == nil || n.ObjID == "" {
		return
	}
	parObj := f.parentObjIDFor(parentIno)
	f.syncMu.Lock()
	f.syncEng.LocalCreateDirWithID(n.ObjID, parObj, name, n.Mode)
	f.persistSyncStateLocked()
	f.syncMu.Unlock()
}

func (f *FS) syncOnSymlink(parentIno int64, n *meta.Inode, name, target string) {
	if f.syncEng == nil || n == nil || n.ObjID == "" {
		return
	}
	parObj := f.parentObjIDFor(parentIno)
	f.syncMu.Lock()
	_, _, putOp := f.syncEng.LocalCreateSymlinkWithID(n.ObjID, parObj, name, target, n.Mode, n.MtimeNS)
	_ = f.meta.SetHeadRev(n.Ino, putOp.ID.String())
	f.persistSyncStateLocked()
	f.syncMu.Unlock()
}

func (f *FS) syncOnChmod(ino int64, mode *uint32, mtimeNS *int64) {
	if f.syncEng == nil {
		return
	}
	n, err := f.meta.GetInode(ino)
	if err != nil || n.ObjID == "" || n.ConflictRev != "" {
		return
	}
	f.syncMu.Lock()
	if f.syncEng.HasObj(n.ObjID) {
		m := n.Mode
		if mode != nil {
			m = *mode
		}
		mt := n.MtimeNS
		if mtimeNS != nil {
			mt = *mtimeNS
		}
		f.syncEng.LocalChmod(n.ObjID, m, mt)
		f.persistSyncStateLocked()
	}
	f.syncMu.Unlock()
}

func (f *FS) syncOnFileCommitted(ev pack.FileSyncEvent) {
	if f.syncEng == nil || ev.Inode.ObjID == "" {
		return
	}
	parIno := ev.ParentIno
	name := ev.Name
	if curP, curN, err := f.meta.LookupParentOf(ev.Ino); err == nil {
		parIno = curP
		name = curN
	}
	parObj := f.parentObjIDFor(parIno)

	exts := make([]hsync.ExtentRef, len(ev.Extents))
	for i, e := range ev.Extents {
		exts[i] = hsync.ExtentRef{
			FileOffset: e.FileOffset,
			Length:     e.Length,
			BlobHash:   e.BlobHash,
		}
	}

	f.syncMu.Lock()
	var putOp hsync.Op
	if !f.syncEng.HasObj(ev.Inode.ObjID) {
		_, _, putOp = f.syncEng.LocalCreateAndPutFileWithID(
			ev.Inode.ObjID, parObj, name, ev.Inode.Mode, ev.RawBytes, ev.Inode.MtimeNS, exts)
	} else {
		var parents []hsync.OpID
		if ev.Inode.BaseRev != "" {
			if parsed, perr := hsync.ParseOpID(ev.Inode.BaseRev); perr == nil && !parsed.IsZero() {
				parents = []hsync.OpID{parsed}
			}
		} else if ev.Inode.HeadRev != "" {
			if parsed, perr := hsync.ParseOpID(ev.Inode.HeadRev); perr == nil && !parsed.IsZero() {
				parents = []hsync.OpID{parsed}
			}
		}
		putOp = f.syncEng.LocalPutContent(
			ev.Inode.ObjID, parents, ev.Inode.Mode, ev.RawBytes, ev.Inode.MtimeNS, exts)
	}
	_ = f.meta.SetHeadRev(ev.Ino, putOp.ID.String())
	f.persistSyncStateLocked()
	f.syncMu.Unlock()
}

func (f *FS) syncOnUnlink(rem meta.RemovedInode) {
	if f.syncEng == nil || rem.ObjID == "" {
		return
	}
	f.syncMu.Lock()
	defer f.syncMu.Unlock()
	if rem.ConflictKind == "content" && rem.ConflictRev != "" {
		if dropID, err := hsync.ParseOpID(rem.ConflictRev); err == nil && !dropID.IsZero() {
			f.syncEng.LocalResolveConflict(rem.ObjID, dropID)
			f.persistSyncStateLocked()
		}
		return
	}
	if f.syncEng.HasObj(rem.ObjID) {
		f.syncEng.LocalDelete(rem.ObjID)
		f.persistSyncStateLocked()
	}
}

func (f *FS) syncOnRemoveDir(objID, mergedObjs string) {
	if f.syncEng == nil {
		return
	}
	ids := objIDsForNode(objID, mergedObjs)
	if len(ids) == 0 {
		return
	}
	f.syncMu.Lock()
	var tracked []string
	for _, id := range ids {
		if f.syncEng.HasObj(id) {
			tracked = append(tracked, id)
		}
	}
	if len(tracked) > 0 {
		f.syncEng.LocalDelete(tracked...)
		f.persistSyncStateLocked()
	}
	f.syncMu.Unlock()
}

func (f *FS) syncOnRename(moving *meta.Inode, replaced meta.RemovedInode, newParent int64, newName string) {
	if f.syncEng == nil || moving == nil {
		return
	}
	newParObj := f.parentObjIDFor(newParent)
	f.syncMu.Lock()
	defer f.syncMu.Unlock()

	changed := false
	if replaced.Ino != 0 && replaced.ObjID != "" {
		if replaced.ConflictKind == "content" && replaced.ConflictRev != "" {
			if dropID, err := hsync.ParseOpID(replaced.ConflictRev); err == nil && !dropID.IsZero() {
				f.syncEng.LocalResolveConflict(replaced.ObjID, dropID)
				changed = true
			}
		} else {
			for _, id := range objIDsForNode(replaced.ObjID, replaced.MergedObjs) {
				if f.syncEng.HasObj(id) {
					f.syncEng.LocalDelete(id)
					changed = true
				}
			}
		}
	}

	var moveIDs []string
	for _, id := range objIDsForNode(moving.ObjID, moving.MergedObjs) {
		if f.syncEng.HasObj(id) {
			moveIDs = append(moveIDs, id)
		}
	}
	if len(moveIDs) > 0 {
		f.syncEng.LocalMove(moveIDs, newParObj, newName)
		changed = true
	}
	if changed {
		f.persistSyncStateLocked()
	}
}

func (f *FS) syncEnsureDirChain(relPath string) {
	if f.syncEng == nil {
		return
	}
	parts := strings.Split(strings.Trim(relPath, "/"), "/")
	curIno := int64(1)
	for _, part := range parts {
		if part == "" {
			continue
		}
		child, err := f.meta.Lookup(curIno, part)
		if err != nil {
			return
		}
		if child.Kind == meta.KindDir && child.ObjID != "" {
			f.syncMu.Lock()
			if !f.syncEng.HasObj(child.ObjID) {
				f.syncEng.LocalCreateDirWithID(child.ObjID, f.parentObjIDFor(curIno), part, child.Mode)
				f.persistSyncStateLocked()
			}
			f.syncMu.Unlock()
		}
		curIno = child.Ino
	}
}

func (f *FS) syncEnsureSubtreeStructure(rootIno int64) {
	if f.syncEng == nil {
		return
	}
	var walk func(parentIno int64)
	walk = func(parentIno int64) {
		entries, err := f.meta.ListDir(parentIno)
		if err != nil {
			return
		}
		for _, e := range entries {
			switch e.Inode.Kind {
			case meta.KindDir:
				if e.Inode.ObjID != "" {
					f.syncMu.Lock()
					if !f.syncEng.HasObj(e.Inode.ObjID) {
						f.syncEng.LocalCreateDirWithID(e.Inode.ObjID, f.parentObjIDFor(parentIno), e.Name, e.Inode.Mode)
					}
					f.syncMu.Unlock()
				}
				walk(e.Inode.Ino)
			case meta.KindSymlink:
				if e.Inode.ObjID != "" {
					f.syncMu.Lock()
					if !f.syncEng.HasObj(e.Inode.ObjID) {
						_, _, putOp := f.syncEng.LocalCreateSymlinkWithID(e.Inode.ObjID, f.parentObjIDFor(parentIno), e.Name, e.Inode.Target, e.Inode.Mode, e.Inode.MtimeNS)
						_ = f.meta.SetHeadRev(e.Inode.Ino, putOp.ID.String())
					}
					f.syncMu.Unlock()
				}
			}
		}
	}
	walk(rootIno)
	f.syncMu.Lock()
	f.persistSyncStateLocked()
	f.syncMu.Unlock()
}

func (f *FS) openWriterInosSnapshot() map[int64]bool {
	f.writersMu.Lock()
	out := make(map[int64]bool, len(f.writers)+len(f.openingWrites))
	for ino := range f.writers {
		out[ino] = true
	}
	for ino := range f.openingWrites {
		out[ino] = true
	}
	f.writersMu.Unlock()
	return out
}

// applySyncProjectionLocked brings SQLite in line with the engine. It does nothing when neither has
// changed since the last time: every run rewrites all entries and makes the next metadata snapshot
// a full one.
func (f *FS) applySyncProjectionLocked() error {
	if f.syncEng == nil {
		return nil
	}
	version := f.syncEng.TreeVersion()
	if version == f.syncApplied {
		return nil
	}
	proj := f.syncEng.Project()
	livePacks := f.syncEng.LivePacks()

	packSpecs := make([]meta.SyncPackSpec, len(livePacks))
	for i, pr := range livePacks {
		blobs := make([]meta.Blob, len(pr.Blobs))
		for j, b := range pr.Blobs {
			blobs[j] = meta.Blob{
				Hash:       b.Hash,
				PackID:     pr.PackID,
				RemoteID:   pr.RemoteID,
				PackOffset: b.PackOffset,
				EncLen:     b.EncLen,
				RawLen:     b.RawLen,
				Flags:      b.Flags,
			}
		}
		packSpecs[i] = meta.SyncPackSpec{
			Pack: meta.Pack{
				PackID:    pr.PackID,
				RemoteID:  pr.RemoteID,
				Size:      pr.Size,
				BlobCount: pr.BlobCount,
				CreatedNS: pr.CreatedNS,
			},
			Blobs: blobs,
		}
	}

	nodeSpecs := make([]meta.SyncNodeSpec, 0, len(proj.ByPath))
	for _, pe := range proj.ByPath {
		if pe.Path == "/" {
			continue
		}
		exts := make([]meta.Extent, len(pe.Extents))
		for i, e := range pe.Extents {
			exts[i] = meta.Extent{
				FileOffset: e.FileOffset,
				Length:     e.Length,
				BlobHash:   e.BlobHash,
			}
		}
		confRev := ""
		if pe.ConflictKind == "content" && !pe.HeadOpID.IsZero() {
			confRev = pe.HeadOpID.String()
		}
		nodeSpecs = append(nodeSpecs, meta.SyncNodeSpec{
			Path:         pe.Path,
			Name:         pe.Name,
			Kind:         pe.Kind,
			ObjID:        pe.ObjID,
			MergedObjs:   strings.Join(pe.MergedObjIDs, ","),
			Mode:         pe.Mode,
			Size:         pe.Size,
			MtimeNS:      pe.MtimeNS,
			Target:       pe.Target,
			HeadRev:      pe.HeadOpID.String(),
			ConflictRev:  confRev,
			ConflictKind: pe.ConflictKind,
			Extents:      exts,
		})
	}

	incomplete, err := f.meta.ApplySyncProjection(packSpecs, nodeSpecs, f.openWriterInosSnapshot())
	if err != nil {
		return err
	}
	if incomplete {
		version = 0
	}
	f.syncApplied = version
	f.invalidateAllCaches()
	return nil
}

func (f *FS) repackMissingSyncBlobs(ctx context.Context, missingHashes []string) (*hsync.PackRecord, error) {
	var rb [12]byte
	_, _ = rand.Read(rb[:])
	packID := "p_" + hex.EncodeToString(rb[:])

	var packBuf []byte
	var recs []hsync.BlobRecord
	var metaBlobs []meta.Blob

	for _, hHex := range missingHashes {
		raw, ok, err := f.cache.ReadFullBlob(hHex)
		if err != nil || !ok {
			return nil, fmt.Errorf("pre-push repack: blob %s not available in local cache", hHex)
		}
		h, err := crypto.ParseHashHex(hHex)
		if err != nil {
			return nil, err
		}
		if crypto.HashBytes(raw) != h {
			return nil, fmt.Errorf("pre-push repack: blob %s is damaged in the local cache", hHex)
		}
		enc, flags, err := crypto.EncryptBlobWithMode(f.masterKey, h, raw, crypto.CompressionFast)
		if err != nil {
			return nil, err
		}
		off := int64(len(packBuf))
		packBuf = append(packBuf, enc...)
		recs = append(recs, hsync.BlobRecord{
			Hash:       hHex,
			PackID:     packID,
			PackOffset: off,
			EncLen:     int64(len(enc)),
			RawLen:     int64(len(raw)),
			Flags:      flags,
		})
		metaBlobs = append(metaBlobs, meta.Blob{
			Hash:       hHex,
			PackID:     packID,
			PackOffset: off,
			EncLen:     int64(len(enc)),
			RawLen:     int64(len(raw)),
			Flags:      flags,
		})
	}

	if err := f.ensureListed(ctx); err != nil {
		return nil, err
	}
	rid, err := f.backend.PutPack(ctx, packID, packBuf)
	if err != nil {
		return nil, err
	}
	now := time.Now().UnixNano()
	for i := range recs {
		recs[i].RemoteID = rid
		metaBlobs[i].RemoteID = rid
	}
	pk := meta.Pack{
		PackID:    packID,
		RemoteID:  rid,
		Size:      int64(len(packBuf)),
		BlobCount: len(recs),
		CreatedNS: now,
	}
	if _, err := f.meta.CommitPack(&pk, metaBlobs, nil); err != nil {
		return nil, err
	}
	return &hsync.PackRecord{
		PackID:       packID,
		RemoteID:     rid,
		Size:         pk.Size,
		BlobCount:    pk.BlobCount,
		CreatedNS:    now,
		OriginDevice: f.syncEng.DeviceID(),
		Blobs:        recs,
	}, nil
}

// SyncPull fetches new remote journals/checkpoints/heartbeats and reconciles into local SQLite.
func (f *FS) SyncPull(ctx context.Context) (int, error) {
	if f.syncEng == nil {
		return 0, errors.New("multi-device sync is not enabled on this mount")
	}
	f.syncMu.Lock()
	defer f.syncMu.Unlock()
	applied, err := f.syncEng.Pull(ctx)
	if err != nil {
		return applied, err
	}
	if applied > 0 {
		if aerr := f.applySyncProjectionLocked(); aerr != nil {
			return applied, aerr
		}
	}
	f.persistSyncStateLocked()
	return applied, nil
}

// SyncPush runs Pull + Pre-Push Audit + encrypted JournalBatch upload + Heartbeat.
func (f *FS) SyncPush(ctx context.Context) (int, error) {
	if f.syncEng == nil {
		return 0, errors.New("multi-device sync is not enabled on this mount")
	}
	f.syncMu.Lock()
	defer f.syncMu.Unlock()
	if err := f.flushSyncStateLocked(); err != nil {
		return 0, err
	}
	pushed, err := f.syncEng.Push(ctx, f.repackMissingSyncBlobs)
	if err != nil {
		return pushed, err
	}
	if aerr := f.applySyncProjectionLocked(); aerr != nil {
		return pushed, aerr
	}
	f.persistSyncStateLocked()
	return pushed, nil
}

// SyncNow flushes ready local changes (if flushDirty is true), pulls remote changes,
// pushes pending local journal ops, and reconciles SQLite projection.
func (f *FS) SyncNow(ctx context.Context, flushDirty bool) (*SyncReport, error) {
	if f.syncEng == nil {
		return nil, errors.New("multi-device sync is not enabled on this mount")
	}
	if flushDirty {
		if err := f.FlushAll(ctx); err != nil {
			return nil, fmt.Errorf("sync flush dirty: %w", err)
		}
	}
	f.syncMu.Lock()
	defer f.syncMu.Unlock()

	pulled, err := f.syncEng.Pull(ctx)
	if err != nil {
		return nil, err
	}
	po := hsync.PushOptions{SkipPull: true}
	if !flushDirty {
		po.HeartbeatMinGap = 30 * time.Second // the maintenance loop calls this every few seconds
	}
	if err := f.flushSyncStateLocked(); err != nil {
		return nil, err
	}
	pushed, err := f.syncEng.PushWith(ctx, f.repackMissingSyncBlobs, po)
	if err != nil {
		return nil, err
	}
	if err := f.applySyncProjectionLocked(); err != nil {
		return nil, err
	}
	f.persistSyncStateLocked()

	st := f.syncEng.Stats()
	return &SyncReport{
		DeviceID:   st.DeviceID,
		PulledOps:  pulled,
		PushedOps:  pushed,
		Conflicts:  st.Conflicts,
		ActiveDevs: len(st.ActiveDevices),
	}, nil
}

// WriteSyncCheckpoint writes an encrypted compacted Checkpoint to cloud.
func (f *FS) WriteSyncCheckpoint(ctx context.Context) (string, error) {
	if f.syncEng == nil {
		return "", errors.New("multi-device sync is not enabled on this mount")
	}
	f.syncMu.Lock()
	defer f.syncMu.Unlock()
	p, err := f.syncEng.WriteCheckpoint(ctx)
	if err == nil {
		f.persistSyncStateLocked()
	}
	return p, err
}

// SyncStatus returns current multi-device sync stats (nil if sync disabled).
func (f *FS) SyncStatus() *hsync.EngineStats {
	if f.syncEng == nil {
		return nil
	}
	st := f.syncEng.Stats()
	return &st
}

// SyncConflicts lists all currently projected conflict entries.
func (f *FS) SyncConflicts() []ConflictInfo {
	if f.syncEng == nil {
		return nil
	}
	proj := f.syncEng.Project()
	out := make([]ConflictInfo, 0, len(proj.Conflicts))
	for _, c := range proj.Conflicts {
		out = append(out, ConflictInfo{
			Path:        c.Path,
			PrimaryPath: c.PrimaryPath,
			Kind:        c.ConflictKind,
			ObjID:       c.ObjID,
			RevID:       c.HeadOpID.String(),
			Size:        c.Size,
		})
	}
	return out
}

// ResolveConflict resolves a projected conflict copy by path.
func (f *FS) ResolveConflict(conflictPath string) error {
	if f.syncEng == nil {
		return errors.New("multi-device sync is not enabled on this mount")
	}
	f.syncMu.Lock()
	defer f.syncMu.Unlock()
	proj := f.syncEng.Project()
	pe, ok := proj.ByPath[conflictPath]
	if !ok || !pe.IsConflictCopy {
		return fmt.Errorf("conflict not found at %s", conflictPath)
	}
	if pe.ConflictKind == "content" && !pe.HeadOpID.IsZero() {
		f.syncEng.LocalResolveConflict(pe.ObjID, pe.HeadOpID)
	} else {
		f.syncEng.LocalDelete(pe.ObjID)
	}
	if err := f.applySyncProjectionLocked(); err != nil {
		return err
	}
	f.persistSyncStateLocked()
	return nil
}
