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
	"slices"
	"strings"
	"time"

	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	hsync "github.com/wspl/hollow/internal/sync"
)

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
		// Once other machines have this drive, too, what happens without sync has to be told to them later:
		// a file that is gone here could not be told from one that has not arrived.
		if _, err := f.meta.LoadSyncKV(syncEngineKVKey); err != nil {
			return
		}
		log.Printf("sync: this drive is shared with other machines. Changes are exchanged with --sync only")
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

	f.syncEng = eng
	f.loadSyncState()
	f.packer.SetPackUploadedCallback(f.syncOnPackUploaded)
	f.packer.SetBlobDedupGuard(f.syncCanDedupBlob)
	if err := f.separateNames(); err != nil {
		log.Printf("sync: %v", err)
	}
}

func (f *FS) SyncEngine() *hsync.Engine { return f.syncEng }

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
	f.syncMu.Lock()
	f.syncEng.RegisterLocalPack(packRecord(pk, blobs, f.syncEng.DeviceID()))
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

// objIDsForNode returns objID, and the other objects that it is merged with.
func objIDsForNode(objID, mergedObjs string) []string {
	if mergedObjs != "" {
		parts := strings.Split(mergedObjs, ",")
		out := make([]string, 0, len(parts))
		for _, p := range parts {
			if p != "" {
				out = append(out, p)
			}
		}
		if i := slices.Index(out, objID); i > 0 {
			out[0], out[i] = out[i], out[0]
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
	if err != nil || n.ObjID == "" || n.ConflictRev != "" && mode == nil {
		return
	}
	f.syncMu.Lock()
	if n.ConflictRev != "" { // permissions belong to the file, not to one of its versions
		if parent, name, err := f.meta.LookupParentOf(ino); err == nil {
			f.endConflictLocked(n, f.parentObjIDFor(parent), name)
		}
	}
	if n.ConflictRev == "" && f.syncEng.HasObj(n.ObjID) {
		m := n.Mode
		if mode != nil {
			m = *mode
		}
		mt := n.MtimeNS
		if mtimeNS != nil {
			mt = *mtimeNS
		}
		var twins []string
		if n.Kind != meta.KindDir {
			twins = objIDsForNode(n.ObjID, n.MergedObjs)
		}
		f.syncEng.LocalChmod(n.ObjID, m, mt, twins...)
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
		exts[i] = hsync.ExtentRef{FileOffset: e.FileOffset, Length: e.Length, BlobHash: e.BlobHash, BlobOffset: e.BlobOffset}
	}

	f.syncMu.Lock()
	var twins []string
	if cur, err := f.meta.GetInode(ev.Ino); err == nil {
		f.endConflictLocked(cur, parObj, name)
		if cur.ObjID != "" && cur.ObjID != ev.Inode.ObjID {
			ev.Inode.ObjID, ev.Inode.BaseRev, ev.Inode.HeadRev = cur.ObjID, "", cur.HeadRev
		}
		twins = objIDsForNode(cur.ObjID, cur.MergedObjs)
	}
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
			ev.Inode.ObjID, parents, ev.Inode.Mode, ev.RawBytes, ev.Inode.MtimeNS, exts, twins...)
	}
	_ = f.meta.SetHeadRev(ev.Ino, putOp.ID.String())
	f.persistSyncStateLocked()
	f.syncMu.Unlock()
}

// endConflictLocked makes a file of its own of a conflict copy that a user has edited, moved, or kept when
// he deleted its file. Otherwise it would change together with that file. It does nothing for other files.
func (f *FS) endConflictLocked(n *meta.Inode, parentObj, name string) {
	switch n.ConflictKind {
	case "content":
		head, err := hsync.ParseOpID(n.ConflictRev)
		if err != nil {
			return
		}
		id, version, ok := f.syncEng.DetachVersion(n.ObjID, head, parentObj, name, objIDsForNode(n.ObjID, n.MergedObjs)...)
		if !ok {
			return
		}
		n.ObjID, n.HeadRev, n.MergedObjs = id, version.String(), ""
	case "name":
		f.syncEng.KeepParents(objIDsForNode(n.ObjID, n.MergedObjs)...)
		f.syncEng.LocalMove(objIDsForNode(n.ObjID, n.MergedObjs), parentObj, name)
	default:
		return
	}
	n.ConflictRev, n.ConflictKind = "", ""
	_ = f.meta.EndConflict(n.Ino, n.ObjID, n.HeadRev)
}

// keepCopiesLocked is called when a file or directory is deleted or moved away. Its conflict copies stay,
// under the names they have. objIDs are the objects of what goes.
func (f *FS) keepCopiesLocked(parent int64, name string, objIDs []string) {
	end := func(prefix string, of func(c *meta.DirEntry) bool) {
		copies, err := f.meta.ConflictCopies(parent, prefix)
		if err != nil || len(copies) == 0 {
			return
		}
		parentObj := f.parentObjIDFor(parent)
		for i := range copies {
			if c := &copies[i]; c.Name != name && of(c) {
				f.endConflictLocked(&c.Inode, parentObj, c.Name)
			}
		}
	}
	end(hsync.CopiesPrefix(name), func(c *meta.DirEntry) bool {
		return c.Inode.ConflictKind == "name" || slices.Contains(objIDs, c.Inode.ObjID)
	})
	if key, _ := hsync.CopyKey(name); key != "" { // others have a number because the name was taken
		end(key[:strings.LastIndex(key, ")")+1]+"-", func(c *meta.DirEntry) bool {
			other, _ := hsync.CopyKey(c.Name)
			return other == key
		})
	}
}

func (f *FS) syncOnUnlink(parent int64, name string, rem meta.RemovedInode) {
	if f.syncEng == nil || rem.ObjID == "" {
		return
	}
	f.syncMu.Lock()
	defer f.syncMu.Unlock()
	ids := objIDsForNode(rem.ObjID, rem.MergedObjs)
	if rem.ConflictKind == "content" && rem.ConflictRev != "" {
		if dropID, err := hsync.ParseOpID(rem.ConflictRev); err == nil && !dropID.IsZero() {
			f.syncEng.LocalResolveConflict(rem.ObjID, dropID, ids...)
			f.persistSyncStateLocked()
		}
		return
	}
	f.keepCopiesLocked(parent, name, ids)
	if f.syncEng.HasObj(rem.ObjID) {
		f.syncDeleteLocked(ids...)
		f.persistSyncStateLocked()
	}
}

func (f *FS) syncOnRemoveDir(parent int64, name, objID, mergedObjs string) {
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
	f.keepCopiesLocked(parent, name, ids)
	if len(tracked) > 0 {
		f.syncDeleteLocked(tracked...)
		f.persistSyncStateLocked()
	}
	f.syncMu.Unlock()
}

func (f *FS) syncOnRename(moving *meta.Inode, replaced meta.RemovedInode, oldParent int64, oldName string, newParent int64, newName string) {
	if f.syncEng == nil || moving == nil {
		return
	}
	newParObj := f.parentObjIDFor(newParent)
	f.syncMu.Lock()
	defer f.syncMu.Unlock()

	changed := moving.ConflictKind != ""
	if moving.ConflictKind == "content" {
		f.endConflictLocked(moving, newParObj, newName)
	} else {
		f.keepCopiesLocked(oldParent, oldName, objIDsForNode(moving.ObjID, moving.MergedObjs))
	}
	if replaced.Ino != 0 && replaced.ObjID != "" {
		if replaced.ConflictKind == "content" && replaced.ConflictRev != "" {
			if dropID, err := hsync.ParseOpID(replaced.ConflictRev); err == nil && !dropID.IsZero() {
				f.syncEng.LocalResolveConflict(replaced.ObjID, dropID, objIDsForNode(replaced.ObjID, replaced.MergedObjs)...)
				changed = true
			}
		} else {
			f.keepCopiesLocked(newParent, newName, objIDsForNode(replaced.ObjID, replaced.MergedObjs))
			for _, id := range objIDsForNode(replaced.ObjID, replaced.MergedObjs) {
				if f.syncEng.HasObj(id) {
					f.syncDeleteLocked(id)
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
		f.syncEng.KeepParents(moveIDs...)
		f.syncEng.LocalMove(moveIDs, newParObj, newName)
		if moving.ConflictKind == "name" {
			_ = f.meta.EndConflict(moving.Ino, moving.ObjID, moving.HeadRev)
		}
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

// WriteSyncCheckpoint writes an encrypted compacted Checkpoint to cloud.
func (f *FS) WriteSyncCheckpoint(ctx context.Context) (string, error) {
	if f.syncEng == nil {
		return "", errors.New("multi-device sync is not enabled on this mount")
	}
	if _, err := f.sync(ctx, false, nil); err != nil { // it must have all that is in the last one
		return "", err
	}
	f.syncRun.Lock()
	defer f.syncRun.Unlock()
	p, err := f.syncEng.WriteCheckpoint(ctx)
	if err == nil {
		f.syncMu.Lock()
		f.persistSyncStateLocked()
		f.syncMu.Unlock()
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
		f.syncEng.LocalResolveConflict(pe.ObjID, pe.HeadOpID, pe.MergedObjIDs...)
	} else {
		f.syncDeleteLocked(objIDsForNode(pe.ObjID, strings.Join(pe.MergedObjIDs, ","))...)
	}
	if err := f.applySyncProjectionLocked(true); err != nil {
		return err
	}
	f.persistSyncStateLocked()
	return nil
}
