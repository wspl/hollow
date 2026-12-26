package vfs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	hsync "github.com/wspl/hollow/internal/sync"

	"github.com/wspl/hollow/internal/meta"
)

// Several machines with the same drive
//
// What users do goes into the metadata at once, and from there to the sync engine, which tells the others.
// What others do comes into the engine first, and applySyncProjectionLocked brings it into the metadata.
// Requests to the cloud take long, so no user waits for them: syncMu is only held for work on this machine.

const (
	syncEngineKVKey = "engine_state_v1"
	syncSeenKVKey   = "seen"

	syncLogMin   = 1 << 20     // so many bytes of changes are kept before the state is saved as a whole
	syncApplyGap = time.Minute // between two looks at the whole tree when only this machine has changed it
)

// syncState is what is known about the engine and the metadata.
type syncState struct {
	saved    uint64 // SaveVersion of the engine that is in the metadata; 0: none
	size     int    // of the last complete state there, uncompressed
	comp     int    // and compressed
	logged   int    // bytes of the changes since then
	nextLog  uint64
	applied  uint64 // ForeignVersion that is in the metadata; 0: something is missing
	tree     uint64 // TreeVersion of that time
	when     time.Time
	packs    map[string]bool // that are in the metadata
	complete bool            // the engine knows all entries
	separate bool            // there are no files with several names

	// What users can have seen when they delete something: the changes that were in the metadata, except for
	// those of files that are open here or have changed here.
	seen     hsync.VersionVector
	held     map[string]hsync.OpID
	seenJSON string
}

func (f *FS) loadSyncState() {
	raw, changes, next, err := f.meta.LoadSyncState(syncEngineKVKey)
	st := &f.syncState
	switch {
	case errors.Is(err, meta.ErrNotFound) || err == nil && len(raw) == 0:
		return
	case err == nil:
		if st.size, err = f.syncEng.UnmarshalSnapshot(raw); err == nil {
			st.comp, st.nextLog = len(raw), next
			for _, c := range changes {
				if err = f.syncEng.ApplyDelta(c); err != nil {
					break
				}
				st.logged += len(c)
			}
		}
	}
	if err != nil {
		log.Printf("sync: warning loading persisted engine state: %v", err)
		f.syncEng.SaveFailed()
	}
	st.seen = f.syncEng.Observed()
	if raw, err := f.meta.LoadSyncKV(syncSeenKVKey); err == nil {
		var seen hsync.VersionVector
		if json.Unmarshal(raw, &seen) == nil {
			st.seen, st.seenJSON = seen, string(raw)
		}
	}
}

// persistSyncStateLocked saves what has changed in the engine. It runs after everything that a user does.
func (f *FS) persistSyncStateLocked() {
	if f.syncEng == nil {
		return
	}
	st := &f.syncState
	version := f.syncEng.SaveVersion()
	if version == st.saved {
		return
	}
	raw, err := f.syncEng.MarshalDelta()
	if err == nil && raw != nil && st.logged+len(raw) <= max(syncLogMin, st.size) {
		if err = f.meta.AppendSyncState(syncEngineKVKey, st.nextLog, raw); err == nil {
			st.nextLog++
			st.logged += len(raw)
		}
	} else if err == nil {
		var size int
		if raw, size, err = f.syncEng.MarshalSnapshot(st.comp); err == nil {
			if err = f.meta.SaveSyncState(syncEngineKVKey, raw); err == nil {
				st.comp, st.size, st.logged, st.nextLog = len(raw), size, 0, 0
			}
		}
	}
	if err != nil {
		f.syncEng.SaveFailed()
		log.Printf("sync: save state warning: %v", err)
		return
	}
	st.saved = version
}

// flushSyncState runs before changes are published: this machine must not use their numbers again for
// others after a power cut.
func (f *FS) flushSyncState() error {
	f.syncMu.Lock()
	f.persistSyncStateLocked()
	f.syncMu.Unlock()
	if err := f.meta.Flush(); err != nil {
		return fmt.Errorf("sync: flush the metadata: %w", err)
	}
	return nil
}

// syncDeleteLocked records that a user has deleted something. What others have changed in it is not
// deleted if he cannot have seen that.
func (f *FS) syncDeleteLocked(ids ...string) {
	seen := f.syncState.seen.Clone()
	for id, version := range f.syncState.held {
		if seen[version.Device] >= version.Seq && f.syncEng.Inside(id, ids...) {
			seen[version.Device] = version.Seq - 1
		}
	}
	f.syncEng.KeepParents(ids...)
	f.syncEng.LocalDeleteSeen(seen, ids...)
}

// tellSyncLocked tells the engine about entries that it does not know: those of a drive that was used
// without sync before, and those that were imported from a backup.
func (f *FS) tellSyncLocked() error {
	st := &f.syncState
	if st.complete {
		return nil
	}
	entries, err := f.meta.SyncEntries()
	if err != nil {
		return err
	}
	objOf := map[int64]string{1: hsync.RootObjID}
	pathOf := map[int64]string{1: ""}
	told := make(map[string]bool) // packs
	n := 0
	theirs := f.syncEng.Project().ByPath
	for i := range entries {
		e := &entries[i]
		objOf[e.Ino] = e.ObjID
		pathOf[e.Ino] = pathOf[e.Parent] + "/" + e.Name
		known := f.syncEng.HasObj(e.ObjID)
		if known && !e.Untold() || e.State == meta.StateLocalDirty || e.State == meta.StateLocalOnly {
			continue
		}
		parent := objOf[e.Parent]
		same := func(content string) bool { // another machine has it as well: this is not a second one
			pe := theirs[pathOf[e.Ino]]
			if known || pe == nil || pe.Kind != e.Kind || pe.IsConflictCopy || pe.ContentHash != content {
				return false
			}
			err = f.meta.EndConflict(e.Ino, pe.ObjID, pe.HeadOpID.String())
			return true
		}
		switch e.Kind {
		case meta.KindDir:
			f.syncEng.LocalCreateDirWithID(e.ObjID, parent, e.Name, e.Mode)
		case meta.KindSymlink:
			if same(hsync.ContentFingerprint(meta.KindSymlink, 0, e.Target, nil)) {
				break
			}
			_, _, put := f.syncEng.LocalCreateSymlinkWithID(e.ObjID, parent, e.Name, e.Target, e.Mode, e.MtimeNS)
			err = f.meta.SetHeadRev(e.Ino, put.ID.String())
		case meta.KindFile:
			extents, xerr := f.meta.GetExtents(e.Ino)
			if xerr != nil {
				return xerr
			}
			exts := make([]hsync.ExtentRef, len(extents))
			for k, x := range extents {
				exts[k] = hsync.ExtentRef{FileOffset: x.FileOffset, Length: x.Length, BlobHash: x.Blob.Hash, BlobOffset: x.BlobOffset}
			}
			if same(hsync.ContentFingerprint(meta.KindFile, e.Size, "", exts)) {
				break
			}
			for _, x := range extents {
				if !told[x.Blob.PackID] {
					told[x.Blob.PackID] = true
					if err := f.tellSyncOfPackLocked(x.Blob.PackID); err != nil {
						return err
					}
				}
			}
			var put hsync.Op
			if known {
				put = f.syncEng.LocalPutContent(e.ObjID, f.syncEng.ActiveHeadIDs(e.ObjID), e.Mode, e.Size, e.MtimeNS, exts)
			} else {
				_, _, put = f.syncEng.LocalCreateAndPutFileWithID(e.ObjID, parent, e.Name, e.Mode, e.Size, e.MtimeNS, exts)
			}
			err = f.meta.SetHeadRev(e.Ino, put.ID.String())
		}
		if err != nil {
			return err
		}
		n++
	}
	if n > 0 {
		log.Printf("sync: %d entries of this drive are new to the other machines", n)
		f.persistSyncStateLocked()
	}
	st.complete = true
	return nil
}

func (f *FS) tellSyncOfPackLocked(id string) error {
	if f.syncEng.HasPack(id) {
		return nil
	}
	info, err := f.meta.GetPackGCInfo(id)
	if err != nil {
		return err
	}
	blobs, _, err := f.meta.GetPackBlobs(id)
	if err != nil {
		return err
	}
	f.syncEng.RegisterLocalPack(packRecord(info.Pack, blobs, f.syncEng.DeviceID()))
	return nil
}

func packRecord(pk meta.Pack, blobs []meta.Blob, device string) hsync.PackRecord {
	recs := make([]hsync.BlobRecord, len(blobs))
	for i, b := range blobs {
		recs[i] = hsync.BlobRecord{
			Hash: b.Hash, PackID: pk.PackID, RemoteID: pk.RemoteID, PackOffset: b.PackOffset, EncLen: b.EncLen, RawLen: b.RawLen, Flags: b.Flags,
		}
	}
	return hsync.PackRecord{
		PackID: pk.PackID, RemoteID: pk.RemoteID, Size: pk.Size, BlobCount: pk.BlobCount, CreatedNS: pk.CreatedNS, OriginDevice: device, Blobs: recs,
	}
}

// applySyncProjectionLocked brings the metadata in line with the engine. What users of this machine do is there
// already. Only how conflicts are shown can depend on it, which is not urgent.
func (f *FS) applySyncProjectionLocked(now bool) error {
	if f.syncEng == nil {
		return nil
	}
	st := &f.syncState
	tree := f.syncEng.TreeVersion()
	if f.syncEng.ForeignVersion() == st.applied && (tree == st.tree || !now && time.Since(st.when) < syncApplyGap) {
		return nil
	}
	proj, seen, foreign := f.syncEng.ProjectSeen()

	// Every pack once, unless some are gone: their blobs may be in others that were there before.
	live := f.syncEng.LivePacks()
	packs := make(map[string]bool, len(live))
	for _, pr := range live {
		packs[pr.PackID] = true
	}
	gone := false
	for id := range st.packs {
		gone = gone || !packs[id]
	}
	var packSpecs []meta.SyncPackSpec
	for _, pr := range live {
		if !gone && st.packs[pr.PackID] {
			continue
		}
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
		packSpecs = append(packSpecs, meta.SyncPackSpec{
			Pack:  meta.Pack{PackID: pr.PackID, RemoteID: pr.RemoteID, Size: pr.Size, BlobCount: pr.BlobCount, CreatedNS: pr.CreatedNS},
			Blobs: blobs,
		})
	}

	nodes := make([]meta.SyncNodeSpec, 0, len(proj.ByPath))
	for _, pe := range proj.ByPath {
		if pe.Path == "/" {
			continue
		}
		n := meta.SyncNodeSpec{
			Path: pe.Path, Name: pe.Name, Kind: pe.Kind, ObjID: pe.ObjID, MergedObjs: strings.Join(pe.MergedObjIDs, ","),
			Mode: pe.Mode, Size: pe.Size, MtimeNS: pe.MtimeNS, Target: pe.Target, ConflictKind: pe.ConflictKind,
		}
		if !pe.HeadOpID.IsZero() {
			n.HeadRev = pe.HeadOpID.String()
			if pe.ConflictKind == "content" {
				n.ConflictRev = n.HeadRev
			}
		}
		if pe.Kind == meta.KindSymlink {
			n.Size = int64(len(pe.Target))
		}
		n.Extents = make([]meta.Extent, len(pe.Extents))
		for i, e := range pe.Extents {
			n.Extents[i] = meta.Extent{FileOffset: e.FileOffset, Length: e.Length, BlobHash: e.BlobHash, BlobOffset: e.BlobOffset}
		}
		nodes = append(nodes, n)
	}

	did, err := f.meta.ApplySyncProjection(packSpecs, nodes, f.openWriterInosSnapshot(), f.syncEng.HasObj)
	if err != nil {
		st.applied = 0
		return err
	}
	st.packs, st.applied, st.tree, st.when = packs, foreign, tree, time.Now()
	if did.Incomplete {
		st.applied = 0
	}
	if did.Unknown {
		st.complete = false
	}
	st.seen, st.held = seen, nil
	for id, rev := range did.Held {
		if op, err := hsync.ParseOpID(rev); err == nil {
			if st.held == nil {
				st.held = make(map[string]hsync.OpID)
			}
			st.held[id] = op
		}
	}
	if did.Changed {
		f.invalidateAllCaches()
	}
	own := seen.Clone()
	delete(own, f.syncEng.DeviceID())
	if raw, err := json.Marshal(own); err == nil && string(raw) != st.seenJSON {
		if err := f.meta.SaveSyncKV(syncSeenKVKey, raw); err != nil {
			return err
		}
		st.seenJSON = string(raw)
	}
	return nil
}

// SyncPull gets what other machines have changed.
func (f *FS) SyncPull(ctx context.Context) (int, error) {
	rep, err := f.sync(ctx, false, nil)
	return rep.PulledOps, err
}

// SyncPush also tells them what has changed here.
func (f *FS) SyncPush(ctx context.Context) (int, error) {
	rep, err := f.sync(ctx, true, &hsync.PushOptions{})
	return rep.PushedOps, err
}

// SyncNow does both. With flushDirty, it uploads files that have just been written first.
func (f *FS) SyncNow(ctx context.Context, flushDirty bool) (*SyncReport, error) {
	if f.syncEng == nil {
		return nil, errors.New("multi-device sync is not enabled on this mount")
	}
	opt := hsync.PushOptions{}
	if flushDirty {
		if err := f.FlushAll(ctx); err != nil {
			return nil, fmt.Errorf("sync flush dirty: %w", err)
		}
	} else {
		opt.HeartbeatMinGap = 30 * time.Second // the maintenance loop calls this every few seconds
	}
	rep, err := f.sync(ctx, flushDirty, &opt)
	if err != nil {
		return nil, err
	}
	if flushDirty { // somebody wants to know
		st := f.syncEng.Stats()
		rep.Conflicts, rep.ActiveDevs = st.Conflicts, len(st.ActiveDevices)
	}
	return &rep, nil
}

func (f *FS) sync(ctx context.Context, now bool, push *hsync.PushOptions) (rep SyncReport, err error) {
	if f.syncEng == nil {
		return rep, errors.New("multi-device sync is not enabled on this mount")
	}
	f.syncRun.Lock()
	defer f.syncRun.Unlock()
	rep.DeviceID = f.syncEng.DeviceID()
	if err = f.separateNames(); err != nil {
		return rep, err
	}
	if rep.PulledOps, err = f.syncEng.Pull(ctx); err != nil {
		return rep, err
	}
	f.syncMu.Lock()
	err = f.tellSyncLocked()
	f.syncMu.Unlock()
	if err != nil {
		return rep, err
	}
	if push != nil {
		opt := *push
		opt.SkipPull, opt.BeforePublish = true, f.flushSyncState
		rep.PushedOps, err = f.syncEng.PushWith(ctx, f.repackMissingSyncBlobs, opt)
	}
	f.syncMu.Lock()
	defer f.syncMu.Unlock()
	if aerr := f.applySyncProjectionLocked(now); err == nil { // what has arrived is there even if nothing can be sent
		err = aerr
	}
	f.persistSyncStateLocked()
	return rep, err
}
