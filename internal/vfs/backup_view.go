package vfs

import (
	"context"
	"path"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/wspl/hollow/internal/meta"
	hsync "github.com/wspl/hollow/internal/sync"
)

const (
	// Virtual inode encoding for read-only /.backups/<snap-id>/... time-travel mounts.
	backupRootIno  int64 = 1 << 59
	backupBit      int64 = 1 << 58
	backupInoMask  int64 = (1 << 36) - 1
	maxCachedBView int   = 4
	backupListTTL        = 30 * time.Second
)

func isBackupIno(ino int64) bool {
	return ino == backupRootIno || (ino&backupBit) != 0
}

func encodeBackupIno(slot, nodeIdx int64) int64 {
	return backupBit | (slot << 36) | (nodeIdx & backupInoMask)
}

func decodeBackupIno(ino int64) (slot, nodeIdx int64) {
	return (ino &^ backupBit) >> 36, ino & backupInoMask
}

// IsReadOnlyIno reports whether ino belongs to a read-only virtual namespace (/.snapshots or /.backups).
func (f *FS) IsReadOnlyIno(ino int64) bool {
	return isSnapIno(ino) || isBackupIno(ino)
}

type backupViewNode struct {
	inode     meta.Inode
	parentIdx int64
	name      string
	exts      []meta.ExtentWithBlob
}

type hydratedBackupSnap struct {
	slot      int64
	snapID    string
	createdNS int64
	nodes     []backupViewNode // 1-indexed (index 0 unused; index 1 = snapshot root dir)
	children  map[int64]map[string]int64
	childList map[int64][]int64
	packBlobs map[string][]meta.Blob
	lastUsed  time.Time
}

type backupViewState struct {
	mu        sync.Mutex
	storeInit bool
	syncStore hsync.ObjectStore
	listAt    time.Time
	refs      []hsync.BackupSnapshotRef
	refByID   map[string]hsync.BackupSnapshotRef
	hasAny    bool

	nextSlot int64
	slotByID map[string]int64
	idBySlot map[int64]string
	hydrated map[int64]*hydratedBackupSnap
	loading  map[string]*backupLoadCall
}

type backupLoadCall struct {
	done chan struct{}
	snap *hydratedBackupSnap
	err  error
}

func newBackupViewState() *backupViewState {
	return &backupViewState{
		refByID:  make(map[string]hsync.BackupSnapshotRef),
		slotByID: make(map[string]int64),
		idBySlot: make(map[int64]string),
		hydrated: make(map[int64]*hydratedBackupSnap),
		loading:  make(map[string]*backupLoadCall),
	}
}

func (f *FS) backupSyncStore() hsync.ObjectStore {
	if f.syncEng != nil {
		return f.syncEng.Store()
	}
	bv := f.backupView
	bv.mu.Lock()
	defer bv.mu.Unlock()
	if !bv.storeInit {
		bv.storeInit = true
		if st, err := hsync.NewBackendObjectStore(f.backend); err == nil {
			bv.syncStore = st
		}
	}
	return bv.syncStore
}

func backupRefMtimeNS(ref hsync.BackupSnapshotRef) int64 {
	if !ref.ModTime.IsZero() {
		return ref.ModTime.UnixNano()
	}
	return time.Now().UnixNano()
}

// backupListRefs lists backup snapshot IDs in a single ListObjects call (0 snapshot GETs).
func (f *FS) backupListRefs(forceRefresh bool) ([]hsync.BackupSnapshotRef, error) {
	st := f.backupSyncStore()
	if st == nil {
		return nil, nil
	}
	bv := f.backupView
	bv.mu.Lock()
	if !forceRefresh && !bv.listAt.IsZero() && time.Since(bv.listAt) < backupListTTL {
		cp := make([]hsync.BackupSnapshotRef, len(bv.refs))
		copy(cp, bv.refs)
		bv.mu.Unlock()
		return cp, nil
	}
	bv.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	list, err := hsync.ListBackupSnapshotRefs(ctx, st)
	if err != nil {
		return nil, err
	}

	bv.mu.Lock()
	bv.refs = list
	bv.listAt = time.Now()
	bv.hasAny = len(list) > 0
	clear(bv.refByID)
	for _, r := range list {
		bv.refByID[r.ID] = r
		if _, ok := bv.slotByID[r.ID]; !ok {
			bv.nextSlot++
			bv.slotByID[r.ID] = bv.nextSlot
			bv.idBySlot[bv.nextSlot] = r.ID
		}
	}
	cp := make([]hsync.BackupSnapshotRef, len(list))
	copy(cp, list)
	bv.mu.Unlock()
	return cp, nil
}

func (f *FS) backupSlotForID(snapID string) (int64, hsync.BackupSnapshotRef, bool, error) {
	bv := f.backupView
	bv.mu.Lock()
	if ref, ok := bv.refByID[snapID]; ok && time.Since(bv.listAt) < backupListTTL {
		slot := bv.slotByID[snapID]
		bv.mu.Unlock()
		return slot, ref, true, nil
	}
	bv.mu.Unlock()

	if _, err := f.backupListRefs(true); err != nil {
		return 0, hsync.BackupSnapshotRef{}, false, err
	}
	bv.mu.Lock()
	defer bv.mu.Unlock()
	ref, ok := bv.refByID[snapID]
	if !ok {
		return 0, hsync.BackupSnapshotRef{}, false, nil
	}
	return bv.slotByID[snapID], ref, true, nil
}

func (f *FS) backupHydrateSlot(slot int64) (*hydratedBackupSnap, error) {
	bv := f.backupView
	bv.mu.Lock()
	if h, ok := bv.hydrated[slot]; ok {
		h.lastUsed = time.Now()
		bv.mu.Unlock()
		return h, nil
	}
	snapID, ok := bv.idBySlot[slot]
	if !ok {
		bv.mu.Unlock()
		return nil, meta.ErrNotFound
	}
	ref := bv.refByID[snapID]
	if call, inflight := bv.loading[snapID]; inflight {
		bv.mu.Unlock()
		<-call.done
		return call.snap, call.err
	}
	call := &backupLoadCall{done: make(chan struct{})}
	bv.loading[snapID] = call
	bv.mu.Unlock()

	st := f.backupSyncStore()
	if st == nil {
		call.err = meta.ErrNotFound
		bv.mu.Lock()
		delete(bv.loading, snapID)
		bv.mu.Unlock()
		close(call.done)
		return nil, meta.ErrNotFound
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	var (
		snap *hsync.BackupSnapshot
		err  error
	)
	if ref.RemoteID != "" {
		snap, err = hsync.GetBackupSnapshotByRemoteID(ctx, st, f.masterKey, ref.RemoteID)
	} else {
		snap, _, err = hsync.GetBackupSnapshot(ctx, st, f.masterKey, snapID)
	}
	cancel()

	var built *hydratedBackupSnap
	if err == nil {
		built = buildHydratedBackupSnap(slot, snap)
	}

	bv.mu.Lock()
	delete(bv.loading, snapID)
	if err == nil {
		for len(bv.hydrated) >= maxCachedBView {
			var oldestSlot int64
			var oldestTime time.Time
			for s, hs := range bv.hydrated {
				if oldestSlot == 0 || hs.lastUsed.Before(oldestTime) {
					oldestSlot = s
					oldestTime = hs.lastUsed
				}
			}
			if oldestSlot == 0 {
				break
			}
			delete(bv.hydrated, oldestSlot)
		}
		bv.hydrated[slot] = built
	}
	bv.mu.Unlock()

	call.snap = built
	call.err = err
	close(call.done)
	return built, err
}

func buildHydratedBackupSnap(slot int64, snap *hsync.BackupSnapshot) *hydratedBackupSnap {
	h := &hydratedBackupSnap{
		slot:      slot,
		snapID:    snap.ID,
		createdNS: snap.CreatedNS,
		nodes:     make([]backupViewNode, 2, len(snap.Entries)+2),
		children:  make(map[int64]map[string]int64),
		childList: make(map[int64][]int64),
		packBlobs: make(map[string][]meta.Blob),
		lastUsed:  time.Now(),
	}
	h.nodes[1] = backupViewNode{
		inode: meta.Inode{
			Ino:     encodeBackupIno(slot, 1),
			Kind:    meta.KindDir,
			Mode:    0o555,
			MtimeNS: snap.CreatedNS,
			CtimeNS: snap.CreatedNS,
			State:   meta.StateCloudOnly,
		},
		parentIdx: 0,
		name:      snap.ID,
	}

	dirByRel := map[string]int64{"": 1}
	addChild := func(parentIdx int64, name string, childIdx int64) {
		m := h.children[parentIdx]
		if m == nil {
			m = make(map[string]int64)
			h.children[parentIdx] = m
		}
		m[name] = childIdx
	}

	ensureDir := func(relDir string) int64 {
		relDir = strings.Trim(relDir, "/")
		if idx, ok := dirByRel[relDir]; ok {
			return idx
		}
		parts := strings.Split(relDir, "/")
		curRel := ""
		parentIdx := int64(1)
		for _, p := range parts {
			if p == "" {
				continue
			}
			if curRel == "" {
				curRel = p
			} else {
				curRel += "/" + p
			}
			if idx, ok := dirByRel[curRel]; ok {
				parentIdx = idx
				continue
			}
			idx := int64(len(h.nodes))
			h.nodes = append(h.nodes, backupViewNode{
				inode: meta.Inode{
					Ino:     encodeBackupIno(slot, idx),
					Kind:    meta.KindDir,
					Mode:    0o555,
					MtimeNS: snap.CreatedNS,
					CtimeNS: snap.CreatedNS,
					State:   meta.StateCloudOnly,
				},
				parentIdx: parentIdx,
				name:      p,
			})
			addChild(parentIdx, p, idx)
			dirByRel[curRel] = idx
			parentIdx = idx
		}
		return parentIdx
	}

	partly := make(map[string]bool)
	for i := range snap.Entries {
		for _, ex := range snap.Entries[i].Extents {
			if br, ok := snap.Blobs[ex.BlobHash]; ok && br.RawLen != ex.Length {
				partly[ex.BlobHash] = true
			}
		}
	}

	// Build packBlobs index (sorted by PackOffset) for cross-machine 2-GET thumbnail prefetch inside /.backups/.
	for _, br := range snap.Blobs {
		if br.PackID == "" {
			continue
		}
		h.packBlobs[br.PackID] = append(h.packBlobs[br.PackID], meta.Blob{
			Hash:       br.Hash,
			PackID:     br.PackID,
			RemoteID:   br.RemoteID,
			PackOffset: br.PackOffset,
			EncLen:     br.EncLen,
			RawLen:     br.RawLen,
			Flags:      br.Flags,
			PartlyUsed: partly[br.Hash],
		})
	}
	for pid := range h.packBlobs {
		bl := h.packBlobs[pid]
		sort.Slice(bl, func(i, j int) bool {
			if bl[i].PackOffset != bl[j].PackOffset {
				return bl[i].PackOffset < bl[j].PackOffset
			}
			return bl[i].Hash < bl[j].Hash
		})
	}

	for _, ent := range snap.Entries {
		rel := strings.Trim(path.Clean("/"+ent.RelPath), "/")
		if rel == "" || rel == "." {
			continue
		}
		if ent.Kind == meta.KindDir {
			idx := ensureDir(rel)
			if ent.Mode != 0 {
				h.nodes[idx].inode.Mode = (ent.Mode & 0o555) | 0o500
			}
			if ent.MtimeNS > 0 {
				h.nodes[idx].inode.MtimeNS = ent.MtimeNS
				h.nodes[idx].inode.CtimeNS = ent.MtimeNS
			}
		}
	}

	for _, ent := range snap.Entries {
		if ent.Kind == meta.KindDir {
			continue
		}
		rel := strings.Trim(path.Clean("/"+ent.RelPath), "/")
		if rel == "" || rel == "." {
			continue
		}
		parentRel := path.Dir(rel)
		if parentRel == "." || parentRel == "/" {
			parentRel = ""
		}
		parentIdx := ensureDir(parentRel)
		name := path.Base(rel)

		mode := ent.Mode
		if mode == 0 {
			mode = 0o444
		}
		mode &= ^uint32(0o222)
		size := ent.Size
		if ent.Kind == meta.KindSymlink {
			mode = 0o777
			if size == 0 {
				size = int64(len(ent.Target))
			}
		}

		var exts []meta.ExtentWithBlob
		if ent.Kind == meta.KindFile && len(ent.Extents) > 0 {
			exts = make([]meta.ExtentWithBlob, 0, len(ent.Extents))
			for _, ex := range ent.Extents {
				br, ok := snap.Blobs[ex.BlobHash]
				if !ok {
					continue
				}
				exts = append(exts, meta.ExtentWithBlob{
					FileOffset: ex.FileOffset,
					Length:     ex.Length,
					BlobOffset: ex.BlobOffset,
					Blob: meta.Blob{
						Hash:       br.Hash,
						PackID:     br.PackID,
						RemoteID:   br.RemoteID,
						PackOffset: br.PackOffset,
						EncLen:     br.EncLen,
						RawLen:     br.RawLen,
						Flags:      br.Flags,
						PartlyUsed: partly[br.Hash],
					},
				})
			}
			sort.Slice(exts, func(i, j int) bool { return exts[i].FileOffset < exts[j].FileOffset })
		}

		mt := ent.MtimeNS
		if mt == 0 {
			mt = snap.CreatedNS
		}
		idx := int64(len(h.nodes))
		h.nodes = append(h.nodes, backupViewNode{
			inode: meta.Inode{
				Ino:     encodeBackupIno(slot, idx),
				Kind:    ent.Kind,
				Mode:    mode,
				Size:    size,
				MtimeNS: mt,
				CtimeNS: mt,
				State:   meta.StateCloudOnly,
				Target:  ent.Target,
			},
			parentIdx: parentIdx,
			name:      name,
			exts:      exts,
		})
		addChild(parentIdx, name, idx)
	}

	for pid, cmap := range h.children {
		names := make([]string, 0, len(cmap))
		for nm := range cmap {
			names = append(names, nm)
		}
		sort.Strings(names)
		ids := make([]int64, len(names))
		for i, nm := range names {
			ids[i] = cmap[nm]
		}
		h.childList[pid] = ids
	}

	return h
}

func (f *FS) backupPackBlobs(packID string) ([]meta.Blob, bool) {
	bv := f.backupView
	if bv == nil {
		return nil, false
	}
	bv.mu.Lock()
	defer bv.mu.Unlock()
	for _, h := range bv.hydrated {
		if blobs, ok := h.packBlobs[packID]; ok && len(blobs) > 0 {
			return blobs, true
		}
	}
	return nil, false
}

func (f *FS) backupGetAttr(ino int64) (*meta.Inode, error) {
	if ino == backupRootIno {
		now := time.Now().UnixNano()
		return &meta.Inode{Ino: backupRootIno, Kind: meta.KindDir, Mode: 0o555, MtimeNS: now, CtimeNS: now, State: meta.StateCloudOnly}, nil
	}
	slot, nodeIdx := decodeBackupIno(ino)
	if nodeIdx == 1 {
		bv := f.backupView
		bv.mu.Lock()
		if h, ok := bv.hydrated[slot]; ok {
			mt := h.createdNS
			bv.mu.Unlock()
			return &meta.Inode{
				Ino:     ino,
				Kind:    meta.KindDir,
				Mode:    0o555,
				MtimeNS: mt,
				CtimeNS: mt,
				State:   meta.StateCloudOnly,
			}, nil
		}
		if snapID, ok := bv.idBySlot[slot]; ok {
			if ref, has := bv.refByID[snapID]; has {
				mt := backupRefMtimeNS(ref)
				bv.mu.Unlock()
				return &meta.Inode{
					Ino:     ino,
					Kind:    meta.KindDir,
					Mode:    0o555,
					MtimeNS: mt,
					CtimeNS: mt,
					State:   meta.StateCloudOnly,
				}, nil
			}
		}
		bv.mu.Unlock()
	}
	h, err := f.backupHydrateSlot(slot)
	if err != nil {
		return nil, err
	}
	if nodeIdx <= 0 || int(nodeIdx) >= len(h.nodes) {
		return nil, meta.ErrNotFound
	}
	cp := h.nodes[nodeIdx].inode
	return &cp, nil
}

func (f *FS) backupLookup(parentIno int64, name string) (*meta.Inode, error) {
	if parentIno == backupRootIno {
		slot, ref, found, err := f.backupSlotForID(name)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, meta.ErrNotFound
		}
		mt := backupRefMtimeNS(ref)
		return &meta.Inode{
			Ino:     encodeBackupIno(slot, 1),
			Kind:    meta.KindDir,
			Mode:    0o555,
			MtimeNS: mt,
			CtimeNS: mt,
			State:   meta.StateCloudOnly,
		}, nil
	}
	slot, parentIdx := decodeBackupIno(parentIno)
	h, err := f.backupHydrateSlot(slot)
	if err != nil {
		return nil, err
	}
	cmap := h.children[parentIdx]
	if cmap == nil {
		return nil, meta.ErrNotFound
	}
	childIdx, ok := cmap[name]
	if !ok {
		return nil, meta.ErrNotFound
	}
	cp := h.nodes[childIdx].inode
	return &cp, nil
}

func (f *FS) backupReadDir(parentIno int64) ([]meta.DirEntry, error) {
	if parentIno == backupRootIno {
		refs, err := f.backupListRefs(false)
		if err != nil {
			return nil, err
		}
		bv := f.backupView
		bv.mu.Lock()
		out := make([]meta.DirEntry, 0, len(refs))
		for _, r := range refs {
			slot := bv.slotByID[r.ID]
			mt := backupRefMtimeNS(r)
			out = append(out, meta.DirEntry{
				Name: r.ID,
				Inode: meta.Inode{
					Ino:     encodeBackupIno(slot, 1),
					Kind:    meta.KindDir,
					Mode:    0o555,
					MtimeNS: mt,
					CtimeNS: mt,
					State:   meta.StateCloudOnly,
				},
			})
		}
		bv.mu.Unlock()
		return out, nil
	}
	slot, parentIdx := decodeBackupIno(parentIno)
	h, err := f.backupHydrateSlot(slot)
	if err != nil {
		return nil, err
	}
	ids := h.childList[parentIdx]
	out := make([]meta.DirEntry, 0, len(ids))
	for _, cid := range ids {
		nd := h.nodes[cid]
		out = append(out, meta.DirEntry{
			Name:  nd.name,
			Inode: nd.inode,
		})
	}
	return out, nil
}

func (f *FS) backupLookupPath(relPath string) (*meta.Inode, error) {
	clean := path.Clean("/" + relPath)
	trimmed := strings.TrimPrefix(clean, "/.backups")
	if trimmed == "" || trimmed == "/" {
		return f.backupGetAttr(backupRootIno)
	}
	parts := strings.Split(strings.TrimPrefix(trimmed, "/"), "/")
	cur := backupRootIno
	var node *meta.Inode
	var err error
	for _, p := range parts {
		if p == "" {
			continue
		}
		node, err = f.backupLookup(cur, p)
		if err != nil {
			return nil, err
		}
		cur = node.Ino
	}
	return node, nil
}

func (f *FS) backupGetExtents(ino int64) (exts []meta.ExtentWithBlob, parentIno int64, size int64, err error) {
	slot, nodeIdx := decodeBackupIno(ino)
	h, err := f.backupHydrateSlot(slot)
	if err != nil {
		return nil, 0, 0, err
	}
	if nodeIdx <= 0 || int(nodeIdx) >= len(h.nodes) {
		return nil, 0, 0, meta.ErrNotFound
	}
	nd := &h.nodes[nodeIdx]
	if nd.parentIdx > 0 {
		parentIno = encodeBackupIno(slot, nd.parentIdx)
	}
	return nd.exts, parentIno, nd.inode.Size, nil
}

func (f *FS) backupHasCachedSnapshots() bool {
	if f.backupView == nil {
		return false
	}
	f.backupView.mu.Lock()
	has := f.backupView.hasAny
	f.backupView.mu.Unlock()
	return has
}
