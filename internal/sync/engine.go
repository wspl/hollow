package hsync

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/wspl/hollow/internal/meta"
)

// CloudObject describes a metadata object stored under a prefix (journals/, checkpoints/, devices/).
type CloudObject struct {
	Path     string
	RemoteID string
	Size     int64
	ModTime  time.Time
}

// ObjectStore is the minimal serverless object-store interface required by the Sync Engine.
// Any dumb object store (Google Drive, S3, R2, LocalDir) satisfies this without server-side locks.
type ObjectStore interface {
	PutObject(ctx context.Context, objPath string, data []byte) (remoteID string, err error)
	ListObjects(ctx context.Context, prefix string) ([]CloudObject, error)
	GetObject(ctx context.Context, remoteID string) ([]byte, error)
	TrashObject(ctx context.Context, remoteID string) error
	DeleteObject(ctx context.Context, remoteID string) error
}

// ChangeFeed is an optional fast incremental polling interface (implemented by Google Drive changes.list).
type ChangeFeed interface {
	PollChanges(ctx context.Context, pageToken string) (newToken string, objs []CloudObject, fullReset bool, err error)
}

// RepackMissingBlobFn is invoked during Pre-Push Audit if an offline device's outbox references
// a blob whose only pack was remotely tombstoned/GC'd while the device was partitioned.
// It uploads the blob into a fresh immutable pack and returns the new PackRecord.
type RepackMissingBlobFn func(ctx context.Context, missingHashes []string) (*PackRecord, error)

// EngineConfig configures multi-device sync, offline dedup guardrails, and safe GC horizons.
type EngineConfig struct {
	DeviceID        string
	Hostname        string
	OS              string
	MasterKey       [32]byte
	NowFn           func() time.Time
	DeviceActiveTTL time.Duration // devices unseen longer than this do not block GC (default 14d)
	PackGrace       time.Duration // minimum pack age before multi-device GC can tombstone it (default 24h)
	TombstoneGrace  time.Duration // minimum time after PackTombstone before physical delete (default 24h)
	DedupLeaseTTL   time.Duration // offline duration after which local packer stops deduping against remote packs (default 12h)
	ProjOptions     ProjectionOptions

	HeartbeatInterval time.Duration // liveness refresh while nothing changes (default 1h, at most DeviceActiveTTL/4)
	HeartbeatKeep     int           // newest heartbeat objects kept per device (default 2)
}

func (c *EngineConfig) fillDefaults() {
	if c.NowFn == nil {
		c.NowFn = time.Now
	}
	if c.DeviceActiveTTL <= 0 {
		c.DeviceActiveTTL = 14 * 24 * time.Hour
	}
	if c.PackGrace <= 0 {
		c.PackGrace = 24 * time.Hour
	}
	if c.TombstoneGrace <= 0 {
		c.TombstoneGrace = 24 * time.Hour
	}
	if c.DedupLeaseTTL <= 0 {
		c.DedupLeaseTTL = 12 * time.Hour
	}
	if c.HeartbeatInterval <= 0 {
		c.HeartbeatInterval = defaultHeartbeatInterval
	}
	c.HeartbeatInterval = min(c.HeartbeatInterval, c.DeviceActiveTTL/4)
	if c.HeartbeatKeep <= 0 {
		c.HeartbeatKeep = defaultHeartbeatKeep
	}
}

// Engine manages one device's serverless CRDT sync state, outbox, pack catalog, and multi-device GC safety.
type Engine struct {
	mu    sync.Mutex
	cfg   EngineConfig
	store ObjectStore
	clock *Clock

	State *CRDTState

	// Local sequence counters
	nextOpSeq    uint64
	nextBatchSeq uint64
	nextHBSeq    uint64

	// Outbox (committed local packs & CRDT ops waiting to be pushed to cloud journals)
	pendingPacks map[string]PackRecord
	pendingOps   []Op

	// Known pack & multi-location blob catalog (handles identical blobs uploaded concurrently by 2 devices!)
	packs            map[string]PackRecord
	blobLocs         map[string][]BlobRecord // blobHash -> all known pack locations
	hardDeletedPacks map[string]bool         // packs physically deleted from cloud (excluded from re-GC)

	// Remote observation state
	appliedObjects  map[string]bool   // remote object paths already applied (idempotent)
	coveredJournals map[string]uint64 // deviceID -> max contiguous BatchSeq absorbed via Checkpoint
	devices         map[string]DeviceHeartbeat
	ownHeartbeats   []heartbeatRef // published by this device and not deleted yet, oldest first
	heartbeatRetry  map[string]heartbeatRetry
	changeToken     string
	lastPullAt      time.Time
	polled          *remoteNews // found by Poll for the next Pull
	polledAt        time.Time
	stableHLC       HLC
	checkpointVV    VersionVector // what the newest known checkpoint covers

	// dirty counts changes to persisted fields outside State. SaveVersion adds State.version.
	dirty     uint64
	packEpoch uint64 // counts packs that came or went
	foreign   uint64 // counts what other devices have changed, see ForeignVersion
	unsaved   unsaved
	projCache map[ProjectionOptions]*Projection
	projVer   uint64
	gcNeeds   gcNeeds
}

func NewEngine(cfg EngineConfig, st ObjectStore) *Engine {
	cfg.fillDefaults()
	return &Engine{
		cfg:            cfg,
		store:          st,
		clock:          NewClock(cfg.DeviceID, cfg.NowFn),
		State:          NewCRDTState(),
		pendingPacks:   make(map[string]PackRecord),
		packs:            make(map[string]PackRecord),
		blobLocs:         make(map[string][]BlobRecord),
		hardDeletedPacks: make(map[string]bool),
		appliedObjects:   make(map[string]bool),
		coveredJournals:  make(map[string]uint64),
		devices:          make(map[string]DeviceHeartbeat),
		heartbeatRetry:   make(map[string]heartbeatRetry),
		unsaved:          unsaved{full: true},
	}
}

// applyLocked applies an operation, wherever it comes from. It returns false if it was known.
func (e *Engine) applyLocked(op Op) bool {
	if !e.State.Apply(op) {
		return false
	}
	if op.ID.Device != e.cfg.DeviceID {
		e.foreign++
	}
	if !e.unsaved.full {
		e.unsaved.ops = append(e.unsaved.ops, op)
	}
	return true
}

func (e *Engine) DeviceID() string { return e.cfg.DeviceID }

func (e *Engine) Store() ObjectStore { return e.store }

// ActiveHeadIDs returns all current non-superseded, non-dropped revision OpIDs for objID.
func (e *Engine) ActiveHeadIDs(objID string) []OpID {
	e.mu.Lock()
	defer e.mu.Unlock()
	heads := e.State.ActiveHeads(objID)
	out := make([]OpID, len(heads))
	for i, h := range heads {
		out[i] = h.OpID
	}
	return out
}

func (e *Engine) nextOpIDLocked() OpID {
	e.nextOpSeq++
	return OpID{Device: e.cfg.DeviceID, Seq: e.nextOpSeq}
}

// RegisterLocalPack records a freshly uploaded immutable .hpk pack (Data-Before-Journal invariant).
// Must be called ONLY AFTER backend PutPack has succeeded.
func (e *Engine) RegisterLocalPack(pr PackRecord) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if pr.OriginDevice == "" {
		pr.OriginDevice = e.cfg.DeviceID
	}
	e.indexPackLocked(pr)
	e.pendingPacks[pr.PackID] = pr
	e.unsaved.note(&e.unsaved.pending, pr.PackID)
	e.dirty++
}

func (e *Engine) indexPackLocked(pr PackRecord) {
	if e.hardDeletedPacks[pr.PackID] {
		return
	}
	if _, known := e.packs[pr.PackID]; !known {
		e.dirty++
		e.packEpoch++
		if pr.OriginDevice != e.cfg.DeviceID {
			e.foreign++
		}
	}
	e.unsaved.note(&e.unsaved.packs, pr.PackID)
	e.packs[pr.PackID] = pr
	for _, b := range pr.Blobs {
		if b.PackID == "" {
			b.PackID = pr.PackID
		}
		if b.RemoteID == "" {
			b.RemoteID = pr.RemoteID
		}
		locs := e.blobLocs[b.Hash]
		found := false
		for _, existing := range locs {
			if existing.PackID == b.PackID && existing.PackOffset == b.PackOffset {
				found = true
				break
			}
		}
		if !found {
			e.blobLocs[b.Hash] = append(locs, b)
		}
	}
}

// RecordLocalOp stamps a new local op with HLC + OpID, applies it locally to CRDTState,
// and appends it to the sync outbox.
func (e *Engine) RecordLocalOp(op Op) Op {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.recordLocalOpLocked(op)
}

func (e *Engine) recordLocalOpLocked(op Op) Op {
	op.ID = e.nextOpIDLocked()
	op.HLC = e.clock.Tick()
	if op.Type == OpMove && op.ParentObjID == TrashObjID && op.CausalVV == nil {
		op.CausalVV = e.State.VV.Clone()
	}
	if op.Type == OpPackTombstone && op.CausalVV == nil {
		op.CausalVV = e.State.VV.Clone()
	}
	e.applyLocked(op)
	e.pendingOps = append(e.pendingOps, op)
	return op
}

// LocalCreateDir creates a new directory under parentObjID.
func (e *Engine) LocalCreateDir(parentObjID, name string, mode uint32) (objID string, op Op) {
	return e.LocalCreateDirWithID(NewObjID(), parentObjID, name, mode)
}

// LocalCreateDirWithID creates a directory using a caller-assigned ObjID.
func (e *Engine) LocalCreateDirWithID(objID, parentObjID, name string, mode uint32) (string, Op) {
	if mode == 0 {
		mode = 0o755
	}
	if objID == "" {
		objID = NewObjID()
	}
	op := e.RecordLocalOp(Op{
		Type:        OpMove,
		ObjID:       objID,
		ParentObjID: parentObjID,
		Name:        name,
		Kind:        meta.KindDir,
		Mode:        mode,
	})
	return objID, op
}

// LocalCreateSymlinkWithID creates a symlink using a caller-assigned ObjID.
func (e *Engine) LocalCreateSymlinkWithID(objID, parentObjID, name, target string, mode uint32, mtimeNS int64) (string, Op, Op) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if mode == 0 {
		mode = 0o777
	}
	if objID == "" {
		objID = NewObjID()
	}
	moveOp := e.recordLocalOpLocked(Op{
		Type:        OpMove,
		ObjID:       objID,
		ParentObjID: parentObjID,
		Name:        name,
		Kind:        meta.KindSymlink,
		Mode:        mode,
		Target:      target,
	})
	putOp := e.recordLocalOpLocked(Op{
		Type:        OpPutContent,
		ObjID:       objID,
		Kind:        meta.KindSymlink,
		Mode:        mode,
		MtimeNS:     mtimeNS,
		Target:      target,
		ContentHash: ContentFingerprint(meta.KindSymlink, 0, target, nil),
	})
	return objID, moveOp, putOp
}

// LocalCreateAndPutFile atomically records a new file's Move + PutContent (after its blobs are packed).
func (e *Engine) LocalCreateAndPutFile(parentObjID, name string, mode uint32, size, mtimeNS int64, extents []ExtentRef) (objID string, moveOp, putOp Op) {
	return e.LocalCreateAndPutFileWithID(NewObjID(), parentObjID, name, mode, size, mtimeNS, extents)
}

// LocalCreateAndPutFileWithID atomically records a new file's Move + PutContent with a caller-assigned ObjID.
func (e *Engine) LocalCreateAndPutFileWithID(objID, parentObjID, name string, mode uint32, size, mtimeNS int64, extents []ExtentRef) (string, Op, Op) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if mode == 0 {
		mode = 0o644
	}
	if objID == "" {
		objID = NewObjID()
	}
	moveOp := e.recordLocalOpLocked(Op{
		Type:        OpMove,
		ObjID:       objID,
		ParentObjID: parentObjID,
		Name:        name,
		Kind:        meta.KindFile,
		Mode:        mode,
	})
	putOp := e.recordLocalOpLocked(Op{
		Type:        OpPutContent,
		ObjID:       objID,
		Kind:        meta.KindFile,
		Mode:        mode,
		Size:        size,
		MtimeNS:     mtimeNS,
		ContentHash: ContentFingerprint(meta.KindFile, size, "", extents),
		Extents:     extents,
	})
	return objID, moveOp, putOp
}

// HasObj returns true if objID is already present in the CRDT node table.
func (e *Engine) HasObj(objID string) bool {
	e.mu.Lock()
	_, ok := e.State.Nodes[objID]
	e.mu.Unlock()
	return ok
}

// replaceLocked prepares an edit of the versions parents of a file, or of the newest one if that is nil, and
// returns the versions that it replaces. All others stay, as conflict copies. But several machines can have
// written the same: in this object, or in twins, which are the other objects of this file. It is shown only
// once, so nobody would expect to see it again next to what he has made of it.
func (e *Engine) replaceLocked(objID string, parents []OpID, twins []string) []OpID {
	heads := e.State.heads(objID)
	var old []string
	if parents == nil {
		if len(heads) > 0 {
			parents = []OpID{heads[0].OpID}
		} else {
			old = append(old, e.State.Nodes[objID].emptyContent())
		}
	}
	for _, p := range parents {
		if rev, ok := e.State.Revs[objID][p]; ok {
			old = append(old, rev.ContentHash)
		}
	}
	for _, h := range heads {
		if slices.Contains(old, h.ContentHash) && !slices.Contains(parents, h.OpID) {
			parents = append(slices.Clip(parents), h.OpID)
		}
	}
	e.dropFromTwinsLocked(objID, twins, old)
	return parents
}

// dropFromTwinsLocked is for contents of a file that are gone from objID. It takes them out of the other
// objects of that file, and deletes those that have nothing else.
//
// Two machines never delete the object that the other one keeps: whoever deletes one has just moved or
// written the one that he keeps, and that wins over deletions that do not know of it.
func (e *Engine) dropFromTwinsLocked(objID string, twins, contents []string) {
	for _, id := range e.twinsLocked(objID, twins) {
		if e.onlyHasLocked(id, contents) {
			e.recordLocalOpLocked(Op{Type: OpMove, ObjID: id, ParentObjID: TrashObjID, CausalVV: e.State.VV.Clone()})
			continue
		}
		for _, h := range e.State.heads(id) {
			if slices.Contains(contents, h.ContentHash) {
				e.recordLocalOpLocked(Op{Type: OpResolveConflict, ObjID: id, DropRev: h.OpID})
			}
		}
	}
}

// twinsLocked returns those of twins that are still in the same place as objID. The list can be older than
// what is known now: somebody may have moved one of them elsewhere, and then it is a file of its own.
func (e *Engine) twinsLocked(objID string, twins []string) (out []string) {
	for _, id := range twins {
		if n, ok := e.State.Nodes[id]; ok && id != objID && n.Kind != meta.KindDir && n.ParentObjID != TrashObjID && e.State.samePlace(id, objID) {
			out = append(out, id)
		}
	}
	return out
}

// onlyHasLocked reports whether a file has no other contents than these.
func (e *Engine) onlyHasLocked(id string, contents []string) bool {
	return !slices.ContainsFunc(e.State.contents(id), func(c string) bool { return !slices.Contains(contents, c) })
}

// LocalPutContent records a new revision on an existing file ObjID descending from explicit baseParents.
// Using explicit baseParents (the head(s) observed when editing began) guarantees that a concurrent
// remote edit arriving while a local WriteHandle is open is NEVER silently overwritten! twins are the
// objects of the file if it has several, see ProjectedEntry.MergedObjIDs.
func (e *Engine) LocalPutContent(objID string, baseParents []OpID, mode uint32, size, mtimeNS int64, extents []ExtentRef, twins ...string) Op {
	e.mu.Lock()
	defer e.mu.Unlock()
	baseParents = e.replaceLocked(objID, baseParents, twins)
	return e.recordLocalOpLocked(Op{
		Type:        OpPutContent,
		ObjID:       objID,
		Parents:     baseParents,
		Kind:        meta.KindFile,
		Mode:        mode,
		Size:        size,
		MtimeNS:     mtimeNS,
		ContentHash: ContentFingerprint(meta.KindFile, size, "", extents),
		Extents:     extents,
	})
}

// LocalPutSymlink is LocalPutContent for the target of a symlink.
func (e *Engine) LocalPutSymlink(objID string, baseParents []OpID, target string, mode uint32, mtimeNS int64, twins ...string) Op {
	e.mu.Lock()
	defer e.mu.Unlock()
	if mode == 0 {
		mode = 0o777
	}
	baseParents = e.replaceLocked(objID, baseParents, twins)
	return e.recordLocalOpLocked(Op{
		Type:        OpPutContent,
		ObjID:       objID,
		Parents:     baseParents,
		Kind:        meta.KindSymlink,
		Mode:        mode,
		MtimeNS:     mtimeNS,
		Target:      target,
		ContentHash: ContentFingerprint(meta.KindSymlink, 0, target, nil),
	})
}

// LocalChmod records an HLC-ordered attribute update. For twins, see LocalPutContent. They stay, because new
// permissions do not save a file that somebody else deletes, see dropFromTwinsLocked.
func (e *Engine) LocalChmod(objID string, mode uint32, mtimeNS int64, twins ...string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, id := range append([]string{objID}, e.twinsLocked(objID, twins)...) {
		e.recordLocalOpLocked(Op{Type: OpChmod, ObjID: id, Mode: mode, MtimeNS: mtimeNS})
	}
}

// LivePacks returns all currently known non-tombstoned PackRecords (for SQLite synchronization).
func (e *Engine) LivePacks() []PackRecord {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]PackRecord, 0, len(e.packs))
	for pid, pr := range e.packs {
		if _, tomb := e.State.PackTombstones[pid]; tomb {
			continue
		}
		out = append(out, pr)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].PackID < out[j].PackID })
	return out
}

// KnownPacks returns all known PackRecords (both live and tombstoned-awaiting-Phase-2-delete)
// that have not yet been physically deleted from cloud storage.
func (e *Engine) KnownPacks() []PackRecord {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]PackRecord, 0, len(e.packs))
	for pid, pr := range e.packs {
		if e.hardDeletedPacks[pid] {
			continue
		}
		out = append(out, pr)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].PackID < out[j].PackID })
	return out
}

// PendingPacksBefore returns the packs that are not published yet and were made before a time.
func (e *Engine) PendingPacksBefore(ns int64) (out []PackRecord) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, p := range e.pendingPacks {
		if p.CreatedNS < ns {
			out = append(out, p)
		}
	}
	return out
}

// PullNow is Pull, but does not make do with what a poll has found a moment ago.
func (e *Engine) PullNow(ctx context.Context) (int, error) {
	e.mu.Lock()
	e.polled = nil
	e.mu.Unlock()
	return e.Pull(ctx)
}

// HasPack reports whether the pack is known, or was removed.
func (e *Engine) HasPack(id string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	_, ok := e.packs[id]
	return ok || e.hardDeletedPacks[id]
}

// AnyTombstoned reports whether a gc has removed one of packs, or is about to.
func (e *Engine) AnyTombstoned(packs map[string]bool) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	for id := range packs {
		if _, ok := e.State.PackTombstones[id]; ok || e.hardDeletedPacks[id] {
			return true
		}
	}
	return false
}

// MarkPackHardDeleted records that packID has been physically deleted from cloud storage.
func (e *Engine) MarkPackHardDeleted(packID string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.unsaved.note(&e.unsaved.deleted, packID)
	e.forgetPackLocked(packID)
}

func (e *Engine) forgetPackLocked(packID string) {
	e.hardDeletedPacks[packID] = true
	delete(e.pendingPacks, packID)
	e.checkpointVV = nil // the next checkpoint should no longer list this pack
	e.dirty++
	e.packEpoch++
	if pr, ok := e.packs[packID]; ok {
		for _, b := range pr.Blobs {
			locs := e.blobLocs[b.Hash]
			kept := locs[:0]
			for _, l := range locs {
				if l.PackID != packID {
					kept = append(kept, l)
				}
			}
			if len(kept) == 0 {
				delete(e.blobLocs, b.Hash)
			} else {
				e.blobLocs[b.Hash] = kept
			}
		}
		delete(e.packs, packID)
	}
}

// EngineStats summarizes live sync status for CLI/UDS reporting.
type EngineStats struct {
	DeviceID       string            `json:"device_id"`
	PendingOps     int               `json:"pending_ops"`
	PendingPacks   int               `json:"pending_packs"`
	KnownPacks     int               `json:"known_packs"`
	TombstonedPack int               `json:"tombstoned_packs"`
	BatchSeq       uint64            `json:"batch_seq"`
	OpSeq          uint64            `json:"op_seq"`
	LastPullAtNS   int64             `json:"last_pull_at_ns"`
	ActiveDevices  []DeviceHeartbeat `json:"active_devices"`
	Conflicts      int               `json:"conflicts"`
}

func (e *Engine) Stats() EngineStats {
	e.mu.Lock()
	defer e.mu.Unlock()
	proj := e.projectLocked(e.cfg.ProjOptions)
	var lp int64
	if !e.lastPullAt.IsZero() {
		lp = e.lastPullAt.UnixNano()
	}
	return EngineStats{
		DeviceID:       e.cfg.DeviceID,
		PendingOps:     len(e.pendingOps),
		PendingPacks:   len(e.pendingPacks),
		KnownPacks:     len(e.packs),
		TombstonedPack: len(e.State.PackTombstones),
		BatchSeq:       e.nextBatchSeq,
		OpSeq:          e.nextOpSeq,
		LastPullAtNS:   lp,
		ActiveDevices:  e.activeDevicesLocked(),
		Conflicts:      len(proj.Conflicts),
	}
}

type engineSnapshot struct {
	Version        uint32                    `json:"v"`
	DeviceID       string                    `json:"dev"`
	NextOpSeq      uint64                    `json:"next_op"`
	NextBatchSeq   uint64                    `json:"next_batch"`
	NextHBSeq      uint64                    `json:"next_hb"`
	ClockLast      HLC                       `json:"clock_last"`
	VV             VersionVector             `json:"vv"`
	MoveOps        []Op                      `json:"move_ops"`
	Revs           map[string][]FileRevision `json:"revs"`
	DroppedRevs    map[string][]OpID         `json:"dropped_revs,omitempty"`
	Attrs          map[string]attrLWW        `json:"attrs,omitempty"`
	PackTombstones   []packTombstone           `json:"pack_tombstones,omitempty"`
	Packs            []PackRecord              `json:"packs,omitempty"`
	HardDeletedPacks []string                  `json:"hard_deleted_packs,omitempty"`
	PendingPacks   []PackRecord              `json:"pending_packs,omitempty"`
	PendingOps     []Op                      `json:"pending_ops,omitempty"`
	AppliedObjects  []string                  `json:"applied_objs,omitempty"`
	CoveredJournals map[string]uint64         `json:"covered_journals,omitempty"`
	Devices         []DeviceHeartbeat         `json:"devices,omitempty"`
	ChangeToken    string                    `json:"change_token,omitempty"`
	LastPullAtNS   int64                     `json:"last_pull_ns,omitempty"`
	StableHLC      HLC                       `json:"stable_hlc,omitempty"`
	OwnHeartbeats  []heartbeatRef            `json:"own_hbs,omitempty"`
	CheckpointVV   VersionVector             `json:"checkpoint_vv,omitempty"`
}

// SaveVersion grows whenever a snapshot would hold something worth writing. The poll cursor and the
// time of the last poll do not count: an older cursor only re-reads objects already applied.
func (e *Engine) SaveVersion() uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.dirty + e.State.version
}

// TreeVersion grows whenever the projected file tree, or the packs that hold its content, may have
// changed. It is never zero.
func (e *Engine) TreeVersion() uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return 1 + e.State.version + e.packEpoch
}

// ForeignVersion grows whenever another device has changed the file tree, or where its content is. It is
// never zero.
func (e *Engine) ForeignVersion() uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return 1 + e.foreign
}

// HasPending reports whether local ops or packs still wait to be published.
func (e *Engine) HasPending() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.pendingOps) > 0 || len(e.pendingPacks) > 0
}

// MarshalSnapshot serializes the full Engine state for durable atomic storage in SQLite.
func (e *Engine) MarshalSnapshot() ([]byte, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	moveOps := make([]Op, len(e.State.MoveLog))
	for i, ent := range e.State.MoveLog {
		moveOps[i] = ent.op
	}
	revs := make(map[string][]FileRevision, len(e.State.Revs))
	for id, rm := range e.State.Revs {
		list := make([]FileRevision, 0, len(rm))
		for _, r := range rm {
			list = append(list, r)
		}
		revs[id] = list
	}
	dropped := make(map[string][]OpID, len(e.State.DroppedRevs))
	for id, dm := range e.State.DroppedRevs {
		list := make([]OpID, 0, len(dm))
		for oid := range dm {
			list = append(list, oid)
		}
		dropped[id] = list
	}
	attrs := make(map[string]attrLWW, len(e.State.Attrs))
	for id, a := range e.State.Attrs {
		attrs[id] = a
	}
	tombs := make([]packTombstone, 0, len(e.State.PackTombstones))
	for _, pt := range e.State.PackTombstones {
		tombs = append(tombs, pt)
	}
	packs := make([]PackRecord, 0, len(e.packs))
	for _, pr := range e.packs {
		packs = append(packs, pr)
	}
	pendPacks := make([]PackRecord, 0, len(e.pendingPacks))
	for _, pr := range e.pendingPacks {
		pendPacks = append(pendPacks, pr)
	}
	pendOps := make([]Op, len(e.pendingOps))
	copy(pendOps, e.pendingOps)
	applied := make([]string, 0, len(e.appliedObjects))
	for p := range e.appliedObjects {
		applied = append(applied, p)
	}
	devs := make([]DeviceHeartbeat, 0, len(e.devices))
	for _, hb := range e.devices {
		devs = append(devs, hb)
	}
	var lp int64
	if !e.lastPullAt.IsZero() {
		lp = e.lastPullAt.UnixNano()
	}

	e.clock.mu.Lock()
	clkLast := e.clock.last
	e.clock.mu.Unlock()

	snap := engineSnapshot{
		Version:        WireFormatVersion,
		DeviceID:       e.cfg.DeviceID,
		NextOpSeq:      e.nextOpSeq,
		NextBatchSeq:   e.nextBatchSeq,
		NextHBSeq:      e.nextHBSeq,
		ClockLast:      clkLast,
		VV:             e.State.VV.Clone(),
		MoveOps:        moveOps,
		Revs:           revs,
		DroppedRevs:    dropped,
		Attrs:          attrs,
		PackTombstones:   tombs,
		Packs:            packs,
		HardDeletedPacks: func() []string {
			if len(e.hardDeletedPacks) == 0 {
				return nil
			}
			list := make([]string, 0, len(e.hardDeletedPacks))
			for pid := range e.hardDeletedPacks {
				list = append(list, pid)
			}
			sort.Strings(list)
			return list
		}(),
		PendingPacks:     pendPacks,
		PendingOps:       pendOps,
		AppliedObjects:   applied,
		CoveredJournals: func() map[string]uint64 {
			if len(e.coveredJournals) == 0 {
				return nil
			}
			cp := make(map[string]uint64, len(e.coveredJournals))
			for k, v := range e.coveredJournals {
				cp[k] = v
			}
			return cp
		}(),
		Devices:          devs,
		ChangeToken:    e.changeToken,
		LastPullAtNS:   lp,
		StableHLC:      e.stableHLC,
		OwnHeartbeats:  e.ownHeartbeats,
		CheckpointVV:   e.checkpointVV,
	}
	raw, err := json.Marshal(snap)
	if err == nil {
		e.unsaved = unsaved{}
	}
	return raw, err
}

// UnmarshalSnapshot restores durable Engine state from bytes produced by MarshalSnapshot.
func (e *Engine) UnmarshalSnapshot(raw []byte) error {
	var snap engineSnapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return fmt.Errorf("unmarshal sync engine snapshot: %w", err)
	}
	e.mu.Lock()
	defer e.mu.Unlock()

	e.dirty += e.State.version + 1
	e.packEpoch += e.State.version + 1
	e.projCache, e.gcNeeds = nil, gcNeeds{}
	e.State = NewCRDTState()
	e.nextOpSeq = snap.NextOpSeq
	e.nextBatchSeq = snap.NextBatchSeq
	e.nextHBSeq = snap.NextHBSeq
	e.clock.SetLast(snap.ClockLast)
	e.stableHLC = snap.StableHLC
	e.changeToken = snap.ChangeToken
	if snap.LastPullAtNS > 0 {
		e.lastPullAt = time.Unix(0, snap.LastPullAtNS)
	}

	e.hardDeletedPacks = make(map[string]bool, len(snap.HardDeletedPacks))
	for _, pid := range snap.HardDeletedPacks {
		e.hardDeletedPacks[pid] = true
	}
	e.packs = make(map[string]PackRecord, len(snap.Packs))
	e.blobLocs = make(map[string][]BlobRecord)
	for _, pr := range snap.Packs {
		e.indexPackLocked(pr)
	}
	e.pendingPacks = make(map[string]PackRecord, len(snap.PendingPacks))
	for _, pr := range snap.PendingPacks {
		e.pendingPacks[pr.PackID] = pr
	}
	e.pendingOps = make([]Op, len(snap.PendingOps))
	copy(e.pendingOps, snap.PendingOps)

	for _, op := range snap.MoveOps {
		e.State.Apply(op)
	}
	for id, list := range snap.Revs {
		rm := make(map[OpID]FileRevision, len(list))
		for _, r := range list {
			rm[r.OpID] = r
			e.State.SeenOps[r.OpID] = true
			e.State.VV.Record(r.OpID)
		}
		e.State.Revs[id] = rm
	}
	for id, list := range snap.DroppedRevs {
		dm := make(map[OpID]bool, len(list))
		for _, oid := range list {
			dm[oid] = true
		}
		e.State.DroppedRevs[id] = dm
	}
	for id, a := range snap.Attrs {
		e.State.Attrs[id] = a
	}
	for _, pt := range snap.PackTombstones {
		e.State.PackTombstones[pt.PackID] = pt
	}
	e.State.VV.Merge(snap.VV)

	e.appliedObjects = make(map[string]bool, len(snap.AppliedObjects))
	for _, p := range snap.AppliedObjects {
		// Versions up to v0.4.2 listed every heartbeat ever seen here.
		if !hasPrefix(p, PrefixDevices) {
			e.appliedObjects[p] = true
		}
	}
	e.coveredJournals = make(map[string]uint64, len(snap.CoveredJournals))
	for dev, seq := range snap.CoveredJournals {
		e.coveredJournals[dev] = seq
	}
	e.devices = make(map[string]DeviceHeartbeat, len(snap.Devices))
	for _, hb := range snap.Devices {
		e.devices[hb.DeviceID] = hb
	}
	e.ownHeartbeats = snap.OwnHeartbeats
	e.checkpointVV = snap.CheckpointVV
	e.foreign++
	e.unsaved = unsaved{}
	return nil
}

// engineOutbox is what no other device knows yet. An older snapshot, this, and a pull together
// restore the engine, and it takes far less time to write than a new snapshot of a large vault.
type engineOutbox struct {
	Packs []PackRecord `json:"packs,omitempty"`
	Ops   []Op         `json:"ops,omitempty"`
}

// MarshalOutbox serializes the local packs and ops that wait to be published.
func (e *Engine) MarshalOutbox() ([]byte, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := engineOutbox{Packs: make([]PackRecord, 0, len(e.pendingPacks)), Ops: e.pendingOps}
	for _, pr := range e.pendingPacks {
		out.Packs = append(out.Packs, pr)
	}
	return json.Marshal(out)
}

// RestoreOutbox adds a saved outbox to a restored snapshot. What has been published since leaves it
// again with the next pull, see settleOwnBatchLocked.
func (e *Engine) RestoreOutbox(raw []byte) error {
	var saved engineOutbox
	if err := json.Unmarshal(raw, &saved); err != nil {
		return fmt.Errorf("unmarshal sync outbox: %w", err)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, pr := range saved.Packs {
		e.indexPackLocked(pr)
		e.pendingPacks[pr.PackID] = pr
	}
	known := make(map[OpID]bool, len(e.pendingOps))
	for _, op := range e.pendingOps {
		known[op.ID] = true
	}
	for _, op := range saved.Ops {
		e.clock.Observe(op.HLC)
		e.nextOpSeq = max(e.nextOpSeq, op.ID.Seq)
		e.applyLocked(op)
		if !known[op.ID] {
			e.pendingOps = append(e.pendingOps, op)
		}
	}
	e.dirty++
	e.unsaved.full = true
	return nil
}

// ParseOpID parses "<device>:<seq>" into an OpID.
func ParseOpID(s string) (OpID, error) {
	if s == "" {
		return OpID{}, nil
	}
	for i := len(s) - 1; i >= 0; i-- {
		if s[i] == ':' {
			var seq uint64
			if _, err := fmt.Sscanf(s[i+1:], "%d", &seq); err != nil {
				return OpID{}, fmt.Errorf("invalid op_id %q: %w", s, err)
			}
			return OpID{Device: s[:i], Seq: seq}, nil
		}
	}
	return OpID{}, fmt.Errorf("invalid op_id %q", s)
}

// LocalMove moves or renames a file or directory. objIDs are all of its objects, see
// ProjectedEntry.MergedObjIDs. Of a file, only the first one is left then, with what the others have not
// got from it.
func (e *Engine) LocalMove(objIDs []string, newParentObjID, newName string) []Op {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(objIDs) > 1 && e.State.Nodes[objIDs[0]].Kind != meta.KindDir {
		first := objIDs[0]
		contents, moving := e.State.contents(first), []string{first}
		var same []string
		for _, id := range e.twinsLocked(first, objIDs[1:]) {
			if e.onlyHasLocked(id, contents) {
				same = append(same, id)
			} else {
				moving = append(moving, id)
			}
		}
		e.dropFromTwinsLocked(first, same, contents)
		objIDs = moving
	}
	e.confirmDeletionsLocked(objIDs)
	ops := make([]Op, 0, len(objIDs))
	for _, id := range objIDs {
		ops = append(ops, e.recordLocalOpLocked(Op{
			Type:        OpMove,
			ObjID:       id,
			ParentObjID: newParentObjID,
			Name:        newName,
		}))
	}
	return ops
}

// KeepParents is called before objects that a user has deleted or moved away are recorded. Someone may
// have deleted the directory they are in, and it is still there only because they were changed at the same
// time. The user has seen it and taken out nothing but them, so it must not disappear when they do: a
// program may be waiting for the next file there.
func (e *Engine) KeepParents(objIDs ...string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	s := e.State
	above := func(id string) string {
		n := s.Nodes[id]
		if n.ParentObjID == TrashObjID {
			return n.LastLiveParent
		}
		return n.ParentObjID
	}
	done := make(map[string]bool)
	var visible map[string]bool
	for _, id := range objIDs {
		dir := above(id)
		if done[dir] {
			continue
		}
		done[dir] = true
		var deleted []string
		for p, steps := dir, 0; p != "" && p != RootObjID && steps <= len(s.Nodes); p, steps = above(p), steps+1 {
			if s.Nodes[p].ParentObjID == TrashObjID {
				deleted = append(deleted, p)
			}
		}
		if len(deleted) == 0 {
			continue
		}
		if visible == nil {
			visible = visibleObjects(e.projectLocked(e.cfg.ProjOptions))
		}
		if !visible[dir] {
			continue
		}
		for _, p := range slices.Backward(deleted) {
			n := s.Nodes[p]
			// Directories that were moved into each other are not shown like that: what is above here can be
			// below for the user, and he has deleted it.
			if n.ParentObjID != TrashObjID || !visible[p] {
				continue
			}
			e.confirmDeletionsLocked([]string{p})
			e.recordLocalOpLocked(Op{Type: OpMove, ObjID: p, ParentObjID: n.LastLiveParent, Name: n.LastLiveName, Undelete: true})
		}
	}
}

func visibleObjects(proj *Projection) map[string]bool {
	out := make(map[string]bool, len(proj.ByPath))
	for _, pe := range proj.ByPath {
		out[pe.ObjID] = true
		for _, merged := range pe.MergedObjIDs {
			out[merged] = true
		}
	}
	return out
}

// confirmDeletionsLocked prepares moving objects that are visible although they were deleted, because
// somebody has edited them, or something in them, at the same time. All else that the deletion covers is
// hidden only as long as they are in the trash: older contents of a file, and what was in a directory.
// The move takes them out, so this is deleted on its own first.
func (e *Engine) confirmDeletionsLocked(objIDs []string) {
	s := e.State
	var children map[string][]string // also those that were deleted on their own
	var alive map[string]bool
	// covered tells whether the deletion of an object hides it and all below it without the help of others.
	var covered func(id string, deleted VersionVector) bool
	inside := make(map[string]bool) // last known places can form a circle
	covered = func(id string, deleted VersionVector) bool {
		if inside[id] {
			return true
		}
		inside[id] = true
		defer delete(inside, id)
		n := s.Nodes[id]
		for _, op := range []OpID{n.CreateOpID, n.LastLiveMoveID, n.UndeleteID} {
			if !op.IsZero() && !deleted.Observed(op) {
				return false
			}
		}
		return !slices.ContainsFunc(s.ActiveHeads(id), func(h FileRevision) bool { return !deleted.Observed(h.OpID) }) &&
			!slices.ContainsFunc(children[id], func(child string) bool { return !covered(child, deleted) })
	}
	var confirm func(id string, deleted VersionVector)
	confirm = func(id string, deleted VersionVector) {
		if inside[id] {
			return
		}
		inside[id] = true
		defer delete(inside, id)
		if s.Nodes[id].Kind != meta.KindDir {
			var old []OpID
			heads := s.ActiveHeads(id)
			for _, h := range heads {
				if deleted.Observed(h.OpID) {
					old = append(old, h.OpID)
				}
			}
			if len(old) < len(heads) {
				for _, h := range old {
					e.recordLocalOpLocked(Op{Type: OpResolveConflict, ObjID: id, DropRev: h})
				}
			}
			return
		}
		for _, child := range children[id] {
			if m := s.Nodes[child].LastLiveMoveID; !m.IsZero() && !deleted.Observed(m) {
				continue // it came later
			}
			own := s.Nodes[child].DeleteVV
			switch {
			case alive[child]:
				confirm(child, deleted)
			case own == nil:
				e.recordLocalOpLocked(Op{Type: OpMove, ObjID: child, ParentObjID: TrashObjID, CausalVV: deleted.Clone()})
			case !covered(child, own):
				vv := own.Clone()
				vv.Merge(deleted)
				e.recordLocalOpLocked(Op{Type: OpMove, ObjID: child, ParentObjID: TrashObjID, CausalVV: vv})
			}
		}
	}
	for _, id := range objIDs {
		n, ok := s.Nodes[id]
		if !ok || n.ParentObjID != TrashObjID || n.DeleteVV == nil {
			continue
		}
		if children == nil {
			children, alive = make(map[string][]string), visibleObjects(e.projectLocked(e.cfg.ProjOptions))
			for child, c := range s.Nodes {
				parent := c.ParentObjID
				if parent == TrashObjID {
					parent = c.LastLiveParent
				}
				children[parent] = append(children[parent], child)
			}
		}
		if alive[id] { // otherwise, all of it comes back with the move
			confirm(id, n.DeleteVV)
		}
	}
}

// Observed returns the version vector of everything applied so far.
func (e *Engine) Observed() VersionVector {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.State.VV.Clone()
}

// Inside reports whether an object is one of dirs or somewhere below them.
func (e *Engine) Inside(id string, dirs ...string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	for steps := 0; id != "" && id != RootObjID && steps <= len(e.State.Nodes); steps++ {
		if slices.Contains(dirs, id) {
			return true
		}
		n := e.State.Nodes[id]
		if id = n.ParentObjID; id == TrashObjID {
			id = n.LastLiveParent
		}
	}
	return false
}

// ProjectSeen returns the file tree together with the operations it contains, and its ForeignVersion.
func (e *Engine) ProjectSeen() (*Projection, VersionVector, uint64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.projectLocked(e.cfg.ProjOptions), e.State.VV.Clone(), 1 + e.foreign
}

// LocalDelete moves one or more ObjIDs to TRASH_ROOT with the current causal VersionVector.
func (e *Engine) LocalDelete(objIDs ...string) []Op {
	return e.LocalDeleteSeen(nil, objIDs...)
}

// LocalDeleteSeen is LocalDelete for deletions that were made when only seen, plus the ops of this
// device, had reached the disk. Later edits by others then win over the deletion. A nil seen stands
// for everything applied so far.
func (e *Engine) LocalDeleteSeen(seen VersionVector, objIDs ...string) []Op {
	e.mu.Lock()
	defer e.mu.Unlock()
	vv := e.State.VV.Clone()
	if seen != nil {
		own := vv[e.cfg.DeviceID]
		vv = seen.Clone()
		vv[e.cfg.DeviceID] = max(own, vv[e.cfg.DeviceID])
	}
	ops := make([]Op, 0, len(objIDs))
	for _, id := range objIDs {
		ops = append(ops, e.recordLocalOpLocked(Op{
			Type:        OpMove,
			ObjID:       id,
			ParentObjID: TrashObjID,
			CausalVV:    vv.Clone(),
		}))
	}
	return ops
}

// Versions returns how many versions a file has: more than one if it has conflict copies.
func (e *Engine) Versions(objID string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.State.ActiveHeads(objID))
}

// LocalResolveConflict drops a version of a file that has several. For twins, see LocalPutContent.
func (e *Engine) LocalResolveConflict(objID string, dropRev OpID, twins ...string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.dropVersionLocked(objID, dropRev, twins)
}

func (e *Engine) dropVersionLocked(objID string, head OpID, twins []string) {
	content := e.State.Revs[objID][head].ContentHash
	drop := []OpID{head}
	for _, rev := range e.State.heads(objID) { // two machines can have written the same, and it is shown once
		if rev.OpID != head && content != "" && rev.ContentHash == content {
			drop = append(drop, rev.OpID)
		}
	}
	for _, id := range drop {
		e.recordLocalOpLocked(Op{Type: OpResolveConflict, ObjID: objID, DropRev: id})
	}
	if content != "" {
		e.dropFromTwinsLocked(objID, twins, []string{content})
	}
}

// DetachVersion makes a file of its own of one version of a file that has several. It is for conflict
// copies whose file has been deleted or moved away: they are still there, under their own name. Machines
// that do this at the same time make the same file. It returns the file and its version, or false if the
// version is unknown. For twins, see LocalPutContent.
func (e *Engine) DetachVersion(objID string, head OpID, parentObjID, name string, twins ...string) (string, OpID, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	rev, ok := e.State.Revs[objID][head]
	if !ok {
		return "", OpID{}, false
	}
	e.dropVersionLocked(objID, head, twins)
	sum := sha256.Sum256([]byte("version " + head.String() + " of " + objID))
	id := hex.EncodeToString(sum[:16])
	if _, ok := e.State.Nodes[id]; ok {
		if heads := e.State.ActiveHeads(id); len(heads) > 0 {
			return id, heads[0].OpID, true
		}
	}
	e.recordLocalOpLocked(Op{Type: OpMove, ObjID: id, ParentObjID: parentObjID, Name: name, Kind: rev.Kind, Mode: rev.Mode, Target: rev.Target})
	put := e.recordLocalOpLocked(Op{Type: OpPutContent, ObjID: id, Kind: rev.Kind, Mode: rev.Mode, Size: rev.Size, MtimeNS: rev.MtimeNS,
		Target: rev.Target, ContentHash: rev.ContentHash, Extents: rev.Extents})
	return id, put.ID, true
}

// Project computes the deterministic POSIX projection of the current CRDT state.
// The result is shared and must not be modified.
func (e *Engine) Project() *Projection {
	return e.ProjectWith(e.cfg.ProjOptions)
}

// ProjectWith computes the deterministic POSIX projection using explicit options.
// The result is shared and must not be modified.
func (e *Engine) ProjectWith(opt ProjectionOptions) *Projection {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.projectLocked(opt)
}

func (e *Engine) projectLocked(opt ProjectionOptions) *Projection {
	if e.projCache == nil || e.projVer != e.State.filesVersion {
		e.projCache = make(map[ProjectionOptions]*Projection, 1)
		e.projVer = e.State.filesVersion
	}
	proj, ok := e.projCache[opt]
	if !ok {
		proj = e.State.Project(opt)
		e.projCache[opt] = proj
	}
	return proj
}

// DropCaches releases what can be recomputed, for a daemon that goes idle.
func (e *Engine) DropCaches() {
	e.mu.Lock()
	e.projCache, e.gcNeeds = nil, gcNeeds{}
	e.mu.Unlock()
}

// LookupLiveBlob tells where to read a blob. It prefers packs that stay, but no gc removes a pack
// while a file needs it and no other pack has the blob.
func (e *Engine) LookupLiveBlob(hash string) (BlobRecord, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if loc, ok := e.lookupLiveBlobLocked(hash); ok {
		return loc, true
	}
	if locs := e.blobLocs[hash]; len(locs) > 0 {
		return locs[0], true
	}
	return BlobRecord{}, false
}

// EndangeredBlobs returns the blobs of files that only tombstoned packs have, or none.
func (e *Engine) EndangeredBlobs() (out []string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for h := range e.projectLocked(ProjectionOptions{}).LiveBlobs {
		if _, ok := e.lookupLiveBlobLocked(h); !ok {
			out = append(out, h)
		}
	}
	sort.Strings(out)
	return out
}

func (e *Engine) lookupLiveBlobLocked(hash string) (BlobRecord, bool) {
	locs := e.blobLocs[hash]
	for _, loc := range locs {
		if _, tomb := e.State.PackTombstones[loc.PackID]; !tomb {
			return loc, true
		}
	}
	return BlobRecord{}, false
}

// CanDedupAgainstBlob enforces the Offline Dedup Guard:
// local Packer may reuse an existing cloud blob ONLY if it lives in a non-tombstoned pack that is
// either locally created OR verified live within DedupLeaseTTL.
func (e *Engine) CanDedupAgainstBlob(hash string) (BlobRecord, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	now := e.cfg.NowFn()
	offlineTooLong := !e.lastPullAt.IsZero() && now.Sub(e.lastPullAt) > e.cfg.DedupLeaseTTL
	for _, loc := range e.blobLocs[hash] {
		if _, tomb := e.State.PackTombstones[loc.PackID]; tomb {
			continue
		}
		pr, ok := e.packs[loc.PackID]
		if !ok {
			continue
		}
		if pr.OriginDevice == e.cfg.DeviceID || !offlineTooLong {
			return loc, true
		}
	}
	return BlobRecord{}, false
}

const maxPollAge = 5 * time.Second

// remoteNews lists cloud objects this device has not applied yet.
type remoteNews struct {
	checkpoints []CloudObject
	journals    []CloudObject
	heartbeats  []CloudObject
	token       string // cursor to continue from once everything above is applied
}

// discover asks the cloud what is new, with the change feed when there is one and with a full
// listing otherwise. It neither applies anything nor moves the feed cursor.
func (e *Engine) discover(ctx context.Context) (*remoteNews, error) {
	news := &remoteNews{}
	var objs []CloudObject
	usedFeed := false
	cf, hasFeed := e.store.(ChangeFeed)
	if hasFeed {
		e.mu.Lock()
		tok := e.changeToken
		e.mu.Unlock()
		if tok != "" {
			newTok, changed, reset, ferr := cf.PollChanges(ctx, tok)
			if ferr == nil && !reset {
				usedFeed = true
				objs = changed
				news.token = newTok
			}
		}
	}
	if !usedFeed {
		if hasFeed {
			// Taken before the listing, so nothing written in between is missed.
			if tok, _, _, ferr := cf.PollChanges(ctx, ""); ferr == nil {
				news.token = tok
			}
		}
		prefixes := []string{PrefixCheckpoints, PrefixJournals, PrefixDevices}
		results := make([][]CloudObject, len(prefixes))
		errs := make([]error, len(prefixes))
		var lwg sync.WaitGroup
		for i, pfx := range prefixes {
			lwg.Add(1)
			go func() {
				defer lwg.Done()
				results[i], errs[i] = e.store.ListObjects(ctx, pfx)
			}()
		}
		lwg.Wait()
		for i, pfx := range prefixes {
			if errs[i] != nil {
				return nil, fmt.Errorf("list %s: %w", pfx, errs[i])
			}
			objs = append(objs, results[i]...)
		}
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	for _, o := range objs {
		if e.appliedObjects[o.Path] {
			continue
		}
		switch {
		case hasPrefix(o.Path, PrefixCheckpoints):
			news.checkpoints = append(news.checkpoints, o)
		case hasPrefix(o.Path, PrefixJournals):
			// Journals absorbed into an applied checkpoint cost no download.
			if dev, seq, ok := ParseJournalObjectPath(o.Path); ok && seq > 0 && seq <= e.coveredJournals[dev] {
				e.markAppliedLocked(o.Path)
				continue
			}
			news.journals = append(news.journals, o)
		case hasPrefix(o.Path, PrefixDevices):
			news.heartbeats = append(news.heartbeats, o)
		}
	}
	sort.Slice(news.checkpoints, func(i, j int) bool { return news.checkpoints[i].Path < news.checkpoints[j].Path })
	sort.Slice(news.journals, func(i, j int) bool { return news.journals[i].Path < news.journals[j].Path })
	return news, nil
}

func (e *Engine) markAppliedLocked(objPath string) {
	if !e.appliedObjects[objPath] {
		e.appliedObjects[objPath] = true
		e.unsaved.note(&e.unsaved.applied, objPath)
		e.dirty++
	}
}

func (e *Engine) finishPull(news *remoteNews) {
	e.mu.Lock()
	if news.token != "" {
		e.changeToken = news.token
	}
	e.lastPullAt = e.cfg.NowFn()
	e.mu.Unlock()
}

// Poll reports whether a Pull would bring new journals or checkpoints. It applies none of them, so
// a caller that tracks a local directory can record local changes before it observes remote ones.
// Peer heartbeats are absorbed at once: they never change the file tree.
func (e *Engine) Poll(ctx context.Context) (hasNews bool, err error) {
	news, err := e.discover(ctx)
	if err != nil {
		return false, err
	}
	if len(news.checkpoints) > 0 || len(news.journals) > 0 {
		e.mu.Lock()
		e.polled, e.polledAt = news, time.Now()
		e.mu.Unlock()
		return true, nil
	}
	e.absorbHeartbeats(ctx, news.heartbeats)
	e.finishPull(news)
	return false, nil
}

// Pull fetches and idempotently applies all newly published checkpoints, journals, and device heartbeats.
func (e *Engine) Pull(ctx context.Context) (appliedOps int, err error) {
	// A daemon pulls because a poll has just found something; asking again takes another round trip.
	e.mu.Lock()
	news := e.polled
	if time.Since(e.polledAt) > maxPollAge {
		news = nil
	}
	e.polled = nil
	e.mu.Unlock()
	if news == nil {
		if news, err = e.discover(ctx); err != nil {
			return 0, err
		}
	}

	if cpObjs := news.checkpoints; len(cpObjs) > 0 {
		latest := cpObjs[len(cpObjs)-1]
		enc, gerr := e.store.GetObject(ctx, latest.RemoteID)
		if gerr != nil {
			return 0, fmt.Errorf("get checkpoint %s: %w", latest.Path, gerr)
		}
		cp, derr := DecodeCheckpoint(e.cfg.MasterKey, enc)
		if derr != nil {
			return 0, fmt.Errorf("decode checkpoint %s: %w", latest.Path, derr)
		}
		e.mu.Lock()
		appliedOps += e.applyCheckpointLocked(cp)
		for _, o := range cpObjs {
			e.markAppliedLocked(o.Path)
		}
		e.mu.Unlock()
	}

	for _, o := range news.journals {
		// The checkpoint applied above may cover this journal (0 GETs!).
		dev, seq, parsed := ParseJournalObjectPath(o.Path)
		e.mu.Lock()
		covered := parsed && seq > 0 && seq <= e.coveredJournals[dev]
		if covered {
			e.markAppliedLocked(o.Path)
		}
		e.mu.Unlock()
		if covered {
			continue
		}
		enc, gerr := e.store.GetObject(ctx, o.RemoteID)
		if gerr != nil {
			return appliedOps, fmt.Errorf("get journal %s: %w", o.Path, gerr)
		}
		batch, derr := DecodeJournalBatch(e.cfg.MasterKey, enc)
		if derr != nil {
			return appliedOps, fmt.Errorf("decode journal %s: %w", o.Path, derr)
		}
		e.mu.Lock()
		e.clock.Observe(batch.HLC)
		for _, pr := range batch.Packs {
			e.indexPackLocked(pr)
		}
		for _, op := range batch.Ops {
			e.clock.Observe(op.HLC)
			if e.applyLocked(op) {
				appliedOps++
			}
		}
		if batch.DeviceID == e.cfg.DeviceID {
			e.settleOwnBatchLocked(batch)
		}
		e.markAppliedLocked(o.Path)
		e.mu.Unlock()
	}

	e.absorbHeartbeats(ctx, news.heartbeats)
	e.finishPull(news)
	return appliedOps, nil
}

// settleOwnBatchLocked handles a journal of this device that it does not remember publishing: the
// upload succeeded and the process died before saving that. The ops leave the outbox, and the
// counters move past the batch so that no sequence number is used twice.
func (e *Engine) settleOwnBatchLocked(batch *JournalBatch) {
	published := make(map[OpID]bool, len(batch.Ops))
	for _, op := range batch.Ops {
		published[op.ID] = true
		e.nextOpSeq = max(e.nextOpSeq, op.ID.Seq)
	}
	kept := e.pendingOps[:0:0]
	for _, op := range e.pendingOps {
		if !published[op.ID] {
			kept = append(kept, op)
		}
	}
	e.pendingOps = kept
	for _, pr := range batch.Packs {
		delete(e.pendingPacks, pr.PackID)
	}
	e.nextBatchSeq = max(e.nextBatchSeq, batch.BatchSeq)
	e.dirty++
	e.unsaved.full = true
}

func (e *Engine) applyCheckpointLocked(cp *Checkpoint) int {
	applied := 0
	e.State.version++
	e.State.filesVersion++
	e.foreign++
	e.unsaved.full = true
	if cp.VV.Dominates(e.checkpointVV) {
		e.checkpointVV = cp.VV.Clone()
	}
	e.clock.Observe(cp.HLC)
	if cp.StableHLC.Compare(e.stableHLC) > 0 {
		e.stableHLC = cp.StableHLC
	}
	for _, pr := range cp.Packs {
		e.indexPackLocked(pr)
	}
	for _, op := range cp.MoveOps {
		if e.State.Apply(op) {
			applied++
		}
	}
	for objID, revs := range cp.Revs {
		rm, ok := e.State.Revs[objID]
		if !ok {
			rm = make(map[OpID]FileRevision, len(revs))
			e.State.Revs[objID] = rm
		}
		for _, r := range revs {
			if _, exists := rm[r.OpID]; !exists {
				rm[r.OpID] = r
				e.State.SeenOps[r.OpID] = true
				e.State.VV.Record(r.OpID)
				applied++
			}
		}
	}
	for objID, drops := range cp.DroppedRevs {
		dm, ok := e.State.DroppedRevs[objID]
		if !ok {
			dm = make(map[OpID]bool, len(drops))
			e.State.DroppedRevs[objID] = dm
		}
		for _, id := range drops {
			dm[id] = true
		}
	}
	for objID, a := range cp.Attrs {
		cur, ok := e.State.Attrs[objID]
		if !ok || a.HLC.Compare(cur.HLC) > 0 {
			e.State.Attrs[objID] = a
		}
	}
	for _, pt := range cp.PackTombstones {
		cur, ok := e.State.PackTombstones[pt.PackID]
		if !ok || pt.HLC.Compare(cur.HLC) > 0 {
			e.State.PackTombstones[pt.PackID] = pt
		}
	}
	e.State.VV.Merge(cp.VV)
	for dev, seq := range cp.CoveredJournals {
		if seq > e.coveredJournals[dev] {
			e.coveredJournals[dev] = seq
		}
	}
	// Sequence numbers of this device that the vault has seen must not be used again, even if the
	// local state is older than the vault.
	e.nextOpSeq = max(e.nextOpSeq, cp.VV[e.cfg.DeviceID])
	e.nextBatchSeq = max(e.nextBatchSeq, cp.CoveredJournals[e.cfg.DeviceID])
	return applied
}

// PushOptions tunes PushWith for callers that sync continuously.
type PushOptions struct {
	SkipPull        bool          // the caller has just pulled
	BeforePublish   func() error  // makes durable what is about to be published: its numbers must not be used again
	HeartbeatMinGap time.Duration // shortest time between two heartbeats, however much changes
}

// Push pulls, publishes the outbox, and advertises this device when a heartbeat is due.
func (e *Engine) Push(ctx context.Context, repackMissing RepackMissingBlobFn) (pushedOps int, err error) {
	return e.PushWith(ctx, repackMissing, PushOptions{})
}

// PushWith runs the Pre-Push Audit (re-uploading any blob whose pack was tombstoned while offline),
// rebases any ancient outbox op older than StableHLC, and uploads one encrypted JournalBatch, or several
// for many changes.
// Without pending ops or packs it uploads nothing. A heartbeat follows only when one is due.
func (e *Engine) PushWith(ctx context.Context, repackMissing RepackMissingBlobFn, opt PushOptions) (pushedOps int, err error) {
	if !opt.SkipPull {
		if _, err := e.Pull(ctx); err != nil {
			return 0, fmt.Errorf("pre-push pull: %w", err)
		}
	}

	for more := true; more && err == nil; {
		var n int
		n, more, err = e.publishNext(ctx, repackMissing, opt)
		pushedOps += n
	}
	if err == nil {
		_, _ = e.PublishHeartbeatIfDue(ctx, opt.HeartbeatMinGap)
	}
	return pushedOps, err
}

// A journal has at most so many changes, and packs with not many more blobs. Adding a folder with a million
// files makes one after the other, instead of one of hundreds of megabytes. Tests change it.
var MaxJournalOps = 20_000

// publishNext uploads one journal with what waits to be published. more tells whether that was not all.
func (e *Engine) publishNext(ctx context.Context, repackMissing RepackMissingBlobFn, opt PushOptions) (pushedOps int, more bool, err error) {
	e.mu.Lock()
	if len(e.pendingOps) == 0 && len(e.pendingPacks) == 0 {
		e.mu.Unlock()
		return 0, false, nil
	}
	missingSet := make(map[string]bool)
	for _, op := range e.pendingOps[:min(len(e.pendingOps), MaxJournalOps)] {
		if op.Type != OpPutContent {
			continue
		}
		for _, ext := range op.Extents {
			if _, ok := e.lookupLiveBlobLocked(ext.BlobHash); !ok {
				missingSet[ext.BlobHash] = true
			}
		}
	}
	e.mu.Unlock()

	if len(missingSet) > 0 {
		if repackMissing == nil {
			return 0, false, fmt.Errorf("pre-push audit: %d blobs belong to tombstoned/deleted packs and no repack callback provided", len(missingSet))
		}
		hashes := make([]string, 0, len(missingSet))
		for h := range missingSet {
			hashes = append(hashes, h)
		}
		sort.Strings(hashes)
		freshPack, rerr := repackMissing(ctx, hashes)
		if rerr != nil {
			return 0, false, fmt.Errorf("pre-push audit repack %d blobs: %w", len(hashes), rerr)
		}
		if freshPack != nil {
			e.RegisterLocalPack(*freshPack)
		}
	}

	e.mu.Lock()
	if !e.stableHLC.IsZero() {
		for i := range e.pendingOps {
			if e.pendingOps[i].HLC.Compare(e.stableHLC) <= 0 {
				e.pendingOps[i].HLC = e.clock.Tick()
				e.State.Apply(e.pendingOps[i])
				e.unsaved.full = true
			}
		}
	}
	packs := make([]PackRecord, 0, len(e.pendingPacks))
	for _, pr := range e.pendingPacks {
		packs = append(packs, pr)
	}
	sort.Slice(packs, func(i, j int) bool { return packs[i].PackID < packs[j].PackID })
	ops := slices.Clone(e.pendingOps[:min(len(e.pendingOps), MaxJournalOps)])
	more = len(ops) < len(e.pendingOps)
	blobs := 0
	for i, pr := range packs {
		if blobs += len(pr.Blobs); blobs > MaxJournalOps && i > 0 { // all packs come before the files in them
			packs, ops, more = packs[:i], nil, true
			break
		}
	}

	batchSeq := e.nextBatchSeq + 1
	batch := &JournalBatch{
		Version:  WireFormatVersion,
		DeviceID: e.cfg.DeviceID,
		BatchSeq: batchSeq,
		HLC:      e.clock.Tick(),
		VV:       e.State.VV.Clone(),
		Packs:    packs,
		Ops:      ops,
	}
	objPath := JournalObjectPath(e.cfg.DeviceID, batchSeq)
	e.mu.Unlock()

	if opt.BeforePublish != nil {
		if err := opt.BeforePublish(); err != nil {
			return 0, false, err
		}
	}
	enc, err := EncodeJournalBatch(e.cfg.MasterKey, batch)
	if err != nil {
		return 0, false, err
	}
	if _, err := e.store.PutObject(ctx, objPath, enc); err != nil {
		return 0, false, fmt.Errorf("put journal %s: %w", objPath, err)
	}

	e.mu.Lock()
	e.nextBatchSeq = batchSeq
	e.markAppliedLocked(objPath)
	e.dirty++
	for _, pr := range packs {
		delete(e.pendingPacks, pr.PackID)
		e.unsaved.note(&e.unsaved.published, pr.PackID)
	}
	if len(ops) <= len(e.pendingOps) {
		e.pendingOps = e.pendingOps[len(ops):]
	} else {
		e.pendingOps = nil
	}
	e.mu.Unlock()

	return len(ops), more, nil
}

// CheckpointDue reports whether the state has moved past the newest known checkpoint.
func (e *Engine) CheckpointDue() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.nextOpSeq > 0 && (e.checkpointVV == nil || !e.checkpointVV.Dominates(e.State.VV))
}

// WriteCheckpoint persists a full encrypted Checkpoint to cloud so new devices catch up in 1 GET.
func (e *Engine) WriteCheckpoint(ctx context.Context) (string, error) {
	e.mu.Lock()
	moveOps := make([]Op, len(e.State.MoveLog))
	for i, ent := range e.State.MoveLog {
		moveOps[i] = ent.op
	}
	revs := make(map[string][]FileRevision, len(e.State.Revs))
	for id, rm := range e.State.Revs {
		list := make([]FileRevision, 0, len(rm))
		for _, r := range rm {
			list = append(list, r)
		}
		revs[id] = list
	}
	dropped := make(map[string][]OpID, len(e.State.DroppedRevs))
	for id, dm := range e.State.DroppedRevs {
		list := make([]OpID, 0, len(dm))
		for oid := range dm {
			list = append(list, oid)
		}
		dropped[id] = list
	}
	attrs := make(map[string]attrLWW, len(e.State.Attrs))
	for id, a := range e.State.Attrs {
		attrs[id] = a
	}
	tombs := make([]packTombstone, 0, len(e.State.PackTombstones))
	for _, pt := range e.State.PackTombstones {
		tombs = append(tombs, pt)
	}
	packs := make([]PackRecord, 0, len(e.packs))
	for _, pr := range e.packs {
		packs = append(packs, pr)
	}
	// Compute per-device contiguous covered journal sequence numbers so future joiners
	// skip pre-checkpoint journals with 0 GETs and GC can safely prune obsolete journals.
	seenByDev := make(map[string]map[uint64]bool)
	for p := range e.appliedObjects {
		if dev, seq, ok := ParseJournalObjectPath(p); ok && seq > 0 {
			m := seenByDev[dev]
			if m == nil {
				m = make(map[uint64]bool)
				seenByDev[dev] = m
			}
			m[seq] = true
		}
	}
	covered := make(map[string]uint64, len(e.coveredJournals)+len(seenByDev))
	for dev, seq := range e.coveredJournals {
		covered[dev] = seq
	}
	for dev, seqs := range seenByDev {
		cur := covered[dev]
		for seqs[cur+1] {
			cur++
		}
		if cur > 0 {
			covered[dev] = cur
		}
	}
	for dev, seq := range covered {
		if seq > e.coveredJournals[dev] {
			e.coveredJournals[dev] = seq
		}
	}

	hlc := e.clock.Tick()
	cp := &Checkpoint{
		Version:         WireFormatVersion,
		DeviceID:        e.cfg.DeviceID,
		HLC:             hlc,
		StableHLC:       e.stableHLC,
		VV:              e.State.VV.Clone(),
		MoveOps:         moveOps,
		Revs:            revs,
		DroppedRevs:     dropped,
		Attrs:           attrs,
		PackTombstones:  tombs,
		Packs:           packs,
		CoveredJournals: covered,
	}
	objPath := CheckpointObjectPath(hlc, e.cfg.DeviceID)
	e.mu.Unlock()

	enc, err := EncodeCheckpoint(e.cfg.MasterKey, cp)
	if err != nil {
		return "", err
	}
	if _, err := e.store.PutObject(ctx, objPath, enc); err != nil {
		return "", err
	}
	e.mu.Lock()
	e.markAppliedLocked(objPath)
	e.checkpointVV = cp.VV
	e.dirty++
	e.mu.Unlock()
	return objPath, nil
}

// PruneObsoleteJournals deletes old per-device .jnl.enc files already absorbed into the newest
// cloud Checkpoint (older than grace) and trims superseded checkpoints (always retaining the newest 2).
func (e *Engine) PruneObsoleteJournals(ctx context.Context, grace time.Duration) (deletedJournals, deletedCheckpoints int, err error) {
	cpObjs, err := e.store.ListObjects(ctx, PrefixCheckpoints)
	if err != nil {
		return 0, 0, fmt.Errorf("prune journals: list checkpoints: %w", err)
	}
	if len(cpObjs) == 0 {
		return 0, 0, nil
	}
	sort.Slice(cpObjs, func(i, j int) bool { return cpObjs[i].Path < cpObjs[j].Path })
	latest := cpObjs[len(cpObjs)-1]

	now := e.cfg.NowFn()
	if grace > 0 && !latest.ModTime.IsZero() && now.Sub(latest.ModTime) < grace {
		return 0, 0, nil
	}

	enc, err := e.store.GetObject(ctx, latest.RemoteID)
	if err != nil {
		return 0, 0, fmt.Errorf("prune journals: read latest checkpoint: %w", err)
	}
	cp, err := DecodeCheckpoint(e.cfg.MasterKey, enc)
	if err != nil {
		return 0, 0, fmt.Errorf("prune journals: decode latest checkpoint: %w", err)
	}

	if len(cp.CoveredJournals) > 0 {
		jnlObjs, jerr := e.store.ListObjects(ctx, PrefixJournals)
		if jerr != nil {
			return 0, 0, fmt.Errorf("prune journals: list journals: %w", jerr)
		}
		for _, o := range jnlObjs {
			dev, seq, ok := ParseJournalObjectPath(o.Path)
			if !ok || seq == 0 || seq > cp.CoveredJournals[dev] {
				continue
			}
			if grace > 0 && !o.ModTime.IsZero() && now.Sub(o.ModTime) < grace {
				continue
			}
			if derr := e.store.DeleteObject(ctx, o.RemoteID); derr == nil {
				deletedJournals++
			}
		}
	}

	// Retain the newest 2 checkpoints; remove older superseded checkpoints past grace.
	if len(cpObjs) > 2 {
		for _, oldCP := range cpObjs[:len(cpObjs)-2] {
			if grace > 0 && !oldCP.ModTime.IsZero() && now.Sub(oldCP.ModTime) < grace {
				continue
			}
			if derr := e.store.DeleteObject(ctx, oldCP.RemoteID); derr == nil {
				deletedCheckpoints++
			}
		}
	}
	return deletedJournals, deletedCheckpoints, nil
}

// ActiveDevices returns all devices seen within DeviceActiveTTL.
func (e *Engine) ActiveDevices() []DeviceHeartbeat {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.activeDevicesLocked()
}

func (e *Engine) activeDevicesLocked() []DeviceHeartbeat {
	now := e.cfg.NowFn()
	var out []DeviceHeartbeat
	for _, hb := range e.devices {
		if now.Sub(time.Unix(0, hb.SeenAtNS)) <= e.cfg.DeviceActiveTTL {
			out = append(out, hb)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].DeviceID < out[j].DeviceID })
	return out
}

// gcNeeds are the blobs that a gc must keep, and what they were computed from. A gc asks for thousands of
// packs in a row.
type gcNeeds struct {
	blobs   map[string]bool
	tree    uint64
	devices string
}

// gcNeedsLocked returns the blobs of all visible files, and those of files that somebody can still bring
// back because an active device does not know yet that they, or a directory they are in, were deleted.
func (e *Engine) gcNeedsLocked(active []DeviceHeartbeat) map[string]bool {
	var sb strings.Builder
	for _, d := range active {
		fmt.Fprintf(&sb, "%q %d ", d.DeviceID, d.Seq)
	}
	if c := e.gcNeeds; c.blobs != nil && c.tree == e.State.filesVersion && c.devices == sb.String() {
		return c.blobs
	}
	live := e.projectLocked(ProjectionOptions{}).LiveBlobs
	blobs := make(map[string]bool, len(live))
	for h := range live {
		blobs[h] = true
	}
	recent := map[string]bool{RootObjID: false} // whether an object is covered by a deletion that is not known everywhere
	var isRecent func(id string) bool
	isRecent = func(id string) bool {
		if r, ok := recent[id]; ok {
			return r
		}
		recent[id] = false // in case of a cycle
		n, ok := e.State.Nodes[id]
		if !ok {
			return false
		}
		r := false
		if n.ParentObjID == TrashObjID {
			r = slices.ContainsFunc(active, func(d DeviceHeartbeat) bool {
				return d.DeviceID != e.cfg.DeviceID && !d.ObservedVV.Observed(n.LastMoveOpID)
			})
		} else {
			r = isRecent(n.ParentObjID)
		}
		recent[id] = r
		return r
	}
	for id, revs := range e.State.Revs {
		if isRecent(id) {
			for _, rev := range revs {
				for _, ext := range rev.Extents {
					blobs[ext.BlobHash] = true
				}
			}
		}
	}
	e.gcNeeds = gcNeeds{blobs: blobs, tree: e.State.filesVersion, devices: sb.String()}
	return blobs
}

// GCPackSafety evaluates whether packID can safely be tombstoned (Phase 1) or physically deleted (Phase 2)
// across a multi-device vault without risking dangling blobs on any offline device. usedOutside are
// packs that something else needs, such as a backup snapshot.
func (e *Engine) GCPackSafety(packID string, usedOutside map[string]bool) (canTombstone bool, canHardDelete bool, reason string) {
	e.mu.Lock()
	defer e.mu.Unlock()

	pr, ok := e.packs[packID]
	if !ok {
		return false, false, "unknown pack"
	}
	if usedOutside[packID] {
		return false, false, "used by a backup or a drive"
	}

	activeDevs := e.activeDevicesLocked()
	neededBlobs := e.gcNeedsLocked(activeDevs)
	for _, b := range pr.Blobs {
		if !neededBlobs[b.Hash] {
			continue
		}
		hasOtherLivePack := false
		for _, loc := range e.blobLocs[b.Hash] {
			if loc.PackID == packID {
				continue
			}
			if _, tomb := e.State.PackTombstones[loc.PackID]; !tomb {
				hasOtherLivePack = true
				break
			}
		}
		if !hasOtherLivePack {
			return false, false, "contains live or unstabilized blob " + shortHex(b.Hash)
		}
	}

	multiDevice := false
	for _, d := range activeDevs {
		if d.DeviceID != e.cfg.DeviceID {
			multiDevice = true
			break
		}
	}

	now := e.cfg.NowFn()
	pt, alreadyTombstoned := e.State.PackTombstones[packID]
	if !alreadyTombstoned {
		if multiDevice && pr.CreatedNS > 0 && now.Sub(time.Unix(0, pr.CreatedNS)) < e.cfg.PackGrace {
			return false, false, "within multi-device pack grace period"
		}
		return true, !multiDevice, "ready for phase-1 tombstone"
	}

	if !multiDevice {
		return false, true, "single-device tombstoned pack ready for hard delete"
	}
	if now.Sub(time.UnixMilli(pt.HLC.PhysMS)) < e.cfg.TombstoneGrace {
		return false, false, "within phase-2 tombstone grace period"
	}
	for _, d := range activeDevs {
		if d.DeviceID == e.cfg.DeviceID {
			continue
		}
		if !d.ObservedVV.Observed(pt.OpID) {
			return false, false, "active device " + d.DeviceID + " has not observed tombstone yet"
		}
	}
	return false, true, "safe for phase-2 physical delete"
}

// TombstonePack emits an OpPackTombstone into the CRDT log (Phase 1 of multi-device safe GC).
func (e *Engine) TombstonePack(packID string) Op {
	return e.RecordLocalOp(Op{
		Type:   OpPackTombstone,
		PackID: packID,
	})
}

func hasPrefix(s, pfx string) bool {
	return len(s) >= len(pfx) && s[:len(pfx)] == pfx
}
