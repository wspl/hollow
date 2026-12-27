package dirsync

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/filelock"
	"github.com/wspl/hollow/internal/names"
	"github.com/wspl/hollow/internal/store"
	hsync "github.com/wspl/hollow/internal/sync"
)

// Manager orchestrates native local directory bidirectional sync and one-way backup
// folders over a shared Hollow cloud vault using the Stage-3 CRDT Sync Engine.
// No FUSE or WinFsp driver is required.
type Manager struct {
	mu        sync.Mutex
	cfg       Config
	backend   store.Backend
	syncStore *hsync.BackendObjectStore
	eng       *hsync.Engine
	state     *stateDB
	blobCache *localBlobCache
	lock      *filelock.Lock

	folders      []FolderConfig
	foldersMap   map[string]FolderConfig
	states       map[string]*folderState
	rescuedAt    int       // how many tombstones there were when rescueBlobs last looked
	packsChecked time.Time // when the vault was last found to have all packs in the books
	caughtUp     bool      // pulled since the process started
	savedEngine  uint64    // engine SaveVersion as of the last commit with it
	engineComp   int       // bytes of the last complete state of the engine
	engineSize   int       // and uncompressed
	deltaSize    int       // and of all that was saved since then
	deltas       int
	savedOutbox  uint64 // and as of the last one that needed only the outbox
}

// NewManager initializes a standalone dirsync Manager backed by <cfg.DataDir>/dirsync/.
// Acquires an exclusive process lock so two dirsync daemons cannot collide on the same DeviceID.
func NewManager(cfg Config, backend store.Backend, folders []FolderConfig) (*Manager, error) {
	cfg.fillDefaults()
	if cfg.DataDir == "" {
		return nil, errors.New("dirsync: DataDir is required")
	}
	syncStore, err := hsync.NewBackendObjectStore(backend)
	if err != nil {
		return nil, fmt.Errorf("dirsync: backend does not support serverless sync: %w", err)
	}

	dirsyncRoot := filepath.Join(cfg.DataDir, "dirsync")
	if err := os.MkdirAll(dirsyncRoot, 0o700); err != nil {
		return nil, err
	}

	var plock *filelock.Lock
	if !cfg.DisableLock {
		path := filepath.Join(dirsyncRoot, "dirsync.lock")
		plock, err = filelock.Acquire(path)
		if err != nil {
			return nil, fmt.Errorf("another hollow dirsync/backup process is already using %s (%w)", path, err)
		}
	}
	cleanStaleSQLiteTemps(cfg.DataDir) // not earlier: they may belong to the process that has the lock

	sdb, err := openStateDB(filepath.Join(dirsyncRoot, "dirsync.db"))
	if err != nil {
		if plock != nil {
			_ = plock.Close()
		}
		return nil, err
	}

	bcache, err := newLocalBlobCache(filepath.Join(dirsyncRoot, "blobs"), cfg.CacheMaxBytes)
	if err != nil {
		_ = sdb.Close()
		if plock != nil {
			_ = plock.Close()
		}
		return nil, err
	}

	// Resolve persistent DeviceID strictly isolated from any VFS mount on the same machine.
	devID := strings.TrimSpace(cfg.DeviceID)
	if devID == "" {
		if saved, _ := sdb.LoadKV(kvDeviceID); len(saved) > 0 {
			devID = string(saved)
		} else {
			host, _ := os.Hostname()
			slug := sanitizeSnapSlug(host)
			if len(slug) > 16 {
				slug = slug[:16]
			}
			devID = fmt.Sprintf("dir-%s-%s", slug, randomHex(4))
			_ = sdb.SaveKV(kvDeviceID, []byte(devID))
		}
	} else {
		_ = sdb.SaveKV(kvDeviceID, []byte(devID))
	}

	projOpts := cfg.ProjOpts
	if !cfg.ProjOptsExplicit {
		projOpts = hsync.ProjectionOptions{
			CaseInsensitive: runtime.GOOS == "darwin" || runtime.GOOS == "windows",
			WindowsNames:    runtime.GOOS == "windows",
		}
	}
	host, _ := os.Hostname()
	eng := hsync.NewEngine(hsync.EngineConfig{
		DeviceID:        devID,
		Hostname:        host,
		OS:              runtime.GOOS,
		MasterKey:       cfg.MasterKey,
		NowFn:           cfg.NowFn,
		DeviceActiveTTL: cfg.DeviceActiveTTL,
		PackGrace:       cfg.PackGrace,
		TombstoneGrace:  cfg.TombstoneGrace,
		DedupLeaseTTL:   cfg.DedupLeaseTTL,
		ProjOptions:     projOpts,

		HeartbeatInterval: cfg.HeartbeatInterval,
	}, syncStore)

	var deltaSize, deltas int
	engineComp, engineSize, uerr := sdb.ReadEngineState(eng)
	if engineSize > 0 || uerr != nil {
		if uerr == nil {
			var later [][]byte
			later, uerr = sdb.LoadEngineDeltas()
			for _, d := range later {
				if uerr == nil {
					uerr = eng.ApplyDelta(d)
				}
				deltaSize += len(d)
				deltas++
			}
		}
		if uerr != nil {
			_ = sdb.Close()
			if plock != nil {
				_ = plock.Close()
			}
			return nil, fmt.Errorf("dirsync: load persisted engine state: %w", uerr)
		}
	}
	savedEngine := eng.SaveVersion()
	if raw, err := sdb.LoadEngineState(kvEngineOutbox); err == nil && len(raw) > 0 {
		if uerr := eng.RestoreOutbox(raw); uerr != nil {
			_ = sdb.Close()
			if plock != nil {
				_ = plock.Close()
			}
			return nil, fmt.Errorf("dirsync: load persisted engine state: %w", uerr)
		}
	}

	m := &Manager{
		cfg:        cfg,
		backend:    backend,
		syncStore:  syncStore,
		eng:        eng,
		state:      sdb,
		blobCache:  bcache,
		lock:       plock,
		foldersMap: make(map[string]FolderConfig),

		savedEngine: savedEngine,
		engineComp:  engineComp,
		engineSize:  engineSize,
		deltaSize:   deltaSize,
		deltas:      deltas,
	}
	if err := m.SetFolders(folders); err != nil {
		_ = m.Close()
		return nil, err
	}
	return m, nil
}

// Close releases SQLite and process lock cleanly.
func (m *Manager) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	var firstErr error
	if m.state != nil {
		if err := m.state.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		m.state = nil
	}
	if m.lock != nil {
		if err := m.lock.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		m.lock = nil
	}
	return firstErr
}

func (m *Manager) DeviceID() string      { return m.eng.DeviceID() }
func (m *Manager) Engine() *hsync.Engine { return m.eng }

// SetFolders validates and configures the active folder list (rejecting overlapping local dirs or vault prefixes).
func (m *Manager) SetFolders(folders []FolderConfig) error {
	norm := make([]FolderConfig, 0, len(folders))
	byID := make(map[string]FolderConfig, len(folders))
	for _, f := range folders {
		fc := f
		if err := fc.Normalize(); err != nil {
			return err
		}
		if _, dup := byID[fc.ID]; dup {
			return fmt.Errorf("duplicate folder id %q", fc.ID)
		}
		for _, prev := range norm {
			if localDirsOverlap(prev.LocalDir, fc.LocalDir) {
				return fmt.Errorf("overlapping local directories: %q and %q", prev.LocalDir, fc.LocalDir)
			}
			if PathsOverlap(prev.RemotePrefix, fc.RemotePrefix) {
				return fmt.Errorf("overlapping vault prefixes: %q and %q", prev.RemotePrefix, fc.RemotePrefix)
			}
		}
		norm = append(norm, fc)
		byID[fc.ID] = fc
	}
	m.mu.Lock()
	m.folders = norm
	m.foldersMap = byID
	m.states = make(map[string]*folderState, len(norm))
	m.mu.Unlock()
	return nil
}

func (m *Manager) Folders() []FolderConfig {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]FolderConfig, len(m.folders))
	copy(out, m.folders)
	return out
}

func (m *Manager) selectFoldersLocked(opts SyncOptions) ([]FolderConfig, error) {
	if len(opts.FolderIDs) > 0 {
		out := make([]FolderConfig, 0, len(opts.FolderIDs))
		for _, id := range opts.FolderIDs {
			fc, ok := m.foldersMap[id]
			if !ok {
				return nil, fmt.Errorf("unknown folder %q", id)
			}
			if opts.OnlyMode != "" && fc.Mode != opts.OnlyMode {
				continue
			}
			out = append(out, fc)
		}
		return out, nil
	}
	out := make([]FolderConfig, 0, len(m.folders))
	for _, fc := range m.folders {
		if opts.OnlyMode != "" && fc.Mode != opts.OnlyMode {
			continue
		}
		out = append(out, fc)
	}
	return out, nil
}

// findLocalBlobSources looks for wanted blobs in files that are already synced on this machine.
func (m *Manager) findLocalBlobSources(wanted map[string]bool) map[string]localBlobLoc {
	out := make(map[string]localBlobLoc)
	unloaded := make(map[string]string)
	for _, fc := range m.folders {
		fs := m.states[fc.ID]
		if fs == nil {
			unloaded[fc.ID] = fc.LocalDir
			continue
		}
		for rel, e := range fs.baseline {
			for _, ex := range e.Extents {
				if _, have := out[ex.BlobHash]; wanted[ex.BlobHash] && !have {
					out[ex.BlobHash] = localBlobLoc{
						AbsPath: names.Join(fc.LocalDir, rel),
						Offset:  ex.FileOffset,
						Length:  ex.Length,
					}
				}
			}
		}
	}
	if len(unloaded) > 0 && len(out) < len(wanted) {
		for h, loc := range m.state.FindLocalBlobSources(unloaded, wanted) {
			if _, have := out[h]; !have {
				out[h] = loc
			}
		}
	}
	return out
}

// orSynced adds the packs that the journals of sync name by now to what inUse finds, except those for
// which the other devices have been told that they go away.
func (m *Manager) orSynced(inUse func(context.Context) (map[string]bool, error), told func(packID string) bool) func(context.Context) (map[string]bool, error) {
	return func(ctx context.Context) (map[string]bool, error) {
		used, err := inUse(ctx)
		if err != nil {
			return nil, err
		}
		if _, err := m.eng.PullNow(ctx); err != nil {
			return nil, fmt.Errorf("read the journals: %w", err)
		}
		for _, p := range m.eng.KnownPacks() {
			if !told(p.PackID) {
				used[p.PackID] = true
			}
		}
		return used, nil
	}
}

// publishGC saves what gc has changed in the state of sync, and tells the other devices.
func (m *Manager) publishGC(ctx context.Context) error {
	if err := m.commitLocked(commitOptions{midPass: true}); err != nil {
		return fmt.Errorf("save the state of sync: %w", err)
	}
	if _, err := m.push(ctx, hsync.PushOptions{}); err != nil {
		return fmt.Errorf("publish the changes: %w", err)
	}
	if err := m.commitLocked(commitOptions{}); err != nil {
		return fmt.Errorf("save the state of sync: %w", err)
	}
	return nil
}

// Until a pack is published, others take it for one that nothing uses, and a gc removes it after
// OrphanMinAge. Tests change this.
var uploadRecheckAge = hsync.OrphanMinAge - 24*time.Hour

// push publishes the changes. What it has published may need packs that a gc on another machine has
// removed, or is about to. It uploads the content of those again.
func (m *Manager) push(ctx context.Context, opts hsync.PushOptions) (ops int, err error) {
	for {
		waited, err := m.state.waitedPacks()
		if err != nil {
			return ops, err
		}
		had := len(waited)
		since := func() int64 { return m.cfg.NowFn().Add(-uploadRecheckAge).UnixNano() }
		for _, p := range m.eng.PendingPacksBefore(since()) {
			waited[p.PackID] = true
		}
		if len(waited) > had { // the push below may be the last thing this process does
			if err := m.state.saveWaitedPacks(waited); err != nil {
				return ops, err
			}
		}
		n, err := m.eng.PushWith(ctx, func(ctx context.Context, hashes []string) (*hsync.PackRecord, error) {
			p, err := m.repackMissingBlobs(ctx, hashes)
			if err == nil && p.CreatedNS < since() {
				waited[p.PackID] = true
			}
			return p, err
		}, opts)
		ops += n
		if err != nil {
			return ops, err
		}
		if len(waited) > 0 {
			if err := m.tombstoneLost(ctx, waited); err != nil {
				return ops, err
			}
		}
		rescued, err := m.rescueBlobs(ctx)
		if err != nil {
			return ops, err
		}
		if len(waited) > 0 {
			if err := m.state.saveWaitedPacks(map[string]bool{}); err != nil {
				return ops, err
			}
		}
		if !rescued {
			return ops, nil
		}
	}
}

// tombstoneLost tells the other devices which packs are no longer in the vault.
func (m *Manager) tombstoneLost(ctx context.Context, packs map[string]bool) error {
	gone := maps.Clone(packs)
	if err := m.keepGone(ctx, gone); err != nil {
		return err
	}
	lost := 0
	for _, p := range m.eng.KnownPacks() {
		if gone[p.PackID] && !m.eng.AnyTombstoned(map[string]bool{p.PackID: true}) {
			m.eng.TombstonePack(p.PackID)
			lost++
		}
	}
	if lost > 0 {
		log.Printf("%d packs were removed from the vault before they were published; uploading what they had again", lost)
	}
	return nil
}

// rescueBlobs uploads what this machine has of the content that only tombstoned packs have. It reports
// whether there is something to publish.
func (m *Manager) rescueBlobs(ctx context.Context) (rescued bool, err error) {
	tombstones := m.eng.Stats().TombstonedPack
	if tombstones == m.rescuedAt {
		return false, nil
	}
	if hashes := m.eng.EndangeredBlobs(); len(hashes) > 0 {
		packs, err := m.packLocalBlobs(ctx, hashes, m.cfg.TargetPackSize)
		for _, p := range packs {
			m.eng.RegisterLocalPack(p)
		}
		if err != nil {
			return false, fmt.Errorf("upload again what a gc has removed: %w", err)
		}
		rescued = len(packs) > 0
	}
	m.rescuedAt = tombstones
	return rescued, nil
}

// repackMissingBlobs recovers blobs whose cloud packs were remotely GC'd while offline
// using (1) local blob cache or (2) live local files on disk (verifying BLAKE3 hash!).
func (m *Manager) repackMissingBlobs(ctx context.Context, missingHashes []string) (*hsync.PackRecord, error) {
	packs, err := m.packLocalBlobs(ctx, missingHashes, 0)
	if err != nil {
		return nil, err
	}
	if len(packs) == 0 || packs[0].BlobCount != len(missingHashes) {
		return nil, fmt.Errorf("pre-push audit repack: some of %d blobs are not available in cache or local folders", len(missingHashes))
	}
	return &packs[0], nil
}

// packLocalBlobs uploads the blobs that this machine has, in packs of about targetSize, or in one if
// that is 0. It returns the packs it has uploaded also with an error.
func (m *Manager) packLocalBlobs(ctx context.Context, hashes []string, targetSize int64) (packs []hsync.PackRecord, err error) {
	wanted := make(map[string]bool, len(hashes))
	for _, h := range hashes {
		wanted[h] = true
	}
	localSources := m.findLocalBlobSources(wanted)

	packID := newPackID()
	var packBuf []byte
	var recs []hsync.BlobRecord
	flush := func() error {
		if len(recs) == 0 {
			return nil
		}
		rid, err := m.backend.PutPack(ctx, packID, packBuf)
		if err != nil {
			return err
		}
		for i := range recs {
			recs[i].RemoteID = rid
		}
		packs = append(packs, hsync.PackRecord{
			PackID:       packID,
			RemoteID:     rid,
			Size:         int64(len(packBuf)),
			BlobCount:    len(recs),
			CreatedNS:    m.cfg.NowFn().UnixNano(),
			OriginDevice: m.eng.DeviceID(),
			Blobs:        recs,
		})
		packID, packBuf, recs = newPackID(), nil, nil
		return nil
	}

	for _, hHex := range hashes {
		raw, ok := m.blobCache.Get(hHex)
		if !ok {
			if loc, hasLoc := localSources[hHex]; hasLoc {
				raw, ok = readVerifiedLocalBlob(loc, hHex)
			}
		}
		if !ok {
			continue
		}
		h, err := crypto.ParseHashHex(hHex)
		if err != nil {
			return packs, err
		}
		enc, flags, err := crypto.EncryptBlobWithMode(m.cfg.MasterKey, h, raw, m.cfg.Compression)
		if err != nil {
			return packs, err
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
		if targetSize > 0 && int64(len(packBuf)) >= targetSize {
			if err := flush(); err != nil {
				return packs, err
			}
		}
	}
	return packs, flush()
}

// SyncOnce executes a full deterministic sync/backup pass across selected folders.
// If any file was skipped due to mid-sync local modification (TOCTOU guard), it runs
// one bounded follow-up convergence pass automatically.
//
// With an error, it returns a report as well if anything was done before.
func (m *Manager) SyncOnce(ctx context.Context, opts SyncOptions) (*SyncReport, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	rep, needRescan, err := m.syncPassLocked(ctx, opts)
	if err != nil {
		if !reportHasActivity(rep) {
			rep = nil
		}
		return rep, err
	}
	if needRescan {
		// One immediate bounded follow-up pass to converge mid-sync local edits.
		opts2 := opts
		opts2.ForceSnapshot = false
		rep2, _, err2 := m.syncPassLocked(ctx, opts2)
		if rep2 != nil {
			rep = mergeSyncReports(rep, rep2)
		}
		if err2 != nil {
			return rep, err2
		}
	}
	return rep, nil
}

func mergeSyncReports(a, b *SyncReport) *SyncReport {
	out := &SyncReport{
		DeviceID:   b.DeviceID,
		PulledOps:  a.PulledOps + b.PulledOps,
		PushedOps:  a.PushedOps + b.PushedOps,
		Conflicts:  b.Conflicts,
		ActiveDevs: b.ActiveDevs,
	}
	byID := make(map[string]int, len(a.Folders))
	for i, f := range a.Folders {
		out.Folders = append(out.Folders, f)
		byID[f.FolderID] = i
	}
	for _, fb := range b.Folders {
		if idx, ok := byID[fb.FolderID]; ok {
			fa := &out.Folders[idx]
			fa.Error = fb.Error
			fa.LocalCreated += fb.LocalCreated
			fa.LocalModified += fb.LocalModified
			fa.LocalDeleted += fb.LocalDeleted
			fa.LocalMoved += fb.LocalMoved
			fa.LocalResolved += fb.LocalResolved
			fa.RemoteApplied += fb.RemoteApplied
			fa.RemoteDeleted += fb.RemoteDeleted
			fa.RemoteMoved += fb.RemoteMoved
			fa.Conflicts = fb.Conflicts
			fa.DeferredLocked, fa.Missed = fb.DeferredLocked, fb.Missed
			fa.resting, fa.restedAt = fb.resting, fb.restedAt
			if fb.SnapshotID != "" {
				fa.SnapshotID = fb.SnapshotID
			}
			fa.UploadedPacks += fb.UploadedPacks
			fa.UploadedBytes += fb.UploadedBytes
			fa.DedupSavedBytes += fb.DedupSavedBytes
			fa.DownloadedBytes += fb.DownloadedBytes
		} else {
			out.Folders = append(out.Folders, fb)
		}
	}
	return out
}

func reportHasActivity(rep *SyncReport) bool {
	if rep == nil {
		return false
	}
	if rep.PulledOps > 0 || rep.PushedOps > 0 {
		return true
	}
	for _, f := range rep.Folders {
		if f.DidAnything() {
			return true
		}
	}
	return false
}

// DidAnything reports whether the pass has changed anything, here or in the vault.
func (f *FolderReport) DidAnything() bool {
	return f.LocalCreated+f.LocalModified+f.LocalDeleted+f.LocalMoved+f.LocalResolved+
		f.RemoteApplied+f.RemoteDeleted+f.RemoteMoved > 0 || f.SnapshotID != ""
}

// Status returns current EngineStats (pulling optionally if requested).
func (m *Manager) Status(ctx context.Context, pullFirst bool) (*hsync.EngineStats, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if pullFirst {
		if _, err := m.eng.Pull(ctx); err != nil {
			return nil, err
		}
		_ = m.commitLocked(commitOptions{})
	}
	st := m.eng.Stats()
	return &st, nil
}

// Conflicts returns all currently projected conflict entries across the vault (optionally filtered by prefix).
func (m *Manager) Conflicts(prefixFilter string) ([]ConflictEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var normPfx string
	if prefixFilter != "" {
		var err error
		normPfx, err = NormalizeRemotePrefix(prefixFilter)
		if err != nil {
			return nil, err
		}
	}
	proj := m.eng.Project()
	out := make([]ConflictEntry, 0, len(proj.Conflicts))
	for _, c := range proj.Conflicts {
		if normPfx != "" {
			if _, inside := StripVaultPrefix(normPfx, c.Path); !inside {
				continue
			}
		}
		out = append(out, ConflictEntry{
			Path:        c.Path,
			PrimaryPath: c.PrimaryPath,
			Kind:        c.ConflictKind,
			ObjID:       c.ObjID,
			RevID:       c.HeadOpID.String(),
			Size:        c.Size,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out, nil
}

// ResolveConflict resolves a projected conflict by canonical vault path, pushes the op,
// and materializes the removal on any matching bidirectional folder.
func (m *Manager) ResolveConflict(ctx context.Context, vaultPath string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if !strings.HasPrefix(vaultPath, "/") {
		vaultPath = "/" + vaultPath
	}
	proj := m.eng.Project()
	pe, ok := proj.ByPath[vaultPath]
	if !ok || !pe.IsConflictCopy {
		return fmt.Errorf("no unresolved conflict at %q", vaultPath)
	}
	if pe.ConflictKind == "content" {
		m.eng.LocalResolveConflict(pe.ObjID, pe.HeadOpID, pe.MergedObjIDs...)
	} else {
		m.eng.KeepParents(allRemoteObjIDs(pe)...)
		m.eng.LocalDelete(allRemoteObjIDs(pe)...)
	}
	if _, err := m.push(ctx, hsync.PushOptions{}); err != nil {
		return err
	}
	return m.commitLocked(commitOptions{})
}

// WriteCheckpoint writes an encrypted compacted CRDT checkpoint to cloud.
func (m *Manager) WriteCheckpoint(ctx context.Context) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, err := m.eng.WriteCheckpoint(ctx)
	if err != nil {
		return "", err
	}
	_ = m.commitLocked(commitOptions{})
	return p, nil
}

// RunGC executes multi-device safe Gear-1 dead-pack GC (0 bytes transferred), respecting
// active device heartbeats and pinning every blob referenced by live BackupSnapshots.
func (m *Manager) RunGC(ctx context.Context, dryRun bool) (*GCReport, error) {
	return m.RunGCWithOptions(ctx, GCOptions{DryRun: dryRun, AllowRepack: false})
}

// RunGCWithOptions executes Gear-1 dead-pack GC plus optional Gear-2 zero-decrypt repack
// (compacting sparse & tiny packs and atomically rewriting affected BackupSnapshots),
// followed by orphan Merkle shard cleanup, obsolete CRDT journal pruning, and local SQLite compaction.
func (m *Manager) RunGCWithOptions(ctx context.Context, opt GCOptions) (*GCReport, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	dryRun := opt.DryRun
	grace := m.cfg.PackGrace
	if opt.GracePeriod != nil {
		grace = *opt.GracePeriod
	}
	if grace < 0 {
		grace = 0
	}

	if !dryRun {
		host, _ := os.Hostname()
		locked, unlock, err := hsync.LockGC(ctx, m.syncStore, m.cfg.MasterKey, host)
		if err != nil {
			return nil, fmt.Errorf("gc: %w", err)
		}
		defer unlock()
		ctx = locked
	}

	// In this order: whatever is uploaded from here on is not in the list.
	listed, err := m.backend.ListPacks(ctx)
	if err != nil {
		return nil, fmt.Errorf("gc: list packs: %w", err)
	}
	if !dryRun {
		if _, err := m.eng.Pull(ctx); err != nil {
			return nil, fmt.Errorf("gc pull: %w", err)
		}
	}
	vault := m.vaultReader()
	if opt.AllowRepack {
		vault.Spans = new(hsync.PackSpans)
	}
	scope := hsync.ReadScope{OldDrives: true, Devices: dryRun} // otherwise the engine has just pulled
	use, err := vault.Read(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("gc: find out what the vault uses: %w", err)
	}
	if !dryRun {
		if n, err := vault.DeleteOldVersions(ctx); err != nil {
			return nil, fmt.Errorf("gc: %w", err)
		} else if n > 0 {
			if use, err = vault.Read(ctx, scope); err != nil {
				return nil, fmt.Errorf("gc: find out what the vault uses: %w", err)
			}
		}
	}
	outside := use.Outside()

	rep := &GCReport{
		DryRun:         dryRun,
		PinnedByBackup: len(use.Backups),
	}
	gone := make(map[string]bool) // removed from the vault
	remove := func(packs []hsync.PackRef, inUse func(context.Context) (map[string]bool, error)) (int, error) {
		removed, err := vault.Remove(ctx, packs, opt.Permanent, inUse)
		for _, p := range removed {
			gone[p.PackID] = true
			rep.ReclaimedBytes += p.Size
		}
		return len(removed), err
	}

	// Gear-1: remove packs that nothing uses, without moving a byte. First those that sync knows:
	// other devices have to hear about it before.
	tombstonedAny := false
	stateChanged := false
	synced := make(map[string]bool)
	var phase1, phase2 []hsync.PackRef
	for _, pk := range m.eng.KnownPacks() {
		synced[pk.PackID] = true
		canTomb, canHard, _ := m.eng.GCPackSafety(pk.PackID, outside)
		ref := hsync.PackRef{PackID: pk.PackID, RemoteID: pk.RemoteID, Size: pk.Size}
		switch {
		case canHard:
			phase2 = append(phase2, ref)
		case canTomb:
			phase1 = append(phase1, ref)
		default:
			rep.SkippedUnsafe++
			continue
		}
		if canTomb && !dryRun {
			m.eng.TombstonePack(pk.PackID)
			tombstonedAny = true
			stateChanged = true
		}
	}
	rep.TombstonedPacks = len(phase1)

	// Then those of --snapshot-only backups of this machine, and what no machine answers for.
	own, err := m.state.ListSnapshotPacks()
	if err != nil {
		return nil, fmt.Errorf("gc: %w", err)
	}
	var dead []hsync.PackRef
	ours := make(map[string]bool, len(own))
	nowNS := m.cfg.NowFn().UnixNano()
	for _, sp := range own {
		ours[sp.PackID] = true
		switch {
		case synced[sp.PackID]:
		case outside[sp.PackID] || grace > 0 && nowNS-sp.CreatedNS < grace.Nanoseconds():
			rep.SkippedUnsafe++
		default:
			dead = append(dead, hsync.PackRef{PackID: sp.PackID, RemoteID: sp.RemoteID, Size: sp.Size})
		}
	}
	orphanAge := hsync.OrphanMinAge
	if opt.GracePeriod != nil {
		orphanAge = grace
	}
	orphans := use.Orphans(listed, func(id string) bool { return synced[id] || ours[id] }, orphanAge, m.cfg.NowFn())
	rep.OrphanPacks, rep.OrphanBytes = len(orphans.Packs), orphans.Size
	rep.OrphansRecent, rep.OrphansUnclear = orphans.Recent, orphans.Unclear

	if dryRun {
		rep.HardDeleted = len(phase2) + len(dead)
		for _, p := range slices.Concat(phase2, dead) {
			rep.ReclaimedBytes += p.Size
		}
		if opt.ScanOrphans {
			rep.ReclaimedBytes += orphans.Size
		}
	} else {
		// Phase 1 only tells the other devices. A gc removes the packs once all of them know.
		if tombstonedAny {
			if err := m.publishGC(ctx); err != nil {
				return rep, fmt.Errorf("gc: %w", err)
			}
		}
		n, err := remove(phase2, vault.Reading(scope, (*hsync.PackUse).Outside))
		rep.HardDeleted += n
		for _, p := range phase2 {
			if gone[p.PackID] {
				m.eng.MarkPackHardDeleted(p.PackID)
				stateChanged = true
			}
		}
		if err == nil {
			n, err = remove(dead, vault.Reading(scope, (*hsync.PackUse).Outside))
			rep.HardDeleted += n
		}
		if err == nil && opt.ScanOrphans {
			rep.OrphansRemoved, err = remove(orphans.Packs, m.orSynced(vault.Reading(scope, (*hsync.PackUse).All), func(string) bool { return false }))
		}
		if _, ferr := m.forgetPacks(gone); ferr != nil {
			err = errors.Join(err, fmt.Errorf("forget the removed packs: %w", ferr))
		}
		if err == nil {
			err = m.finishRepack(ctx)
		}
		if err != nil {
			return rep, fmt.Errorf("gc: %w", err)
		}
		listed = slices.DeleteFunc(listed, func(p store.SnapshotInfo) bool { return gone[strings.TrimSuffix(p.Name, ".hpk")] })
	}

	// Gear-2: Zero-decrypt defragmentation of sparse & tiny packs + atomic snapshot rewrite.
	if opt.AllowRepack {
		dChanged, derr := m.runGear2DefragLocked(ctx, opt, grace, rep, vault, listed, use.DrivesAlone())
		if derr != nil {
			return rep, derr
		}
		if dChanged {
			stateChanged = true
		}
	}

	if !dryRun {
		treeGrace := grace
		if opt.GracePeriod == nil {
			treeGrace = max(grace, foreignGrace) // they may be for a snapshot that is not published yet
		}
		n, err := vault.PruneShards(ctx, treeGrace)
		if err != nil {
			return rep, fmt.Errorf("gc: %w", err)
		}
		rep.PrunedTreeShards = n
		if !opt.SkipJournalPrune {
			if dj, dc, jerr := m.eng.PruneObsoleteJournals(ctx, grace); jerr == nil {
				rep.PrunedJournals = dj
				rep.PrunedCheckpoints = dc
			}
		}
		if dh, herr := m.eng.SweepHeartbeats(ctx, "", 8); herr == nil {
			rep.PrunedHeartbeats = dh
		}
	}

	if !dryRun && stateChanged {
		if err := m.publishGC(ctx); err != nil {
			return rep, fmt.Errorf("gc: %w", err)
		}
	}

	if !dryRun {
		m.state.CompactDB()
	}
	return rep, nil
}

// DeleteFolderBaseline removes persisted local baseline state for a folder ID (never touches LocalDir).
func DeleteFolderBaseline(dataDir, folderID string) error {
	dbPath := filepath.Join(dataDir, "dirsync", "dirsync.db")
	if _, err := os.Stat(dbPath); os.IsNotExist(err) {
		return nil
	}
	sdb, err := openStateDB(dbPath)
	if err != nil {
		return err
	}
	defer sdb.Close()
	return sdb.DeleteFolderBaseline(folderID)
}

// folderJoined reports whether this device has synced the folder before.
func folderJoined(dataDir, folderID string) bool {
	return len(readStateKV(dataDir, kvJoinedPfx+folderID)) > 0
}

// readStateKV reads a value from the state of a data directory that another process may be using.
func readStateKV(dataDir, key string) []byte {
	dbPath := filepath.Join(dataDir, "dirsync", "dirsync.db")
	if _, err := os.Stat(dbPath); err != nil {
		return nil
	}
	uri := url.URL{Scheme: "file", OmitHost: true, Path: filepath.ToSlash(dbPath), RawQuery: "mode=ro&_pragma=busy_timeout(5000)"}
	db, err := sql.Open("sqlite", uri.String())
	if err != nil {
		return nil
	}
	defer db.Close()
	raw, _ := (&stateDB{db: db}).LoadKV(key)
	return raw
}

// Registry helpers for persisting registered sync-dir & backup folders in <dataDir>/folders.json.
func FoldersConfigPath(dataDir string) string {
	return filepath.Join(dataDir, "folders.json")
}

func LoadFolderRegistry(dataDir string) ([]FolderConfig, error) {
	b, err := os.ReadFile(FoldersConfigPath(dataDir))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var list []FolderConfig
	if err := json.Unmarshal(b, &list); err != nil {
		return nil, err
	}
	return list, nil
}

func SaveFolderRegistry(dataDir string, list []FolderConfig) error {
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return err
	}
	b, err := json.MarshalIndent(list, "", "  ")
	if err != nil {
		return err
	}
	tmp := FoldersConfigPath(dataDir) + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return replaceFileAtomic(tmp, FoldersConfigPath(dataDir))
}
