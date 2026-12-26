package dirsync

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/wspl/hollow/internal/meta"
	hsync "github.com/wspl/hollow/internal/sync"
)

// daemonHeartbeatGap spaces the heartbeats of a daemon whose vault keeps changing.
const daemonHeartbeatGap = 30 * time.Second

var uploadCommitInterval = 2 * time.Second // at least; tests set 0 for always

// passPlan narrows a pass to what the daemon knows needs attention. Without one, a pass reads all
// selected folders completely and polls the cloud.
type passPlan struct {
	scan map[string]bool // folders whose local content may have changed
	pull bool            // the cloud has news
}

func (m *Manager) syncPassLocked(ctx context.Context, opts SyncOptions) (rep *SyncReport, needRescan bool, err error) {
	allSelected, err := m.selectFoldersLocked(opts)
	if err != nil {
		return nil, false, err
	}
	defer func() {
		if err != nil {
			_ = m.commitLocked(commitOptions{}) // keep what succeeded, such as uploaded packs
		}
	}()
	incremental := opts.plan != nil
	due := func(id string) bool { return !incremental || opts.plan.scan[id] }

	reports := make([]FolderReport, len(allSelected))
	failures := make(map[string]string) // why folders are paused, unless that can be seen by looking at them
	defer func() {
		for _, fc := range allSelected {
			if failure := failures[fc.ID]; failure != "" || err == nil && due(fc.ID) {
				err = errors.Join(err, m.noteFailure(fc.ID, failure))
			}
		}
	}()
	totalPulled, pushed := 0, 0
	report := func() *SyncReport {
		st := m.eng.Stats()
		return &SyncReport{
			DeviceID:   st.DeviceID,
			PulledOps:  totalPulled,
			PushedOps:  pushed,
			Conflicts:  st.Conflicts,
			ActiveDevs: len(st.ActiveDevices),
			Folders:    reports,
		}
	}
	defer func() {
		if err != nil {
			rep = report() // of what was done until then
		}
	}()
	// paused reports whether err concerns only folder i, which then sits this pass out.
	paused := func(i int, err error) bool {
		re := rootFailure(allSelected[i], err)
		if re == nil && ctx.Err() == nil {
			if re = folderFailure(allSelected[i], err); re != nil {
				failures[allSelected[i].ID] = re.Error()
			}
		}
		if re == nil {
			return false
		}
		reports[i].Error = re.Error()
		if fs := m.states[allSelected[i].ID]; fs != nil {
			fs.settled = false
			if fs.view != nil {
				fs.view.markAll()
			}
		}
		return true
	}
	var selected []int // CRDT folders; snapshot-only ones take the low-RAM SQLite + V2 Merkle path
	allBackup := true
	for i, fc := range allSelected {
		reports[i] = FolderReport{
			FolderID:     fc.ID,
			LocalDir:     fc.LocalDir,
			RemotePrefix: fc.RemotePrefix,
			Mode:         fc.Mode,
			BackupPolicy: fc.BackupPolicy,
		}
		if fc.Mode == ModeBackup && fc.SnapshotOnly {
			if due(fc.ID) {
				if reports[i], err = m.syncSnapshotOnlyFolder(ctx, fc, opts); err != nil && !paused(i, err) {
					return nil, false, err
				}
				err = nil
			}
			continue
		}
		selected = append(selected, i)
		allBackup = allBackup && fc.Mode == ModeBackup
	}
	if len(selected) == 0 {
		return &SyncReport{DeviceID: m.eng.DeviceID(), Folders: reports}, false, nil
	}

	states := make(map[string]*folderState, len(selected))
	prePull := false
	for _, i := range selected {
		fc := allSelected[i]
		fs, err := m.folderStateLocked(fc)
		if err != nil {
			return nil, false, fmt.Errorf("load baseline %s: %w", fc.ID, err)
		}
		states[fc.ID] = fs
		// Pull before scanning on first-time folder join (empty baseline) OR one-way backup.
		if due(fc.ID) && (len(fs.baseline) == 0 || fc.Mode == ModeBackup) {
			prePull = true
		}
	}
	if !m.caughtUp {
		// The previous process may have died between two steps, or a power cut undone its last
		// commits. The vault then knows ops of this device that the local state lacks, and the disk
		// holds files that the baseline lacks. With the vault at hand, the scan recognizes both.
		prePull = true
	}

	if prePull {
		n, err := m.eng.Pull(ctx)
		if err != nil {
			return nil, false, fmt.Errorf("pre-scan cloud pull: %w", err)
		}
		totalPulled += n
		m.caughtUp = true
	}

	// 1. Scan local folders, uploading encrypted packs BEFORE recording ops that reference them.
	kv := make(map[string][]byte)
	preProj := m.eng.Project()
	for _, i := range selected {
		fc := allSelected[i]
		if !due(fc.ID) {
			continue
		}
		if err := m.scanFolderLocked(ctx, fc, states[fc.ID], preProj, opts, kv, &reports[i]); err != nil {
			if paused(i, err) {
				continue
			}
			return nil, false, err
		}
	}

	// Record changes before publishing them. If the process dies in between, whatever the user does to
	// these files until the next start is compared with what was published, not with an older state.
	if m.eng.HasPending() {
		if err := m.commitLocked(commitOptions{kv: kv, midPass: true}); err != nil {
			return nil, false, fmt.Errorf("commit dirsync state: %w", err)
		}
		kv = make(map[string][]byte)
	}

	// 2. Pull, then push (with Pre-Push Audit blob repack callback). A pass that found nothing to
	// publish and was not told about news leaves the cloud alone.
	step()
	if !incremental || opts.plan.pull || m.eng.HasPending() {
		if !(prePull && allBackup) {
			n, err := m.eng.Pull(ctx)
			if err != nil {
				return nil, false, fmt.Errorf("cloud pull: %w", err)
			}
			totalPulled += n
		}
		po := hsync.PushOptions{SkipPull: true}
		if incremental {
			po.HeartbeatMinGap = daemonHeartbeatGap
		}
		if pushed, err = m.push(ctx, po); err != nil {
			return nil, false, fmt.Errorf("cloud push: %w", err)
		}
	}

	step()

	// 3. Bring bidirectional folders in line with the vault; snapshot backup folders.
	postProj := m.eng.Project()
	treeVersion := m.eng.TreeVersion()
	observed := m.othersObserved()
	anyNeedRescan := false
	for _, i := range selected {
		fc, fs, rep := allSelected[i], states[allSelected[i].ID], &reports[i]
		if rep.Error != "" {
			continue
		}
		if incremental && fs.settled && fs.treeVersion == treeVersion && !(fc.Mode == ModeBackup && due(fc.ID)) {
			rep.Conflicts = fs.conflicts
			continue
		}
		if fc.Mode == ModeBackup {
			if err := m.snapshotBackupLocked(ctx, fc, postProj, opts, kv, rep); err != nil {
				return nil, false, err
			}
			fs.treeVersion, fs.settled = treeVersion, true
			continue
		}
		deferred := len(rep.DeferredLocked)
		fs.settled = false
		needRescan, err := m.materializeLocked(ctx, fc, fs, postProj, rep)
		if err != nil {
			if paused(i, err) {
				continue
			}
			return nil, false, fmt.Errorf("materialize %s (%s): %w", fc.ID, fc.LocalDir, err)
		}
		fs.treeVersion, fs.conflicts = treeVersion, rep.Conflicts
		if fs.settled = !needRescan && len(rep.DeferredLocked) == deferred; fs.settled {
			fs.reflects = observed
		}
		anyNeedRescan = anyNeedRescan || needRescan
		if due(fc.ID) { // otherwise rep lacks what a scan would have found
			if raw, changed, err := m.trackMissed(fc, opts, rep); err != nil {
				return nil, false, err
			} else if changed {
				kv[kvMissedPfx+fc.ID] = raw
			}
		}
	}

	// 4. Save what is left.
	if err := m.commitLocked(commitOptions{kv: kv}); err != nil {
		return nil, false, fmt.Errorf("commit dirsync state: %w", err)
	}
	for _, i := range selected {
		if err := m.checkSnapshotLocked(ctx, allSelected[i], &reports[i]); err != nil {
			return nil, false, fmt.Errorf("check the snapshot of %s: %w", allSelected[i].ID, err)
		}
	}
	return report(), anyNeedRescan, nil
}

func (m *Manager) scanFolderLocked(
	ctx context.Context,
	fc FolderConfig,
	fs *folderState,
	proj *hsync.Projection,
	opts SyncOptions,
	kv map[string][]byte,
	rep *FolderReport,
) error {
	if fc.PreHook != "" {
		if err := runFolderHook(ctx, fc, "pre", fc.PreHook, m.cfg.HookTimeout); err != nil {
			return fmt.Errorf("folder %s: %w", fc.ID, err)
		}
	}

	var stamps map[string]string
	var savedStamps []byte
	if fc.UseSQLiteConsistent() {
		stamps = make(map[string]string)
		if savedStamps, _ = m.state.LoadKV(kvSQLiteStampsPfx + fc.ID); len(savedStamps) > 0 {
			_ = json.Unmarshal(savedStamps, &stamps)
		}
	}

	scanStart := m.cfg.NowFn().UnixNano()
	batcher := newPackBatcher(m.cfg, m.eng, m.backend, m.blobCache)
	// A long upload is recorded as it goes, so that one that is killed goes on where it was.
	nextCommit := time.Now().Add(uploadCommitInterval)
	batcher.onDurable = func() error {
		begin := time.Now()
		if begin.Before(nextCommit) {
			return nil
		}
		fs.lastScanNS = scanStart
		err := m.commitLocked(commitOptions{midPass: true})
		if uploadCommitInterval > 0 {
			nextCommit = time.Now().Add(max(uploadCommitInterval, 20*time.Since(begin)))
		}
		return err
	}
	err := m.scanInto(ctx, fc, fs, batcher, stamps, proj, opts, rep)
	var flushErr error
	if err == nil {
		flushErr = batcher.Flush(ctx)
	} else {
		batcher.Abort()
	}
	var postErr error
	if fc.PostHook != "" {
		postErr = runFolderHook(ctx, fc, "post", fc.PostHook, m.cfg.HookTimeout)
	}
	switch {
	case err != nil:
		return fmt.Errorf("scan %s (%s): %w", fc.ID, fc.LocalDir, err)
	case flushErr != nil:
		return fmt.Errorf("flush packs for %s: %w", fc.ID, flushErr)
	case postErr != nil:
		return fmt.Errorf("folder %s: %w", fc.ID, postErr)
	}
	fs.lastScanNS = scanStart
	if fc.Mode == ModeBackup {
		if raw, changed, err := m.trackMissed(fc, opts, rep); err != nil {
			return err
		} else if changed {
			kv[kvMissedPfx+fc.ID] = raw
		}
	}
	if fs.view != nil {
		for _, rel := range rep.DeferredLocked {
			fs.view.mark(rel, false)
		}
	}
	if len(stamps) > 0 || len(savedStamps) > 0 {
		if raw, err := json.Marshal(stamps); err == nil && !bytes.Equal(raw, savedStamps) {
			kv[kvSQLiteStampsPfx+fc.ID] = raw
		}
	}
	rep.UploadedPacks = batcher.uploadedPacks
	rep.UploadedBytes = batcher.uploadedBytes
	rep.DedupSavedBytes = batcher.dedupSavedBytes
	return nil
}

func (m *Manager) scanInto(
	ctx context.Context,
	fc FolderConfig,
	fs *folderState,
	batcher *packBatcher,
	stamps map[string]string,
	proj *hsync.Projection,
	opts SyncOptions,
	rep *FolderReport,
) error {
	var disk map[string]*diskEntry
	var closed closedPaths
	var recheck func(rel string) (*diskEntry, error)
	var source string
	var err error
	if fc.Mode == ModeBackup {
		source, err = m.openBackupSource(fc, func(yield func(string) bool) error {
			for rel, b := range fs.baseline {
				if b.Kind != meta.KindDir && !yield(rel) {
					break
				}
			}
			return nil
		})
	} else if err = fs.openRoot(fc.LocalDir); err == nil && !fs.unmarked {
		err = recoverMoves(m.opener(fc, fs))
	}
	if err == nil && fs.joined && !fs.savedJoined {
		err = m.commitLocked(commitOptions{midPass: true}) // from now on the folder must not be missing
	}
	if err != nil {
		return err
	}
	var rules []string
	if fc.Mode == ModeBidirectional && fs.baseline[rulesFileName] == nil {
		// A folder that joins follows the rules of the others from the beginning, or it would upload what
		// they exclude.
		fetcher := newBlobFetcher(m.cfg.MasterKey, m.backend, m.blobCache, m.cfg.MaxDownloads)
		if rules, err = arrivingRules(ctx, m.eng, fetcher, fs.baseline, proj.ByPath[JoinVaultPath(fc.RemotePrefix, rulesFileName)]); err != nil {
			return err
		}
	}
	matcher := folderIgnoreMatcherWith(fc, rules)
	if matcher.err != nil {
		return matcher.err
	}
	if opts.plan == nil { // a daemon reads only what has changed, and nobody its reports
		matcher.skipped = make(map[int]*SkippedPaths)
	}
	step()
	start := time.Now()
	if fs.view != nil {
		if opts.plan == nil || fs.unmarked {
			fs.view.markAll()
		}
		disk, err = fs.view.refresh(matcher)
		closed, recheck = fs.view.closed, fs.view.recheck
	} else {
		disk, closed, err = scanDiskTree(fc.LocalDir, matcher)
	}
	fs.readCost = time.Since(start)
	if err != nil {
		return err
	}
	rep.Skipped = matcher.skippedPaths()
	if fc.Mode == ModeBidirectional && !fs.unmarked && !fs.applying.empty() {
		if err := requireMarker(fc.LocalDir); err != nil {
			return err
		}
		if err := fs.closeOpened(fc.LocalDir, disk); err != nil {
			return err
		}
		fs.settle(fc.LocalDir, disk, closed, matcher, m.cfg.ChunkSize)
		if err := m.commitLocked(commitOptions{midPass: true}); err != nil { // the next plan takes the place of the settled one
			return err
		}
	}
	if fc.Mode == ModeBackup {
		if err := confirmBackupSource(fc, source); err != nil {
			return err
		}
		if err = matcher.confirm(fc); err == nil {
			err = scanBackupOneWay(ctx, m.cfg, fc, m.eng, batcher, matcher, disk, closed, fs.baseline, stamps, proj, fs.lastScanNS, opts, rep)
		}
	} else {
		err = scanBidirectional(ctx, m.cfg, fc, m.eng, batcher, matcher, disk, closed, recheck, fs, proj, opts, rep)
	}
	if err == errNewRules && ctx.Err() == nil {
		return m.scanInto(ctx, fc, fs, batcher, stamps, proj, opts, rep)
	}
	return err
}

func (m *Manager) opener(fc FolderConfig, fs *folderState) *dirOpener {
	return newDirOpener(fc.LocalDir, func(what applyLog) error { return m.planLocked(fs, what) })
}

func (m *Manager) materializeLocked(
	ctx context.Context,
	fc FolderConfig,
	fs *folderState,
	proj *hsync.Projection,
	rep *FolderReport,
) (needRescan bool, err error) {
	if err := requireMarker(fc.LocalDir); err != nil {
		return false, err
	}
	fetcher := newBlobFetcher(m.cfg.MasterKey, m.backend, m.blobCache, m.cfg.MaxDownloads)
	env := materializeEnv{
		fetcher:      fetcher,
		opener:       m.opener(fc, fs),
		localSources: m.findLocalBlobSources,
		batchBytes:   m.cfg.placeBatchBytes,
		plan:         func(what applyLog) error { return m.planLocked(fs, what) },
		applied: func() error {
			if fs.applying.empty() {
				return nil
			}
			return m.commitLocked(commitOptions{applied: fs, midPass: true})
		},
		placed: func(rels []string) error {
			return m.commitLocked(commitOptions{placedIn: fc.ID, placed: rels, applied: fs, midPass: true})
		},
	}
	env.touched = func(rel string, recursive bool) {
		if fs.view != nil {
			fs.view.mark(rel, recursive)
		}
		step()
	}
	rules := loadFolderIgnoreMatcher(fc).patterns
	needRescan, err = materializeBidirectional(ctx, fc, m.eng, env, fs.baseline, proj, rep)
	rep.DownloadedBytes = fetcher.DownloadedBytes()
	if err != nil {
		// Leave the staging directory empty, and go on as if the process had been killed here: from the
		// saved state and its applyLog. The next scan repeats what does not work now.
		_ = recoverMoves(m.opener(fc, fs))
		if fs.view != nil {
			fs.view.markAll()
		}
		if rerr := m.reloadLocked(fc.ID, fs); rerr != nil {
			return needRescan, errors.Join(err, rerr)
		}
	} else {
		removeStaleDownloads(fc.LocalDir)
		if !fs.applying.empty() && len(fs.applying.Opened) > 0 { // most of them are closed again
			fs.applying.Opened, fs.applyingChanged = env.opener.opened, true
			needRescan = needRescan || len(env.opener.opened) > 0
		}
	}
	if !slices.Equal(rules, loadFolderIgnoreMatcher(fc).patterns) {
		needRescan = true // new rules have just arrived, and what they no longer exclude is still missing here
	}
	if needRescan && fs.view != nil {
		fs.view.markAll() // something changed while syncing; events for it may still be on their way
	}
	return needRescan, err
}

func (m *Manager) snapshotBackupLocked(
	ctx context.Context,
	fc FolderConfig,
	proj *hsync.Projection,
	opts SyncOptions,
	kv map[string][]byte,
	rep *FolderReport,
) error {
	if !fc.AutoSnapshot && !opts.ForceSnapshot {
		return nil
	}
	snap, err := buildBackupSnapshot(fc, m.eng.DeviceID(), opts.SnapshotNote, m.cfg.NowFn(), proj, m.eng)
	if err != nil {
		return fmt.Errorf("build backup snapshot for %s: %w", fc.ID, err)
	}
	prev, _ := m.state.LoadKV(kvLastTreePfx + fc.ID)
	if !opts.ForceSnapshot && len(prev) > 0 && snap.TreeHash == string(prev) {
		return nil
	}
	if _, err := hsync.PutBackupSnapshot(ctx, m.syncStore, m.cfg.MasterKey, snap); err != nil {
		return fmt.Errorf("upload backup snapshot for %s: %w", fc.ID, err)
	}
	rep.SnapshotID, rep.snapshot = snap.ID, snap
	kv[kvLastTreePfx+fc.ID] = []byte(snap.TreeHash)
	return nil
}

// checkSnapshotLocked replaces the snapshot that has just been published if a gc is removing something
// it names. A gc tells the vault what it is going to remove, and keeps what a snapshot names by the
// time it does. If that was too early for this one, what the gc has said is there now.
func (m *Manager) checkSnapshotLocked(ctx context.Context, fc FolderConfig, rep *FolderReport) error {
	snap := rep.snapshot
	rep.snapshot = nil
	for try := 0; snap != nil && try <= maxRepairs; try++ {
		if _, err := m.eng.PullNow(ctx); err != nil {
			return err
		}
		packs := make(map[string]bool)
		for _, b := range snap.Blobs {
			packs[b.PackID] = true
		}
		if !m.eng.AnyTombstoned(packs) {
			return nil
		}
		if _, err := m.push(ctx, hsync.PushOptions{SkipPull: true}); err != nil {
			return err
		}
		if err := m.commitLocked(commitOptions{}); err != nil {
			return err
		}
		next, err := buildBackupSnapshot(fc, m.eng.DeviceID(), snap.Note, m.cfg.NowFn(), m.eng.Project(), m.eng)
		if err != nil {
			return err
		}
		if _, err := hsync.PutBackupSnapshot(ctx, m.syncStore, m.cfg.MasterKey, next); err != nil {
			return err
		}
		if err := m.DeleteBackupSnapshot(ctx, snap.ID); err != nil && !errors.Is(err, hsync.ErrNoSnapshot) {
			return err
		}
		rep.SnapshotID, snap = next.ID, next
	}
	return nil
}
