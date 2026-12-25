package dirsync

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"

	"github.com/wspl/hollow/internal/meta"
	hsync "github.com/wspl/hollow/internal/sync"
)

func diskMatchesBaseline(absPath string, b *BaselineEntry) (matches bool, exists bool, err error) {
	fi, lerr := os.Lstat(absPath)
	if lerr != nil {
		if os.IsNotExist(lerr) {
			return false, false, nil
		}
		return false, false, lerr
	}
	mode := fi.Mode()
	switch b.Kind {
	case meta.KindDir:
		return mode.IsDir(), true, nil
	case meta.KindSymlink:
		if mode&os.ModeSymlink == 0 {
			return false, true, nil
		}
		t, rerr := os.Readlink(absPath)
		if rerr != nil {
			return false, true, rerr
		}
		return t == b.Target, true, nil
	case meta.KindFile:
		if !mode.IsRegular() {
			return false, true, nil
		}
		if fi.Size() != b.Size || fi.ModTime().UnixNano() != b.MtimeNS {
			return false, true, nil
		}
		if b.InoID != 0 {
			dev, ino := getFileIdentity(absPath, fi)
			if ino != 0 && (dev != b.DevID || ino != b.InoID) {
				return false, true, nil
			}
		}
		return true, true, nil
	default:
		return false, true, nil
	}
}

func baselineMatchesRemoteObj(b *BaselineEntry, pe *hsync.ProjectedEntry) bool {
	if b == nil || pe == nil || b.IsConflict || pe.IsConflictCopy || b.Kind != pe.Kind {
		return false
	}
	if b.ObjID != "" && b.ObjID == pe.ObjID {
		return true
	}
	bSet := make(map[string]bool)
	for _, id := range b.AllObjIDs() {
		bSet[id] = true
	}
	for _, id := range allRemoteObjIDs(pe) {
		if bSet[id] {
			return true
		}
	}
	return false
}

// materializeEnv is what materializeBidirectional needs from the Manager.
type materializeEnv struct {
	fetcher *blobFetcher
	// localSources finds wanted blobs in files already on this machine.
	localSources func(wanted map[string]bool) map[string]localBlobLoc
	// onDisk is the folder as the scan of this pass saw it; nil asks the filesystem instead.
	onDisk map[string]*diskEntry
	// touched reports every path this function changes on disk, with recursive set for whole trees.
	touched    func(rel string, recursive bool)
	batchBytes int64 // see batchPuts
	// plan runs before changes are made on disk, applied after all of them are in the baseline.
	plan    func(applyLog) error
	applied func() error
	// placed runs after the given paths are durably in place and recorded in the baseline.
	placed func(rels []string) error
}

func (env *materializeEnv) fillDefaults() {
	if env.localSources == nil {
		env.localSources = func(map[string]bool) map[string]localBlobLoc { return nil }
	}
	if env.touched == nil {
		env.touched = func(string, bool) {}
	}
	if env.plan == nil {
		env.plan = func(applyLog) error { return nil }
	}
	if env.applied == nil {
		env.applied = func() error { return nil }
	}
	if env.placed == nil {
		env.placed = func([]string) error { return nil }
	}
}

// materializeBidirectional safely reconciles remoteProj (restricted to fc.RemotePrefix)
// into fc.LocalDir using 5 atomic, TOCTOU-guarded phases. It returns needRescan=true if
// any file was skipped because a concurrent local modification was detected mid-sync.
func materializeBidirectional(
	ctx context.Context,
	fc FolderConfig,
	eng *hsync.Engine,
	env materializeEnv,
	baseline map[string]*BaselineEntry,
	remoteProj *hsync.Projection,
	rep *FolderReport,
) (needRescan bool, err error) {
	env.fillDefaults()
	matcher := loadFolderIgnoreMatcher(fc)
	remoteByRel := extractRemoteSubtree(remoteProj, fc.RemotePrefix)

	// On both sides: what only the baseline has would be deleted. The rules may have changed since the scan.
	untrackIgnored(baseline, matcher)
	ignored := ignoredPaths(matcher)
	for rel := range remoteByRel {
		if ignored(rel) {
			delete(remoteByRel, rel)
		}
	}
	rules, err := arrivingRules(ctx, eng, env.fetcher, baseline, remoteByRel[rulesFileName])
	if err != nil {
		return false, err
	}
	skipNewlyIgnored(baseline, remoteByRel, rules)

	// Count conflicts within this folder's prefix.
	for _, pe := range remoteByRel {
		if pe.IsConflictCopy {
			rep.Conflicts++
		}
	}

	tmpDir := filepath.Join(fc.LocalDir, stagingDirName)
	tmpCreated := false
	moves := &moveLog{root: fc.LocalDir}
	ensureTmpDir := func() error {
		if tmpCreated {
			return nil
		}
		if err := mkdirBelow(fc.LocalDir, tmpDir, 0o700); err != nil {
			return err
		}
		hideTempDir(tmpDir)
		tmpCreated = true
		return nil
	}
	defer func() {
		if tmpCreated {
			moves.finish()
			_ = os.Remove(tmpDir) // removes only if empty
		}
	}()

	// Index non-conflict remote entries by ObjID (including MergedObjIDs) for move/rename matching.
	remoteRelByObj := make(map[string]string)
	for rel, pe := range remoteByRel {
		if pe.IsConflictCopy {
			continue
		}
		for _, id := range allRemoteObjIDs(pe) {
			remoteRelByObj[id] = rel
		}
	}
	abs := func(rel string) string { return filepath.Join(fc.LocalDir, filepath.FromSlash(rel)) }

	// --- Phase A: Plan Renames & Deletions ---
	r := planRelocation(baseline, remoteByRel, remoteRelByObj)
	var remoteDirs []string
	for rel, pe := range remoteByRel {
		if pe.Kind == meta.KindDir {
			remoteDirs = append(remoteDirs, rel)
		}
	}
	sortPathsShallowFirst(remoteDirs)

	what := applyLog{Removes: r.staleLeaves, Moves: make(map[string]string)}
	staged := make(map[string]stagedMove) // by name in the staging directory
	names := make(map[string]string)      // by old path
	stage := func(kind string, mv relocated) {
		names[mv.From] = kind + randomHex(6)
		staged[names[mv.From]] = stagedMove(mv)
		what.Moves[mv.From] = mv.To
	}
	for _, mv := range r.leaves {
		stage("file_", mv)
	}
	for _, d := range r.dirs {
		if d.To == "" {
			what.Removes = append(what.Removes, d.From)
		} else {
			stage("dir_", d)
		}
	}
	for _, rel := range remoteDirs {
		if !r.kept[rel] {
			what.Places = append(what.Places, planned(rel, remoteByRel[rel]))
		}
	}
	if err := env.plan(what); err != nil {
		return needRescan, err
	}
	if len(staged) > 0 {
		if err := ensureTmpDir(); err != nil {
			return needRescan, err
		}
		if err := moves.add(staged); err != nil {
			return needRescan, err
		}
	}

	// --- Phase B: Take Away What Moves, Delete What Is Gone (bottom-up) ---
	type reloc struct {
		relocated
		tmpPath  string
		entry    *BaselineEntry
		children map[string]*BaselineEntry // of a directory, by path below it
	}
	var movedDirs, movedLeaves []*reloc
	take := func(mv relocated) {
		b := baseline[mv.From]
		oldAbs := abs(mv.From)
		matches, exists, err := diskMatchesBaseline(oldAbs, b)
		if err != nil || !matches {
			needRescan = needRescan || exists
			return
		}
		m := &reloc{relocated: mv, tmpPath: filepath.Join(tmpDir, names[mv.From]), entry: b.Clone()}
		isDir := b.Kind == meta.KindDir
		env.touched(mv.From, isDir)
		if !isDir {
			clearReadOnly(oldAbs)
		}
		if err := os.Rename(oldAbs, m.tmpPath); err != nil {
			if isLockedFileErr(err) {
				rep.DeferredLocked = append(rep.DeferredLocked, mv.From)
			} else {
				needRescan = true
			}
			return
		}
		delete(baseline, mv.From)
		if !isDir {
			movedLeaves = append(movedLeaves, m)
			return
		}
		m.children = make(map[string]*BaselineEntry)
		for rel, cb := range baseline {
			if sub, ok := strings.CutPrefix(rel, mv.From+"/"); ok {
				m.children[sub] = cb.Clone()
				delete(baseline, rel)
			}
		}
		movedDirs = append(movedDirs, m)
	}
	// forget drops a path that is gone already. If the whole disk is gone, the file is not: after the
	// disk is back it would look like a new one and undo the deletion.
	forget := func(rel string) error {
		if err := requireMarker(fc.LocalDir); err != nil {
			return err
		}
		delete(baseline, rel)
		return nil
	}

	for _, mv := range r.leaves {
		take(mv)
	}
	sort.Strings(r.staleLeaves)
	for _, rel := range r.staleLeaves {
		matches, exists, derr := diskMatchesBaseline(abs(rel), baseline[rel])
		if derr != nil {
			if isLockedFileErr(derr) {
				rep.DeferredLocked = append(rep.DeferredLocked, rel)
				continue
			}
			return needRescan, derr
		}
		if !exists {
			if err := forget(rel); err != nil {
				return needRescan, err
			}
			continue
		}
		if !matches {
			// User modified this file mid-sync while remote deleted it: preserve local edit & re-scan for Edit-Wins!
			needRescan = true
			continue
		}
		clearReadOnly(abs(rel))
		env.touched(rel, false)
		if err := os.Remove(abs(rel)); os.IsNotExist(err) {
			if err := forget(rel); err != nil {
				return needRescan, err
			}
			continue
		} else if err != nil {
			if isLockedFileErr(err) {
				rep.DeferredLocked = append(rep.DeferredLocked, rel)
				continue
			}
			return needRescan, fmt.Errorf("remove obsolete file %s: %w", rel, err)
		}
		delete(baseline, rel)
		rep.RemoteDeleted++
	}
	for _, d := range r.dirs {
		if d.To != "" {
			take(d)
			continue
		}
		// NEVER use RemoveAll: os.Remove only removes empty dirs, keeping any mid-sync untracked local files safe!
		env.touched(d.From, false)
		err := os.Remove(abs(d.From))
		if err == nil {
			delete(baseline, d.From)
			rep.RemoteDeleted++
		} else if os.IsNotExist(err) {
			if err := forget(d.From); err != nil {
				return needRescan, err
			}
		} else if isLockedFileErr(err) {
			rep.DeferredLocked = append(rep.DeferredLocked, d.From)
		} else {
			// Likely non-empty because user created a new file inside mid-sync; preserve & rescan.
			needRescan = true
		}
	}

	// --- Phase C: Place Directories (Shallowest-First) & Create Missing Ones ---
	if err := moves.placing(); err != nil {
		return needRescan, err
	}
	// put gives something back to the tree and the baseline. Its new path is taken if the user has
	// created something there a moment ago; the next pass sorts that out.
	put := func(m *reloc) error {
		rel := m.To
		env.touched(rel, m.children != nil)
		ok, err := moveInto(fc.LocalDir, m.tmpPath, rel)
		if isLockedFileErr(err) {
			rep.DeferredLocked = append(rep.DeferredLocked, rel)
			err = nil
		}
		if ok {
			rep.RemoteMoved++
		} else if err == nil {
			needRescan = true
			rel, err = putBack(fc.LocalDir, m.tmpPath, stagedMove(m.relocated))
			env.touched(rel, m.children != nil)
		}
		if err != nil {
			return err
		}
		e := m.entry
		e.RelPath = rel
		if fi, err := os.Lstat(abs(rel)); err == nil {
			e.DevID, e.InoID = getFileIdentity(abs(rel), fi)
			e.MtimeNS, e.Mode = fi.ModTime().UnixNano(), uint32(fi.Mode().Perm())
			if e.Kind != meta.KindDir {
				e.Size = fi.Size()
			}
		}
		baseline[rel] = e
		for sub, cb := range m.children {
			cb.RelPath = rel + "/" + sub
			baseline[cb.RelPath] = cb
		}
		return nil
	}
	sort.Slice(movedDirs, func(i, j int) bool {
		di, dj := pathDepth(movedDirs[i].To), pathDepth(movedDirs[j].To)
		if di != dj {
			return di < dj
		}
		return movedDirs[i].To < movedDirs[j].To
	})
	for _, m := range movedDirs {
		if err := put(m); err != nil {
			return needRescan, err
		}
	}

	var late applyLog // directories that could not be moved after all
	for _, rel := range remoteDirs {
		if r.kept[rel] && baseline[rel] == nil {
			late.Places = append(late.Places, planned(rel, remoteByRel[rel]))
		}
	}
	if err := env.plan(late); err != nil {
		return needRescan, err
	}

	// Create missing remote directories (top-down).
	for _, rel := range remoteDirs {
		pe := remoteByRel[rel]
		abs := abs(rel)
		fi, lerr := os.Lstat(abs)
		if lerr == nil {
			if !fi.IsDir() {
				// Untracked local file occupies this path mid-sync; preserve & rescan.
				needRescan = true
				continue
			}
			dev, ino := getFileIdentity(abs, fi)
			baseline[rel] = &BaselineEntry{
				RelPath:    rel,
				Kind:       meta.KindDir,
				ObjID:      pe.ObjID,
				MergedObjs: strings.Join(pe.MergedObjIDs, ","),
				Mode:       uint32(fi.Mode().Perm()),
				MtimeNS:    fi.ModTime().UnixNano(),
				DevID:      dev,
				InoID:      ino,
			}
			continue
		}
		if _, seen := env.onDisk[rel]; seen && baseline[rel] != nil {
			// Deleted since the scan. Bringing it back would undo half of a recursive delete that is
			// still running; the next scan records it as the deletion it is.
			env.touched(rel, false)
			continue
		}
		perm := os.FileMode(pe.Mode) & os.ModePerm
		if perm == 0 {
			perm = 0o755
		}
		env.touched(rel, false)
		if err := mkdirBelow(fc.LocalDir, abs, perm|0o700); err != nil {
			return needRescan, fmt.Errorf("mkdir %s: %w", rel, err)
		}
		fi, _ = os.Lstat(abs)
		dev, ino := getFileIdentity(abs, fi)
		mtime := int64(0)
		mode := uint32(perm)
		if fi != nil {
			mtime = fi.ModTime().UnixNano()
			mode = uint32(fi.Mode().Perm())
		}
		baseline[rel] = &BaselineEntry{
			RelPath:    rel,
			Kind:       meta.KindDir,
			ObjID:      pe.ObjID,
			MergedObjs: strings.Join(pe.MergedObjIDs, ","),
			Mode:       mode,
			MtimeNS:    mtime,
			DevID:      dev,
			InoID:      ino,
		}
		rep.RemoteApplied++
	}

	// --- Phase D1: Place Relocated Files/Symlinks ---
	for _, m := range movedLeaves {
		if err := put(m); err != nil {
			return needRescan, err
		}
	}

	// Later commits only cover the files they are about.
	if err := env.applied(); err != nil {
		return needRescan, err
	}

	// --- Phase D2: Determine Files & Symlinks Requiring Materialization ---
	var tasks []placeTask
	var chmods applyLog
	var chmodRels []string
	exists := func(rel, abs string) bool {
		if env.onDisk != nil {
			// A file that disappeared after the scan is a local deletion for the next pass, not a
			// reason to bring it back now.
			if _, ok := env.onDisk[rel]; ok {
				return true
			}
		}
		_, err := os.Lstat(abs)
		return err == nil
	}

	for rel, pe := range remoteByRel {
		if pe.Kind == meta.KindDir {
			continue
		}
		b := baseline[rel]
		abs := abs(rel)

		// Check if baseline + disk already satisfy pe with exact content.
		if b != nil && b.Kind == pe.Kind && b.IsConflict == pe.IsConflictCopy && b.ConflictRev == conflictRevString(pe) {
			contentSame := false
			switch pe.Kind {
			case meta.KindFile:
				contentSame = b.ContentHash == pe.ContentHash && b.Size == pe.Size
			case meta.KindSymlink:
				contentSame = b.Target == pe.Target
			}
			if contentSame {
				if exists(rel, abs) {
					// Already exact on disk; just refresh CRDT metadata pointers in baseline.
					b.ObjID = pe.ObjID
					b.HeadRev = pe.HeadOpID.String()
					b.IsConflict = pe.IsConflictCopy
					b.ConflictKind = pe.ConflictKind
					b.ConflictRev = conflictRevString(pe)
					b.Extents = cloneExtents(pe.Extents)
					if runtime.GOOS != "windows" && pe.Kind == meta.KindFile && pe.Mode != 0 && pe.Mode != b.Mode {
						if matches, _, _ := diskMatchesBaseline(abs, b); matches {
							chmods.Places = append(chmods.Places, planned(rel, pe))
							chmodRels = append(chmodRels, rel)
						}
					}
					continue
				}
			}
		}

		tasks = append(tasks, placeTask{rel: rel, pe: pe})
	}
	if len(chmodRels) > 0 {
		if err := env.plan(chmods); err != nil {
			return needRescan, err
		}
		for _, rel := range chmodRels {
			env.touched(rel, false)
			err := os.Chmod(abs(rel), os.FileMode(remoteByRel[rel].Mode)&os.ModePerm)
			if err == nil {
				baseline[rel].Mode = remoteByRel[rel].Mode & uint32(os.ModePerm)
				if fi, err := os.Lstat(abs(rel)); err == nil {
					baseline[rel].Mode = uint32(fi.Mode().Perm()) // not every filesystem keeps modes
				}
			} else if err := requireMarker(fc.LocalDir); err != nil {
				return needRescan, err
			}
		}
		if err := env.placed(chmodRels); err != nil {
			return needRescan, err
		}
	}
	if len(tasks) == 0 {
		return needRescan, nil
	}

	// Write conflict copies FIRST before replacing primary files (crash-safety invariant!).
	sort.Slice(tasks, func(i, j int) bool {
		if tasks[i].pe.IsConflictCopy != tasks[j].pe.IsConflictCopy {
			return tasks[i].pe.IsConflictCopy
		}
		return tasks[i].rel < tasks[j].rel
	})
	primaries := sort.Search(len(tasks), func(i int) bool { return !tasks[i].pe.IsConflictCopy })

	if err := ensureTmpDir(); err != nil {
		return needRescan, err
	}
	pl := newPlacer(fc, eng, env, baseline, tmpDir, rep, tasks)
	defer func() { needRescan = needRescan || pl.needRescan }()
	// A stage ends only when all of its files are durable, so no primary is replaced while the
	// version it displaces exists nowhere else.
	for _, stage := range [][]placeTask{tasks[:primaries], tasks[primaries:]} {
		for _, r := range batchPuts(len(stage), env.batchBytes, func(i int) int64 { return stage[i].pe.Size }) {
			if err := pl.placeBatch(ctx, stage[r[0]:r[1]]); err != nil {
				return needRescan, err
			}
		}
	}
	return needRescan, nil
}

// arrivingRules returns the ignore rules that the vault has and this folder will get, if there are any.
func arrivingRules(ctx context.Context, eng *hsync.Engine, fetcher *blobFetcher, baseline map[string]*BaselineEntry, pe *hsync.ProjectedEntry) ([]string, error) {
	b := baseline[rulesFileName]
	if pe == nil || pe.Kind != meta.KindFile || pe.IsConflictCopy || pe.Size > 1<<20 || b != nil && b.ContentHash == pe.ContentHash {
		return nil, nil
	}
	raw, err := fetcher.readFile(ctx, pe, eng.LookupLiveBlob)
	if err != nil {
		return nil, fmt.Errorf("read the new %s: %w", rulesFileName, err)
	}
	return readRules(bytes.NewReader(raw)), nil
}

// skipNewlyIgnored leaves out what is ignored by the rules that this pass is about to put in place.
// Otherwise a machine that joins would first get everything that has been excluded since it was synced,
// and keep it forever. What is here already is up to the next scan.
func skipNewlyIgnored(baseline map[string]*BaselineEntry, remote map[string]*hsync.ProjectedEntry, rules []string) {
	if len(rules) == 0 {
		return
	}
	here := make(map[string]bool)
	for _, b := range baseline {
		for _, id := range b.AllObjIDs() {
			here[id] = true
		}
	}
	ignored := ignoredPaths(&folderIgnoreMatcher{patterns: rules})
	for rel, pe := range remote {
		if baseline[rel] == nil && ignored(rel) && !slices.ContainsFunc(allRemoteObjIDs(pe), func(id string) bool { return here[id] }) {
			delete(remote, rel)
		}
	}
}

func cloneExtents(in []hsync.ExtentRef) []hsync.ExtentRef {
	if len(in) == 0 {
		return nil
	}
	out := make([]hsync.ExtentRef, len(in))
	copy(out, in)
	return out
}
