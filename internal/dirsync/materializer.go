package dirsync

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"syscall"

	"github.com/wspl/hollow/internal/ignore"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/names"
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
		return names.FromDisk(t) == b.Target, true, nil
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
	// touched reports every path this function changes on disk, with recursive set for whole trees.
	touched    func(rel string, recursive bool)
	batchBytes int64 // see batchPuts
	// plan runs before changes are made on disk, applied after all of them are in the baseline.
	plan    func(applyLog) error
	applied func() error
	opener  *dirOpener
	// placed runs after the given paths are durably in place and recorded in the baseline.
	placed func(rels []string) error
}

func (env *materializeEnv) fillDefaults(root string) {
	if env.localSources == nil {
		env.localSources = func(map[string]bool) map[string]localBlobLoc { return nil }
	}
	if env.touched == nil {
		env.touched = func(string, bool) {}
	}
	if env.plan == nil {
		env.plan = func(applyLog) error { return nil }
	}
	if env.opener == nil {
		env.opener = newDirOpener(root, env.plan)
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
//
// The last scan may be a moment or, in a pass that was about other folders, an interval ago. It left
// in the baseline only what was on disk. What the baseline has and the disk lacks was therefore deleted
// or moved since, and the next scan will record that; it must not be brought back here.
func materializeBidirectional(
	ctx context.Context,
	fc FolderConfig,
	eng *hsync.Engine,
	env materializeEnv,
	baseline map[string]*BaselineEntry,
	remoteProj *hsync.Projection,
	rep *FolderReport,
) (needRescan bool, err error) {
	env.fillDefaults(fc.LocalDir)
	matcher := loadFolderIgnoreMatcher(fc)
	if matcher.err != nil {
		return false, matcher.err
	}
	remoteByRel := extractRemoteSubtree(remoteProj, fc.RemotePrefix)

	// On both sides: what only the baseline has would be deleted. The rules may have changed since the scan.
	untrackIgnored(baseline, matcher)
	ignored := ignoredPaths(matcher)
	var excluded []string
	for rel := range remoteByRel {
		if ignored(rel) {
			excluded = append(excluded, rel)
		}
	}
	leaving, shared := leavingWith(fc.LocalDir, baseline, remoteByRel, excluded, matcher)
	for _, rel := range excluded {
		if !leaving[rel] {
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
	opener := env.opener
	defer func() {
		opener.close()
		if tmpCreated {
			moves.finish()
			_ = os.Remove(tmpDir) // removes only if empty
		}
	}()

	// Index non-conflict remote entries by ObjID (including MergedObjIDs) for move/rename matching.
	remoteRelByObj := make(map[string]string)
	for rel, pe := range remoteByRel {
		if pe.IsConflictCopy || shared[rel] {
			continue
		}
		for _, id := range allRemoteObjIDs(pe) {
			remoteRelByObj[id] = rel
		}
	}
	abs := func(rel string) string { return names.Join(fc.LocalDir, rel) }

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
	held := make(map[string]bool) // directories in which something stays that should not
	leave := func(rel string, err error) bool {
		if !rep.leaveUnplaced(rel, err) {
			return false
		}
		for dir := parentRel(rel); dir != "" && !held[dir]; dir = parentRel(dir) {
			held[dir] = true
		}
		return true
	}
	take := func(mv relocated) error {
		b := baseline[mv.From]
		oldAbs := abs(mv.From)
		matches, exists, err := diskMatchesBaseline(oldAbs, b)
		if leave(mv.From, err) {
			return nil
		}
		if err != nil || !matches {
			needRescan = needRescan || exists
			return nil
		}
		m := &reloc{relocated: mv, tmpPath: filepath.Join(tmpDir, names[mv.From]), entry: b.Clone()}
		isDir := b.Kind == meta.KindDir
		env.touched(mv.From, isDir)
		if err := opener.allowIn(mv.From); err != nil {
			return err
		}
		if !isDir {
			clearReadOnly(oldAbs)
		} else if err := opener.allow(mv.From); err != nil { // to put it into another directory
			return err
		}
		if err := os.Rename(oldAbs, m.tmpPath); err != nil {
			needRescan = !leave(mv.From, err) || needRescan
			return nil
		}
		delete(baseline, mv.From)
		if !isDir {
			movedLeaves = append(movedLeaves, m)
			return nil
		}
		opener.moved(mv.From, stagingDirName+"/"+names[mv.From])
		m.children = make(map[string]*BaselineEntry)
		for rel, cb := range baseline {
			if sub, ok := strings.CutPrefix(rel, mv.From+"/"); ok {
				m.children[sub] = cb.Clone()
				delete(baseline, rel)
			}
		}
		movedDirs = append(movedDirs, m)
		return nil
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
		if err := take(mv); err != nil {
			return needRescan, err
		}
	}
	sort.Strings(r.staleLeaves)
	for _, rel := range r.staleLeaves {
		matches, exists, derr := diskMatchesBaseline(abs(rel), baseline[rel])
		if derr != nil {
			if leave(rel, derr) {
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
		if err := opener.allowIn(rel); err != nil {
			return needRescan, err
		}
		clearReadOnly(abs(rel))
		env.touched(rel, false)
		if err := os.Remove(abs(rel)); os.IsNotExist(err) {
			if err := forget(rel); err != nil {
				return needRescan, err
			}
			continue
		} else if err != nil {
			if leave(rel, err) {
				continue
			}
			return needRescan, fmt.Errorf("remove obsolete file %s: %w", rel, err)
		}
		delete(baseline, rel)
		rep.RemoteDeleted++
	}
	for _, d := range r.dirs {
		if d.To != "" {
			if err := take(d); err != nil {
				return needRescan, err
			}
			continue
		}
		if held[d.From] {
			continue
		}
		// NEVER use RemoveAll: os.Remove only removes empty dirs, keeping any mid-sync untracked local files safe!
		env.touched(d.From, false)
		if err := opener.removing(d.From); err != nil {
			return needRescan, err
		}
		err := removeDir(abs(d.From))
		if err == nil || !os.IsNotExist(err) && isLeftover(abs(d.From), d.From, matcher) {
			delete(baseline, d.From)
			rep.RemoteDeleted++
		} else if os.IsNotExist(err) {
			if err := forget(d.From); err != nil {
				return needRescan, err
			}
		} else if !leave(d.From, err) {
			// Likely non-empty because user created a new file inside mid-sync; preserve & rescan.
			needRescan = true
		}
	}

	// --- Phase C: Place Directories (Shallowest-First) & Create Missing Ones ---
	if err := moves.placing(); err != nil {
		return needRescan, err
	}
	made := make(map[string]bool) // new directories that something was moved into before their turn
	// put gives something back to the tree and the baseline. Its new path is taken if the user has
	// created something there a moment ago; the next pass sorts that out.
	put := func(m *reloc) error {
		rel := m.To
		env.touched(rel, m.children != nil)
		for dir := parentRel(rel); dir != "" && baseline[dir] == nil && !made[dir]; dir = parentRel(dir) {
			if _, err := os.Lstat(abs(dir)); !os.IsNotExist(err) {
				break
			}
			made[dir] = true
		}
		if err := opener.allowIn(rel); err != nil {
			return err
		}
		if aside, ok := clearWay(fc.LocalDir, rel, matcher); ok {
			env.touched(rel, true)
			env.touched(aside, true)
		}
		ok, err := moveInto(opener, m.tmpPath, rel)
		stays := rep.leaveUnplaced(rel, err)
		if ok {
			rep.RemoteMoved++
		} else if err == nil || stays {
			needRescan = needRescan || !stays
			rel, err = putBack(opener, m.tmpPath, stagedMove(m.relocated))
			env.touched(rel, m.children != nil)
		}
		if err != nil {
			return err
		}
		e := m.entry
		e.RelPath = rel
		if fi, err := os.Lstat(abs(rel)); err == nil {
			e.DevID, e.InoID = getFileIdentity(abs(rel), fi)
			e.MtimeNS = fi.ModTime().UnixNano()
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
	noDir := make(map[string]bool) // what cannot be created; nor can anything below it
	var dirModes []string          // whose permissions are to change
	for _, rel := range remoteDirs {
		if noDir[parentRel(rel)] {
			noDir[rel] = true
			continue
		}
		pe := remoteByRel[rel]
		abs := abs(rel)
		fi, lerr := os.Lstat(abs)
		if lerr == nil {
			if !fi.IsDir() {
				// Untracked local file occupies this path mid-sync; preserve & rescan.
				if noDir[rel] = rep.denySpelling(fc.LocalDir, rel); !noDir[rel] {
					needRescan = true
				}
				continue
			}
			b := baseline[rel]
			if b != nil && b.Kind != meta.KindDir { // the user has made it a moment ago, in the place of a file
				noDir[rel], needRescan = true, true
				continue
			}
			dev, ino := getFileIdentity(abs, fi)
			e := &BaselineEntry{
				RelPath:    rel,
				Kind:       meta.KindDir,
				ObjID:      pe.ObjID,
				MergedObjs: strings.Join(pe.MergedObjIDs, ","),
				HeadRev:    dirRev(pe.Mode),
				Mode:       opener.was(rel, uint32(fi.Mode().Perm())),
				MtimeNS:    fi.ModTime().UnixNano(),
				DevID:      dev,
				InoID:      ino,
			}
			if b != nil && b.HeadRev != "" {
				e.Mode = b.Mode // if the disk has others, the next scan will find out
				if b.HeadRev != e.HeadRev {
					e.HeadRev = b.HeadRev
					dirModes = append(dirModes, rel)
				}
			} else if b == nil { // made for something else, or left here with excluded files
				e.HeadRev = dirRevPending
				if !shared[rel] { // it is excluded, and stays as it is
					dirModes = append(dirModes, rel)
					rep.RemoteApplied++
				}
			}
			baseline[rel] = e
			continue
		}
		if b := baseline[rel]; b != nil && b.Kind == meta.KindDir {
			env.touched(rel, false) // deleted since the scan
			continue
		}
		shared, _ := sharedDirMode(pe.Mode)
		perm := os.FileMode(shared) | 0o700 // read-only comes last
		env.touched(rel, false)
		if err := opener.allowIn(rel); err != nil {
			return needRescan, err
		}
		if err := mkdirBelow(fc.LocalDir, abs, perm); err != nil {
			if rep.leaveUnplaced(rel, err) {
				noDir[rel] = true
				continue
			}
			return needRescan, fmt.Errorf("mkdir %s: %w", rel, err)
		}
		if runtime.GOOS != "windows" {
			_ = os.Chmod(abs, perm) // whatever the umask is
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
			HeadRev:    dirRev(pe.Mode),
			Mode:       mode,
			MtimeNS:    mtime,
			DevID:      dev,
			InoID:      ino,
		}
		if perm != os.FileMode(shared) {
			baseline[rel].HeadRev = dirRevPending
			dirModes = append(dirModes, rel)
		}
		rep.RemoteApplied++
	}

	// --- Phase D1: Place Relocated Files/Symlinks ---
	for _, m := range movedLeaves {
		if err := put(m); err != nil {
			return needRescan, err
		}
	}

	// setDirModes is the last step: what goes into a directory has to be there before it is read-only.
	setDirModes := func() error {
		opener.close()
		if len(dirModes) == 0 || runtime.GOOS == "windows" {
			return nil
		}
		var what applyLog
		for _, rel := range dirModes {
			what.Places = append(what.Places, planned(rel, remoteByRel[rel]))
		}
		if err := env.plan(what); err != nil {
			return err
		}
		sortPathsDeepFirst(dirModes)
		for _, rel := range dirModes {
			b, rev := baseline[rel], dirRev(remoteByRel[rel].Mode)
			fi, err := os.Lstat(abs(rel))
			if b == nil || err != nil || !fi.IsDir() || uint32(fi.Mode().Perm()) != b.Mode {
				continue // changed since the scan
			}
			if mode, ok := sharedDirMode(remoteByRel[rel].Mode); ok && mode != b.Mode {
				env.touched(rel, false)
				if err := os.Chmod(abs(rel), os.FileMode(mode)); err != nil {
					if merr := requireMarker(fc.LocalDir); merr != nil {
						return merr
					}
					rep.leaveUnplaced(rel, err)
					continue
				}
				if b.HeadRev != dirRevPending {
					rep.RemoteApplied++
				}
			}
			if fi, err := os.Lstat(abs(rel)); err == nil {
				b.Mode = uint32(fi.Mode().Perm()) // not every filesystem keeps them
			}
			b.HeadRev = rev
		}
		return env.placed(dirModes)
	}

	// Later commits only cover the files they are about.
	if err := env.applied(); err != nil {
		return needRescan, err
	}

	// --- Phase D2: Determine Files & Symlinks Requiring Materialization ---
	var tasks []placeTask
	var chmods applyLog
	var chmodRels []string
	for rel, pe := range remoteByRel {
		if pe.Kind == meta.KindDir || noDir[parentRel(rel)] {
			continue
		}
		b := baseline[rel]

		// The disk has pe's content already, or had it until the user deleted it after the scan.
		if b != nil && b.Kind == pe.Kind && b.IsConflict == pe.IsConflictCopy && b.ConflictRev == conflictRevString(pe) {
			contentSame := false
			switch pe.Kind {
			case meta.KindFile:
				contentSame = b.ContentHash == pe.ContentHash && b.Size == pe.Size
			case meta.KindSymlink:
				contentSame = b.Target == pe.Target
			}
			if contentSame {
				b.is(pe)
				b.IsConflict = pe.IsConflictCopy
				b.ConflictKind = pe.ConflictKind
				b.ConflictRev = conflictRevString(pe)
				b.Extents = cloneExtents(pe.Extents)
				if runtime.GOOS != "windows" && pe.Kind == meta.KindFile && pe.Mode != 0 && pe.Mode != b.Mode {
					if matches, _, _ := diskMatchesBaseline(abs(rel), b); matches {
						chmods.Places = append(chmods.Places, planned(rel, pe))
						chmodRels = append(chmodRels, rel)
					}
				}
				continue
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
			} else if merr := requireMarker(fc.LocalDir); merr != nil {
				return needRescan, merr
			} else if !errors.Is(err, syscall.ENOTSUP) {
				rep.leaveUnplaced(rel, err)
			}
		}
		if err := env.placed(chmodRels); err != nil {
			return needRescan, err
		}
	}
	if len(tasks) == 0 {
		return needRescan, setDirModes()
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
	pl.opener, pl.matcher = opener, matcher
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
	return needRescan, setDirModes()
}

// leavingWith returns which of the excluded paths get something that is synced here now, because somebody has
// moved it there. It goes there on this machine as well. The rules are the same everywhere, so nobody syncs
// it from then on, and what was changed here last may be on no other disk. That is different for a rule of
// this machine alone, which does not want it.
//
// What this machine has there of its own stays as it is. shared are those of the paths that are directories
// here already.
func leavingWith(root string, baseline map[string]*BaselineEntry, remote map[string]*hsync.ProjectedEntry, excluded []string, matcher *folderIgnoreMatcher) (leaving, shared map[string]bool) {
	if len(excluded) == 0 {
		return nil, nil
	}
	here := make(map[string]bool)
	for _, b := range baseline {
		for _, id := range b.AllObjIDs() {
			here[id] = true
		}
	}
	ignored, unwanted := ignoredPaths(matcher), ignoredPaths(matcher.without(rulesFileName))
	leaving, shared = make(map[string]bool), make(map[string]bool)
	for _, rel := range excluded {
		if unwanted(rel) || !slices.ContainsFunc(allRemoteObjIDs(remote[rel]), func(id string) bool { return here[id] }) {
			continue
		}
		var above []string
		free := true
		for p := rel; p != "" && ignored(p) && free; p = parentRel(p) {
			above = append(above, p)
			if fi, err := os.Lstat(names.Join(root, p)); err == nil {
				if free = fi.IsDir() && remote[p] != nil && remote[p].Kind == meta.KindDir; free {
					shared[p] = true
				}
			} else if !os.IsNotExist(err) && !errors.Is(err, syscall.ENOTDIR) {
				free = false
			}
		}
		if free {
			for _, p := range above {
				leaving[p] = true
			}
		}
	}
	return leaving, shared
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
	return ignore.ReadRules(bytes.NewReader(raw))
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
