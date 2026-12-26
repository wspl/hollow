package dirsync

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"iter"
	"maps"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/wspl/hollow/internal/ignore"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/names"
	hsync "github.com/wspl/hollow/internal/sync"
)

// lockIgnorePatterns are the files with which office programs mark a document as open. They hold
// nothing of it, and on Windows nobody else can read them.
var lockIgnorePatterns = []string{
	".~lock.*",
	"~$*",
}

// transientIgnorePatterns are never synced between devices: what belongs to one of them, and what
// programs write for a moment.
var transientIgnorePatterns = append([]string{
	".DS_Store",
	"Thumbs.db",
	"desktop.ini",
	"*.tmp",
	"*.swp",
	"*.swo",
}, lockIgnorePatterns...)

type folderIgnoreMatcher struct {
	rules    []string // for a folder without a .hollowignore
	patterns []string
	from     []string // where each pattern comes from
	err      error    // the rules are not complete

	skipped map[int]*SkippedPaths // by pattern; nil if nobody asks
}

// SkippedPaths is what a scan has left out because of one rule.
type SkippedPaths struct {
	Rule     string   `json:"rule"`
	From     string   `json:"from"` // "built in", ".hollowignore", or the option
	Files    int      `json:"files,omitempty"`
	Folders  int      `json:"folders,omitempty"` // each with everything in it
	Examples []string `json:"examples"`
}

const rulesFileName = ".hollowignore"

func loadFolderIgnoreMatcher(fc FolderConfig) *folderIgnoreMatcher {
	return folderIgnoreMatcherWith(fc, nil)
}

// folderIgnoreMatcherWith uses other rules if the folder has no .hollowignore.
func folderIgnoreMatcherWith(fc FolderConfig, rules []string) *folderIgnoreMatcher {
	m := &folderIgnoreMatcher{rules: rules}
	add := func(from string, patterns ...string) {
		for _, p := range patterns {
			m.patterns = append(m.patterns, p)
			m.from = append(m.from, from)
		}
	}
	if fc.Mode == ModeBackup { // everything else can matter to someone, such as the unsaved text in a *.swp
		add("built in", lockIgnorePatterns...)
	} else {
		add("built in", transientIgnorePatterns...)
	}
	if fc.IgnoreDefaults {
		add("--ignore-defaults", ignore.DefaultPatterns...)
	}
	own, have, err := ignore.ReadDir(fc.LocalDir)
	if err != nil {
		m.err = &rootError{fmt.Sprintf("cannot read its rules, and what they exclude must not be uploaded: %v", err)}
	}
	if have {
		rules = own
	}
	add(rulesFileName, rules...)
	for _, x := range fc.ExtraIgnore {
		x = strings.TrimSpace(x)
		if x != "" && !strings.HasPrefix(x, "#") {
			add("--ignore", strings.TrimSuffix(x, "/"))
		}
	}
	return m
}

// without returns the rules that come from somewhere else.
func (m *folderIgnoreMatcher) without(from string) *folderIgnoreMatcher {
	out := &folderIgnoreMatcher{}
	for i, p := range m.patterns {
		if m.from[i] != from {
			out.patterns, out.from = append(out.patterns, p), append(out.from, m.from[i])
		}
	}
	return out
}

// errNewRules says that the rules have changed during a scan, which has to begin again.
var errNewRules = errors.New("the ignore rules have changed")

// confirm returns errNewRules if these are not the rules of the folder anymore. Somebody who writes a rule
// and then deletes the files must not do so for everyone, only because a scan has begun before that.
func (m *folderIgnoreMatcher) confirm(fc FolderConfig) error {
	if now := folderIgnoreMatcherWith(fc, m.rules); now.err != nil || !slices.Equal(now.patterns, m.patterns) {
		return errNewRules
	}
	return nil
}

// Hollow's own files are left out as well, but they are not a pattern, and in no report.
const (
	notIgnored = -1
	ownFile    = -2
	notAFile   = -3
)

func (m *folderIgnoreMatcher) Match(name, relPath string) bool {
	return m.find(name, relPath) != notIgnored
}

// find returns the index of the first pattern that a path matches.
func (m *folderIgnoreMatcher) find(name, relPath string) int {
	if m == nil {
		return notIgnored
	}
	if name == stagingDirName || name == FolderMarkerName {
		return ownFile
	}
	// Always sync .hollowignore itself so ignore rules propagate across devices.
	if name == rulesFileName {
		return notIgnored
	}
	slashRel := filepath.ToSlash(relPath)
	for i, pat := range m.patterns {
		if pat == name {
			return i
		}
		if ok, _ := filepath.Match(pat, name); ok {
			return i
		}
		if strings.Contains(pat, "/") {
			if ok, _ := filepath.Match(pat, slashRel); ok {
				return i
			}
		}
	}
	return notIgnored
}

// skip is Match for a scan of the whole folder, which counts what it leaves out.
func (m *folderIgnoreMatcher) skip(name, rel string, isDir bool) bool {
	i := m.find(name, rel)
	if i != notIgnored && i != ownFile {
		m.count(i, rel, isDir)
	}
	return i != notIgnored
}

// skipSpecial counts a path that is something else, such as a socket or a Windows junction.
func (m *folderIgnoreMatcher) skipSpecial(rel string) { m.count(notAFile, rel, false) }

func (m *folderIgnoreMatcher) count(i int, rel string, isDir bool) {
	if m == nil || m.skipped == nil {
		return
	}
	s := m.skipped[i]
	if s == nil {
		s = &SkippedPaths{Rule: "not a file, folder, or symlink", From: "built in"}
		if i != notAFile {
			s.Rule, s.From = m.patterns[i], m.from[i]
		}
		m.skipped[i] = s
	}
	if isDir {
		s.Folders++
	} else {
		s.Files++
	}
	if len(s.Examples) < 3 {
		s.Examples = append(s.Examples, rel)
	}
}

// skippedPaths returns what the scan has left out, the rule with the most paths first.
func (m *folderIgnoreMatcher) skippedPaths() []SkippedPaths {
	var out []SkippedPaths
	for _, s := range m.skipped {
		out = append(out, *s)
	}
	slices.SortFunc(out, func(a, b SkippedPaths) int {
		return cmp.Or(cmp.Compare(b.Files+b.Folders, a.Files+a.Folders), strings.Compare(a.Rule, b.Rule), strings.Compare(a.From, b.From))
	})
	return out
}

type diskEntry struct {
	RelPath string
	AbsPath string
	Kind    meta.InodeKind
	Size    int64
	MtimeNS int64
	Mode    uint32
	DevID   uint64
	InoID   uint64
	Target  string
}

type fileIDKey struct {
	dev uint64
	ino uint64
}

// statDiskEntry reads one path. It returns nil without an error for what is never synced: paths that
// are gone, FIFOs, sockets, and device nodes.
func statDiskEntry(abs, rel string) (*diskEntry, error) {
	fi, err := os.Lstat(abs)
	if err != nil {
		if os.IsNotExist(err) || errors.Is(err, syscall.ENOTDIR) {
			return nil, nil
		}
		return nil, err
	}
	mode := fi.Mode()
	e := &diskEntry{RelPath: rel, AbsPath: abs, Size: fi.Size(), MtimeNS: fi.ModTime().UnixNano(), Mode: uint32(mode.Perm())}
	switch {
	case mode&os.ModeSymlink != 0:
		e.Kind = meta.KindSymlink
		if e.Target, err = os.Readlink(abs); os.IsNotExist(err) {
			return nil, nil
		} else if err != nil {
			return nil, err
		}
		e.Target = names.FromDisk(e.Target)
	case mode.IsDir():
		e.Kind = meta.KindDir
	case mode.IsRegular():
		e.Kind = meta.KindFile
	default:
		return nil, nil
	}
	e.DevID, e.InoID = getFileIdentity(abs, fi)
	if e.Mode == 0 {
		if e.Kind == meta.KindDir {
			e.Mode = 0o755
		} else {
			e.Mode = 0o644
		}
	}
	return e, nil
}

// walkDiskTree adds everything below absDir to out, keyed by path relative to the synced folder, and
// what cannot be read to closed. It fails only if absDir is the root.
func walkDiskTree(absDir, relDir string, matcher *folderIgnoreMatcher, out map[string]*diskEntry, closed closedPaths) error {
	entries, err := os.ReadDir(absDir)
	if err != nil {
		switch {
		case relDir == "":
			return err
		case !os.IsNotExist(err): // otherwise removed while walking
			closed[relDir] = err // with what could be listed
		}
	}
	for _, d := range entries {
		name := names.FromDisk(d.Name())
		rel := name
		if relDir != "" {
			rel = relDir + "/" + rel
		}
		if matcher.skip(name, rel, d.IsDir()) {
			continue
		}
		e, err := statDiskEntry(filepath.Join(absDir, d.Name()), rel)
		if err != nil {
			if relDir != "" && errors.Is(err, os.ErrPermission) {
				rel = relDir // may be listed, but not entered
			}
			closed[rel] = err
			continue
		}
		if e == nil {
			if t := d.Type(); t != 0 && t != os.ModeDir && t != os.ModeSymlink {
				matcher.skipSpecial(rel)
			}
			continue
		}
		out[rel] = e
		if e.Kind == meta.KindDir {
			if err := walkDiskTree(e.AbsPath, rel, matcher, out, closed); err != nil {
				return err
			}
		}
	}
	return nil
}

func scanDiskTree(root string, matcher *folderIgnoreMatcher) (map[string]*diskEntry, closedPaths, error) {
	out, closed := make(map[string]*diskEntry), make(closedPaths)
	if err := walkDiskTree(root, "", matcher, out, closed); err != nil {
		if os.IsNotExist(err) {
			return nil, nil, fmt.Errorf("local directory %q does not exist", root)
		}
		return nil, nil, err
	}
	return out, closed, nil
}

func pathDepth(rel string) int {
	if rel == "" {
		return 0
	}
	return strings.Count(rel, "/") + 1
}

func sortPathsShallowFirst(paths []string) {
	sort.Slice(paths, func(i, j int) bool {
		di, dj := pathDepth(paths[i]), pathDepth(paths[j])
		if di != dj {
			return di < dj
		}
		return paths[i] < paths[j]
	})
}

func sortPathsDeepFirst(paths []string) {
	sort.Slice(paths, func(i, j int) bool {
		di, dj := pathDepth(paths[i]), pathDepth(paths[j])
		if di != dj {
			return di > dj
		}
		return paths[i] > paths[j]
	})
}

// isUnsettledFile reports that a file was edited, locked, moved, or deleted while it was read. It
// is looked at again shortly; the rest of the folder does not wait for it.
func isUnsettledFile(err error) bool {
	return errors.Is(err, errFileChangedMidRead) || errors.Is(err, os.ErrNotExist) || isLockedFileErr(err)
}

// isBeingWritten reports that a file was written less than Quiescence ago, and notes when it has
// rested. The daemon waits for that, so as not to upload every state of a file that a program is still
// writing. Files can also carry a time that is far ahead of the clock, from an archive or another
// machine. That says nothing about now, and they must not wait until the clock gets there.
func (r *FolderReport) isBeingWritten(cfg Config, opts SyncOptions, mtimeNS, nowNS int64) bool {
	if !opts.UseQuiescence {
		return false
	}
	age := time.Duration(nowNS - mtimeNS)
	if age >= cfg.Quiescence || age <= -cfg.Quiescence {
		return false
	}
	r.resting++
	r.restedAt = earliest(r.restedAt, time.Now().Add(cfg.Quiescence-age+20*time.Millisecond))
	return true
}

func isRacyMtime(mtimeNS, lastScanNS, nowNS int64) bool {
	if mtimeNS == 0 {
		return true
	}
	// Classic racy-git rule: if modified within 2s of now or within 2s of last scan start,
	// filesystem mtime granularity could hide a same-size edit.
	const racyWindow = int64(2 * time.Second)
	if nowNS-mtimeNS < racyWindow && nowNS-mtimeNS > -racyWindow {
		return true
	}
	if lastScanNS > 0 {
		diff := mtimeNS - lastScanNS
		if diff < racyWindow && diff > -racyWindow {
			return true
		}
	}
	return false
}

func conflictRevString(pe *hsync.ProjectedEntry) string {
	if pe == nil || !pe.IsConflictCopy {
		return ""
	}
	return pe.HeadOpID.String()
}

func allRemoteObjIDs(pe *hsync.ProjectedEntry) []string {
	if pe == nil {
		return nil
	}
	if len(pe.MergedObjIDs) > 0 {
		return pe.MergedObjIDs
	}
	if pe.ObjID != "" {
		return []string{pe.ObjID}
	}
	return nil
}

func extractRemoteSubtree(proj *hsync.Projection, prefix string) map[string]*hsync.ProjectedEntry {
	out := make(map[string]*hsync.ProjectedEntry)
	if proj == nil {
		return out
	}
	for vpath, pe := range proj.ByPath {
		rel, inside := StripVaultPrefix(prefix, vpath)
		if !inside {
			continue
		}
		if ValidateRelPath(rel) != nil {
			continue
		}
		out[rel] = pe
	}
	return out
}

// dirResolver ensures parent directory ObjIDs exist inside CRDTState under RemotePrefix.
type dirResolver struct {
	eng         *hsync.Engine
	prefix      string
	proj        *hsync.Projection
	baseline    map[string]*BaselineEntry
	createdDirs map[string]string // canonical vault path -> ObjID
}

func newDirResolver(eng *hsync.Engine, prefix string, proj *hsync.Projection, baseline map[string]*BaselineEntry) *dirResolver {
	return &dirResolver{
		eng:         eng,
		prefix:      prefix,
		proj:        proj,
		baseline:    baseline,
		createdDirs: make(map[string]string),
	}
}

func (r *dirResolver) ensurePrefixObjID() string {
	if r.prefix == "/" {
		return hsync.RootObjID
	}
	if id, ok := r.createdDirs[r.prefix]; ok {
		return id
	}
	if r.proj != nil {
		if pe, ok := r.proj.ByPath[r.prefix]; ok && pe.Kind == meta.KindDir && pe.ObjID != "" {
			r.createdDirs[r.prefix] = pe.ObjID
			return pe.ObjID
		}
	}
	parts := strings.Split(strings.Trim(r.prefix, "/"), "/")
	curObj := hsync.RootObjID
	curPath := ""
	for _, seg := range parts {
		if curPath == "" {
			curPath = "/" + seg
		} else {
			curPath = curPath + "/" + seg
		}
		if id, ok := r.createdDirs[curPath]; ok {
			curObj = id
			continue
		}
		if r.proj != nil {
			if pe, ok := r.proj.ByPath[curPath]; ok && pe.Kind == meta.KindDir && pe.ObjID != "" {
				r.createdDirs[curPath] = pe.ObjID
				curObj = pe.ObjID
				continue
			}
		}
		newID, _ := r.eng.LocalCreateDir(curObj, seg, 0o755)
		r.createdDirs[curPath] = newID
		curObj = newID
	}
	return curObj
}

func (r *dirResolver) parentObjIDFor(relPath string) string {
	dir := path.Dir(relPath)
	if dir == "." || dir == "" {
		return r.ensurePrefixObjID()
	}
	return r.ensureRelDirObjID(dir)
}

func (r *dirResolver) ensureRelDirObjID(relDir string) string {
	if relDir == "" || relDir == "." {
		return r.ensurePrefixObjID()
	}
	vpath := JoinVaultPath(r.prefix, relDir)
	if id, ok := r.createdDirs[vpath]; ok {
		return id
	}
	if b, ok := r.baseline[relDir]; ok && b.Kind == meta.KindDir && b.ObjID != "" && r.eng.HasObj(b.ObjID) {
		r.createdDirs[vpath] = b.ObjID
		return b.ObjID
	}
	if r.proj != nil {
		if pe, ok := r.proj.ByPath[vpath]; ok && pe.Kind == meta.KindDir && pe.ObjID != "" {
			r.createdDirs[vpath] = pe.ObjID
			return pe.ObjID
		}
	}
	parentObj := r.parentObjIDFor(relDir)
	newID, _ := r.eng.LocalCreateDir(parentObj, path.Base(relDir), 0o755)
	r.createdDirs[vpath] = newID
	return newID
}

// keepCopies is about conflict copies whose file the user has deleted or moved away. They belong to it only
// as long as it is where it was: the versions of a file go with it, and a copy that has only got another
// name because of the file would take its place. But nobody has touched them. So they get to keep their
// names, as files of their own. So does a copy with a number in its name when the one without is gone.
//
// Directories that have moved are at their new places in the baseline by now, but not in the vault. origin
// has where everything in them was.
func (fs *folderState) keepCopies(eng *hsync.Engine, resolver *dirResolver, prefix string, remote map[string]*hsync.ProjectedEntry, missing map[string]*BaselineEntry, matched map[string]*diskEntry, origin map[string]string) {
	was := func(rel string) string {
		if old, ok := origin[rel]; ok {
			return old
		}
		return rel
	}
	gone := make(map[string]bool)
	for _, b := range missing {
		if b.Kind != meta.KindDir && !(b.IsConflict && b.ConflictKind == "content") {
			for _, id := range b.AllObjIDs() {
				gone[id] = true
			}
		}
	}
	var rels []string
	for rel := range matched {
		if b, pe := fs.baseline[rel], remote[was(rel)]; b != nil && (b.IsConflict || pe != nil && pe.IsConflictCopy) {
			rels = append(rels, rel)
		}
	}
	if len(rels) == 0 {
		return
	}
	sortPathsShallowFirst(rels)
	takenIn := make(map[string]string) // where the file is that an object is part of
	for rel, pe := range remote {
		if pe.Kind != meta.KindDir && !pe.IsConflictCopy {
			for _, id := range pe.MergedObjIDs {
				takenIn[id] = rel
			}
		}
	}
	lost, now := make(map[string]bool), make(map[string]string) // by where things were
	for rel := range missing {
		lost[was(rel)] = true
	}
	for rel := range matched {
		now[was(rel)] = rel
	}
	// left reports that what was at a path is not in that directory anymore, wherever the directory is.
	left := func(old string) bool {
		cur, known := now[old]
		if !known {
			return lost[old]
		}
		dir, known := now[parentRel(old)]
		return cur != joinRel(dir, path.Base(old)) || !known && parentRel(old) != ""
	}
	free := make(map[string]bool) // of copies that had the name without a number, by directory and key
	for _, olds := range []iter.Seq[string]{maps.Keys(lost), maps.Keys(now)} {
		for old := range olds {
			if key, _ := hsync.CopyKey(path.Base(old)); key != "" && left(old) {
				free[path.Join(parentRel(old), key)] = true
			}
		}
	}
	for _, rel := range rels {
		b, pe := fs.baseline[rel], remote[was(rel)]
		key, numbered := hsync.CopyKey(path.Base(rel))
		renamed := numbered && free[path.Join(parentRel(was(rel)), key)]
		kind := b.ConflictKind
		if b.Kind == meta.KindDir && pe != nil { // it is not in the books for directories
			kind = pe.ConflictKind
		}
		switch kind {
		case "content":
			head, err := hsync.ParseOpID(b.ConflictRev)
			if err != nil || !gone[b.ObjID] && !renamed {
				continue
			}
			id, version, ok := eng.DetachVersion(b.ObjID, head, resolver.parentObjIDFor(rel), path.Base(rel), b.AllObjIDs()...)
			if !ok {
				continue
			}
			b.ObjID, b.HeadRev, b.MergedObjs = id, version.String(), ""
		case "name":
			if pe == nil { // it has become the same as the file, and nobody here has seen it go yet
				if !left(takenIn[b.ObjID]) {
					continue
				}
			} else if pe.ObjID != b.ObjID || !renamed && !left(strings.TrimPrefix(strings.TrimPrefix(pe.PrimaryPath, prefix), "/")) {
				continue
			}
			eng.LocalMove(b.AllObjIDs(), resolver.parentObjIDFor(rel), path.Base(rel))
		default:
			continue
		}
		b.IsConflict, b.ConflictKind, b.ConflictRev = false, "", ""
	}
}

// scanBidirectional performs a three-way local scan of fc.LocalDir against baseline,
// detecting renames (directories and files), edits, creates, deletes, and conflict copy resolutions.
// disk is the current content of the folder. When it was kept up to date from file events instead
// of being read just now, recheck re-reads a path before its absence counts as a deletion.
func scanBidirectional(
	ctx context.Context,
	cfg Config,
	fc FolderConfig,
	eng *hsync.Engine,
	batcher *packBatcher,
	matcher *folderIgnoreMatcher,
	disk map[string]*diskEntry,
	closed closedPaths,
	recheck func(rel string) (*diskEntry, error),
	fs *folderState,
	remoteProj *hsync.Projection,
	opts SyncOptions,
	rep *FolderReport,
) error {
	baseline, lastScanNS := fs.baseline, fs.lastScanNS
	nowNS := cfg.NowFn().UnixNano()
	remoteByRel := extractRemoteSubtree(remoteProj, fc.RemotePrefix)

	// --- First-Time Non-Empty Folder Bootstrap ---
	// When baseline is empty and the vault already has files under RemotePrefix,
	// adopt identical entries with 0 uploads and mark differing files as concurrent revisions
	// so neither local nor remote data is lost.
	//
	// Later on, an untracked path that the vault already knows is a file that was put in place right
	// before a crash, or before an error, and never recorded. Identical ones are adopted as well;
	// creating them anew would leave a conflict copy next to every such file, on every device.
	bootstrapConflicts := make(map[string]*hsync.ProjectedEntry)
	unreadable := make(map[string]bool)
	joining := len(baseline) == 0 && lastScanNS == 0 // and not only empty by now
	if len(remoteByRel) > 0 {
		var diskPaths []string
		for rel := range disk {
			if _, tracked := baseline[rel]; !tracked && remoteByRel[rel] != nil {
				diskPaths = append(diskPaths, rel)
			}
		}
		sortPathsShallowFirst(diskPaths)
		for _, rel := range diskPaths {
			de := disk[rel]
			re, ok := remoteByRel[rel]
			if !ok {
				continue
			}
			if re.IsConflictCopy {
				if de.Kind == meta.KindFile && re.Kind == meta.KindFile {
					if same, mt, err := sameFile(ctx, de.AbsPath, cfg.ChunkSize, re.Size, re.ContentHash, re.Extents); err == nil && same {
						b := planned(rel, re)
						b.MtimeNS, b.Mode, b.DevID, b.InoID = mt, de.Mode, de.DevID, de.InoID
						baseline[rel] = b
					}
				}
				continue
			}
			if de.Kind != re.Kind {
				// File vs Dir mismatch: leave untracked so CRDT creates a distinct ObjID & deterministic name conflict.
				continue
			}
			switch de.Kind {
			case meta.KindDir:
				rev := dirRevPending // two users have made it, or a rule had excluded it
				if joining {
					rev = dirRev(re.Mode)
				}
				baseline[rel] = &BaselineEntry{
					RelPath:    rel,
					Kind:       meta.KindDir,
					ObjID:      re.ObjID,
					MergedObjs: strings.Join(re.MergedObjIDs, ","),
					HeadRev:    rev,
					Mode:       de.Mode,
					MtimeNS:    de.MtimeNS,
					DevID:      de.DevID,
					InoID:      de.InoID,
				}
			case meta.KindFile:
				same, mt, herr := sameFile(ctx, de.AbsPath, cfg.ChunkSize, re.Size, re.ContentHash, re.Extents)
				if herr != nil {
					if rep.leaveOut(rel, de.AbsPath, herr) {
						unreadable[rel] = true
						continue
					}
					return herr
				}
				if same {
					b := planned(rel, re)
					b.MtimeNS, b.Mode, b.DevID, b.InoID = mt, de.Mode, de.DevID, de.InoID
					baseline[rel] = b
				} else if joining {
					bootstrapConflicts[rel] = re
				}
			case meta.KindSymlink:
				if de.Target == re.Target {
					b := planned(rel, re)
					b.MtimeNS, b.Mode, b.DevID, b.InoID = de.MtimeNS, de.Mode, de.DevID, de.InoID
					baseline[rel] = b
				} else if joining {
					bootstrapConflicts[rel] = re
				}
			}
		}
	}

	untrackIgnored(baseline, matcher)

	resolver := newDirResolver(eng, fc.RemotePrefix, remoteProj, baseline)

	// Partition baseline vs disk into missing, untracked, and matched.
	missing := make(map[string]*BaselineEntry)
	untracked := make(map[string]*diskEntry)
	matched := make(map[string]*diskEntry)

	for rel, b := range baseline {
		de, ok := disk[rel]
		if !ok && !closed.covers(rel) && recheck != nil {
			var err error
			if de, err = recheck(rel); err != nil {
				closed[rel] = err
			}
			ok = de != nil
		}
		if !ok && closed.covers(rel) {
			continue // as far as anyone knows, nothing has changed
		}
		if !ok || de.Kind != b.Kind {
			missing[rel] = b
		} else {
			matched[rel] = de
		}
	}
	if len(missing) > 0 {
		if err := matcher.confirm(fc); err != nil {
			return err
		}
	}
	for rel, de := range disk {
		if _, ok := matched[rel]; !ok && !unreadable[rel] {
			untracked[rel] = de
		}
	}
	rep.denyClosed(closed)

	if len(missing) > 0 || fs.unmarked {
		if err := fs.confirmRoot(fc.LocalDir, missing, matched); err != nil {
			return err
		}
	}

	keepParents := func() {
		var leaving []string
		for rel, b := range missing {
			if missing[parentRel(rel)] == nil && !(b.IsConflict && b.ConflictKind == "content") {
				leaving = append(leaving, b.AllObjIDs()...)
			}
		}
		eng.KeepParents(leaving...)
	}
	keepParents()

	// untrack forgets a missing entry, but not what has been found to have taken its path.
	untrack := func(rel string, b *BaselineEntry) {
		if baseline[rel] == b {
			delete(baseline, rel)
		}
	}

	// --- Step A: Special handling for deleted or in-place-edited content conflict copies ---
	resolvedPrimaryRevs := make(map[string][]hsync.OpID)
	for rel, b := range missing {
		if b.IsConflict && b.ConflictKind == "content" && b.ConflictRev != "" {
			if dropID, perr := hsync.ParseOpID(b.ConflictRev); perr == nil && !dropID.IsZero() {
				eng.LocalResolveConflict(b.ObjID, dropID, b.AllObjIDs()...)
				resolvedPrimaryRevs[b.ObjID] = append(resolvedPrimaryRevs[b.ObjID], dropID)
				rep.LocalResolved++
			}
			delete(missing, rel)
			delete(baseline, rel)
		}
	}
	for rel, de := range matched {
		b := baseline[rel]
		if b == nil || !b.IsConflict || b.ConflictKind != "content" {
			continue
		}
		if de.Kind != meta.KindFile {
			continue
		}
		// Permissions belong to the file, not to one of its versions: they would change those of the other one.
		same := runtime.GOOS == "windows" || de.Mode == b.Mode || b.Mode == 0
		if same {
			if de.Size == b.Size && de.MtimeNS == b.MtimeNS && !isRacyMtime(de.MtimeNS, lastScanNS, nowNS) {
				continue
			}
			var herr error
			if same, _, herr = sameFile(ctx, de.AbsPath, cfg.ChunkSize, b.Size, b.ContentHash, b.Extents); herr != nil {
				if rep.leaveOut(rel, de.AbsPath, herr) {
					delete(matched, rel)
					continue
				}
				return herr
			}
		}
		if !same {
			// User edited a conflict copy in place: resolve old conflict head and promote to standalone file!
			if dropID, perr := hsync.ParseOpID(b.ConflictRev); perr == nil && !dropID.IsZero() {
				eng.LocalResolveConflict(b.ObjID, dropID, b.AllObjIDs()...)
				rep.LocalResolved++
			}
			delete(matched, rel)
			delete(baseline, rel)
			untracked[rel] = de
		}
	}

	// --- Step B1: Directory Move/Rename Detection (Top-Down) ---
	missingDirByID := make(map[fileIDKey]string)
	for rel, b := range missing {
		if b.Kind == meta.KindDir && !b.IsConflict && b.InoID != 0 {
			missingDirByID[fileIDKey{dev: b.DevID, ino: b.InoID}] = rel
		}
	}

	untrackedDirPaths := make([]string, 0)
	untrackedDirIDs := make(map[fileIDKey]bool)
	for rel, de := range untracked {
		if de.Kind == meta.KindDir {
			untrackedDirPaths = append(untrackedDirPaths, rel)
			if de.InoID != 0 {
				untrackedDirIDs[fileIDKey{dev: de.DevID, ino: de.InoID}] = true
			}
		}
	}
	sortPathsShallowFirst(untrackedDirPaths)

	origin := make(map[string]string) // where things in directories that have moved were
	remapMovedDir := func(oldDir, newDir string, newDiskDir *diskEntry) {
		oldEntry := missing[oldDir]
		delete(missing, oldDir)
		delete(untracked, newDir)

		parentObj := resolver.parentObjIDFor(newDir)
		moveIDs := oldEntry.AllObjIDs()
		var trackedIDs []string
		for _, id := range moveIDs {
			if eng.HasObj(id) {
				trackedIDs = append(trackedIDs, id)
			}
		}
		if len(trackedIDs) > 0 {
			eng.LocalMove(trackedIDs, parentObj, path.Base(newDir))
			rep.LocalMoved++
		}

		// Remap the directory itself and all its baseline descendants from oldDir/* -> newDir/*.
		oldPfx := oldDir + "/"
		type remapItem struct {
			oldRel string
			newRel string
			entry  *BaselineEntry
		}
		var toRemap []remapItem
		for rel, b := range baseline {
			if rel == oldDir {
				cp := b.Clone()
				cp.RelPath = newDir
				cp.MtimeNS = newDiskDir.MtimeNS
				cp.DevID = newDiskDir.DevID
				cp.InoID = newDiskDir.InoID
				toRemap = append(toRemap, remapItem{oldRel: rel, newRel: newDir, entry: cp})
			} else if strings.HasPrefix(rel, oldPfx) {
				cp := b.Clone()
				cp.RelPath = newDir + "/" + strings.TrimPrefix(rel, oldPfx)
				toRemap = append(toRemap, remapItem{oldRel: rel, newRel: cp.RelPath, entry: cp})
			}
		}
		olds := make([]string, len(toRemap))
		for i, it := range toRemap {
			olds[i] = it.oldRel
			if o, ok := origin[it.oldRel]; ok {
				olds[i] = o
			}
			delete(origin, it.oldRel)
			delete(baseline, it.oldRel)
			delete(missing, it.oldRel)
			delete(matched, it.oldRel)
		}
		for i, it := range toRemap {
			origin[it.newRel] = olds[i]
			baseline[it.newRel] = it.entry
			if de, ok := disk[it.newRel]; ok && de.Kind == it.entry.Kind {
				matched[it.newRel] = de
				delete(untracked, it.newRel)
			} else if it.newRel != newDir && !closed.covers(it.newRel) {
				missing[it.newRel] = it.entry
			} else {
				delete(missing, it.newRel)
			}
		}
		clear(missingDirByID)
		for rel, b := range missing {
			if b.Kind == meta.KindDir && !b.IsConflict && b.InoID != 0 {
				missingDirByID[fileIDKey{dev: b.DevID, ino: b.InoID}] = rel
			}
		}
	}

	// Anything else is new. It is created before what is below it looks for its parent; the vault would
	// get two objects for the same directory otherwise, and a rename would take only one of them along.
	left := leftovers(untrackedDirPaths, disk, closed, matcher)
	createDir := func(rel string, de *diskEntry) {
		if left[rel] {
			delete(untracked, rel)
			return
		}
		mode, _ := sharedDirMode(de.Mode)
		objID, _ := eng.LocalCreateDir(resolver.parentObjIDFor(rel), path.Base(rel), mode)
		baseline[rel] = &BaselineEntry{
			RelPath: rel,
			Kind:    meta.KindDir,
			ObjID:   objID,
			HeadRev: dirRev(mode),
			Mode:    de.Mode,
			MtimeNS: de.MtimeNS,
			DevID:   de.DevID,
			InoID:   de.InoID,
		}
		delete(untracked, rel)
		rep.LocalCreated++
	}

	for _, newDir := range untrackedDirPaths {
		de, stillUntracked := untracked[newDir]
		if !stillUntracked || de.Kind != meta.KindDir {
			continue
		}
		// Stage 1: Exact OS (dev, ino) match
		if de.InoID != 0 {
			if oldDir, ok := missingDirByID[fileIDKey{dev: de.DevID, ino: de.InoID}]; ok {
				if _, stillMissing := missing[oldDir]; stillMissing {
					remapMovedDir(oldDir, newDir, de)
					continue
				}
			}
		}
		// Stage 2: Child-inode overlap heuristic (handles cross-volume / copy-delete dir moves)
		newPrefix := newDir + "/"
		newChildInos := make(map[fileIDKey]bool)
		newChildNames := make(map[string]int64)
		for rel, cde := range untracked {
			if strings.HasPrefix(rel, newPrefix) && cde.Kind == meta.KindFile {
				if cde.InoID != 0 {
					newChildInos[fileIDKey{dev: cde.DevID, ino: cde.InoID}] = true
				}
				newChildNames[strings.TrimPrefix(rel, newPrefix)] = cde.Size
			}
		}
		if len(newChildNames) == 0 {
			createDir(newDir, de)
			continue
		}
		bestOld := ""
		bestScore := 0
		for oldDir, ob := range missing {
			if ob.Kind != meta.KindDir || ob.IsConflict || untrackedDirIDs[fileIDKey{dev: ob.DevID, ino: ob.InoID}] {
				continue // the last one is somewhere below newDir, or its turn is still to come
			}
			oldPrefix := oldDir + "/"
			totalOld := 0
			hits := 0
			for rel, cb := range missing {
				if strings.HasPrefix(rel, oldPrefix) && cb.Kind == meta.KindFile {
					totalOld++
					sub := strings.TrimPrefix(rel, oldPrefix)
					if cb.InoID != 0 && newChildInos[fileIDKey{dev: cb.DevID, ino: cb.InoID}] {
						hits++
					} else if sz, ok := newChildNames[sub]; ok && sz == cb.Size && sz > 0 {
						hits++
					}
				}
			}
			if totalOld > 0 && hits > 0 && hits*2 >= totalOld && hits > bestScore {
				bestScore = hits
				bestOld = oldDir
			}
		}
		if bestOld != "" {
			remapMovedDir(bestOld, newDir, de)
		} else {
			createDir(newDir, de)
		}
	}

	keepParents() // of what was missing in directories that have moved, too
	fs.keepCopies(eng, resolver, "/"+strings.Trim(fc.RemotePrefix, "/"), remoteByRel, missing, matched, origin)

	// --- Step B3: File / Symlink Move Detection ---
	missingFileByID := make(map[fileIDKey]string)
	missingFileByHash := make(map[string][]string)
	for rel, b := range missing {
		if b.IsConflict {
			continue
		}
		if b.Kind == meta.KindFile || b.Kind == meta.KindSymlink {
			if b.InoID != 0 {
				missingFileByID[fileIDKey{dev: b.DevID, ino: b.InoID}] = rel
			}
			if b.Kind == meta.KindFile && b.Size > 0 && b.ContentHash != "" {
				missingFileByHash[b.ContentHash] = append(missingFileByHash[b.ContentHash], rel)
			}
		}
	}

	untrackedFiles := make([]string, 0)
	for rel, de := range untracked {
		if de.Kind == meta.KindFile || de.Kind == meta.KindSymlink {
			untrackedFiles = append(untrackedFiles, rel)
		}
	}
	sort.Strings(untrackedFiles)

	// Stage 1: Exact (dev, ino) file/symlink move
	for _, newRel := range untrackedFiles {
		de, ok := untracked[newRel]
		if !ok || de.InoID == 0 {
			continue
		}
		oldRel, found := missingFileByID[fileIDKey{dev: de.DevID, ino: de.InoID}]
		if !found {
			continue
		}
		oldB, stillMissing := missing[oldRel]
		if !stillMissing || oldB.Kind != de.Kind {
			continue
		}
		parentObj := resolver.parentObjIDFor(newRel)
		if eng.HasObj(oldB.ObjID) {
			eng.LocalMove(oldB.AllObjIDs(), parentObj, path.Base(newRel))
			rep.LocalMoved++
		}
		cp := oldB.Clone()
		cp.RelPath = newRel
		delete(missing, oldRel)
		untrack(oldRel, oldB)
		delete(untracked, newRel)
		baseline[newRel] = cp
		matched[newRel] = de // falls through to Step D in case content was ALSO edited after move!
	}

	// Stage 2: Unique content-hash file move (for cross-volume or copy-then-delete moves)
	if len(missingFileByHash) > 0 {
		untrackedByHash := make(map[string][]string)
		for rel, de := range untracked {
			if de.Kind != meta.KindFile || de.Size == 0 {
				continue
			}
			if _, isBoot := bootstrapConflicts[rel]; isBoot {
				continue
			}
			sizeMatch := false
			for _, mb := range missing {
				if mb.Kind == meta.KindFile && !mb.IsConflict && mb.Size == de.Size {
					sizeMatch = true
					break
				}
			}
			if !sizeMatch {
				continue
			}
			_, ch, _, _, herr := hashFileOnly(de.AbsPath, cfg.ChunkSize)
			if herr != nil {
				continue
			}
			untrackedByHash[ch] = append(untrackedByHash[ch], rel)
		}
		for ch, newRels := range untrackedByHash {
			if len(newRels) != 1 {
				continue
			}
			oldRels := missingFileByHash[ch]
			if len(oldRels) != 1 {
				continue
			}
			oldRel, newRel := oldRels[0], newRels[0]
			oldB, okOld := missing[oldRel]
			de, okNew := untracked[newRel]
			if !okOld || !okNew {
				continue
			}
			parentObj := resolver.parentObjIDFor(newRel)
			if eng.HasObj(oldB.ObjID) {
				eng.LocalMove(oldB.AllObjIDs(), parentObj, path.Base(newRel))
				rep.LocalMoved++
			}
			cp := oldB.Clone()
			cp.RelPath = newRel
			cp.MtimeNS = de.MtimeNS // Step D compares the mode
			cp.DevID = de.DevID
			cp.InoID = de.InoID
			delete(missing, oldRel)
			untrack(oldRel, oldB)
			delete(untracked, newRel)
			baseline[newRel] = cp
			matched[newRel] = de
		}
	}

	// --- Step C: Process Remaining Local Deletions ---
	//
	// An object can be tracked at two paths: a pass had put a remote rename into effect but died before
	// recording it, and the new path was recognized above. The old path being gone is no deletion then.
	present := make(map[string]bool)
	for rel, b := range baseline {
		if missing[rel] != b && !b.IsConflict {
			for _, id := range b.AllObjIDs() {
				present[id] = true
			}
		}
	}
	deletedDirs := make(map[string]bool)
	missingPaths := make([]string, 0, len(missing))
	for rel, b := range missing {
		missingPaths = append(missingPaths, rel)
		if b.Kind == meta.KindDir && !slices.ContainsFunc(b.AllObjIDs(), func(id string) bool { return present[id] }) {
			deletedDirs[rel] = true
		}
	}
	sortPathsShallowFirst(missingPaths)

	hasDeletedAncestor := func(rel string) bool {
		cur := path.Dir(rel)
		for cur != "." && cur != "" && cur != "/" {
			if deletedDirs[cur] {
				return true
			}
			cur = path.Dir(cur)
		}
		return false
	}

	// isReflected tells whether the vault holds nothing under a deleted path that was not on disk.
	var isReflected func(rel string, pe *hsync.ProjectedEntry) bool
	isReflected = func(rel string, pe *hsync.ProjectedEntry) bool {
		b := missing[rel]
		if b == nil || pe == nil || pe.Kind != b.Kind || pe.ObjID != b.ObjID {
			return false
		}
		if slices.ContainsFunc(pe.MergedObjIDs, func(id string) bool { return !slices.Contains(b.AllObjIDs(), id) }) {
			return false
		}
		if pe.Kind != meta.KindDir { // another version can be on its way here as a conflict copy
			return pe.HeadOpID.String() == b.HeadRev && eng.Versions(b.ObjID) <= 1
		}
		for _, child := range remoteProj.Children[pe.Path] {
			if !isReflected(path.Join(rel, child.Name), child) {
				return false
			}
		}
		return true
	}

	for _, rel := range missingPaths {
		b := missing[rel]
		untrack(rel, b)
		if hasDeletedAncestor(rel) {
			continue
		}
		ids := b.AllObjIDs()
		var tracked []string
		for _, id := range ids {
			if eng.HasObj(id) && (b.IsConflict || !present[id]) {
				tracked = append(tracked, id)
			}
		}
		if len(tracked) > 0 {
			if isReflected(rel, remoteByRel[rel]) {
				eng.LocalDelete(tracked...)
			} else {
				eng.LocalDeleteSeen(fs.reflects, tracked...)
			}
			rep.LocalDeleted++
		}
	}

	// --- Step D: Process Matched Files & Symlinks (Modifications & Metadata) ---
	matchedPaths := make([]string, 0, len(matched))
	for rel := range matched {
		matchedPaths = append(matchedPaths, rel)
	}
	sort.Strings(matchedPaths)

	for _, rel := range matchedPaths {
		if err := ctx.Err(); err != nil {
			return err
		}
		de := matched[rel]
		b := baseline[rel]
		if b == nil {
			continue
		}
		if b.Kind == meta.KindDir {
			if mode, ok := sharedDirMode(de.Mode); ok && runtime.GOOS != "windows" && de.Mode != b.Mode && !b.IsConflict && eng.HasObj(b.ObjID) {
				eng.LocalChmod(b.ObjID, mode, de.MtimeNS)
				b.Mode, b.HeadRev = de.Mode, dirRev(mode)
				rep.LocalModified++
			}
			continue
		}
		if (de.Size != b.Size || de.MtimeNS != b.MtimeNS) && rep.isBeingWritten(cfg, opts, de.MtimeNS, nowNS) {
			rep.DeferredLocked = append(rep.DeferredLocked, rel)
			continue
		}
		switch de.Kind {
		case meta.KindSymlink:
			if de.Target == b.Target {
				b.MtimeNS = de.MtimeNS
				b.DevID = de.DevID
				b.InoID = de.InoID
				continue
			}
			var parents []hsync.OpID
			if parsed, perr := hsync.ParseOpID(b.HeadRev); perr == nil && !parsed.IsZero() {
				parents = []hsync.OpID{parsed}
			}
			putOp := eng.LocalPutSymlink(b.ObjID, parents, de.Target, de.Mode, de.MtimeNS, b.AllObjIDs()...)
			b.HeadRev = putOp.ID.String()
			b.Target = de.Target
			b.ContentHash = putOp.ContentHash
			b.MtimeNS = de.MtimeNS
			b.Mode = de.Mode
			b.DevID = de.DevID
			b.InoID = de.InoID
			rep.LocalModified++

		case meta.KindFile:
			statUnchanged := de.Size == b.Size && de.MtimeNS == b.MtimeNS
			racy := isRacyMtime(de.MtimeNS, lastScanNS, nowNS)
			sameContent := func(mt int64) {
				b.MtimeNS, b.DevID, b.InoID = mt, de.DevID, de.InoID
				if runtime.GOOS != "windows" && de.Mode != b.Mode && eng.HasObj(b.ObjID) {
					eng.LocalChmod(b.ObjID, de.Mode, mt, b.AllObjIDs()...)
					b.Mode = de.Mode
				}
			}
			if statUnchanged && !racy {
				sameContent(de.MtimeNS)
				continue
			}
			if statUnchanged && racy {
				same, _, herr := sameFile(ctx, de.AbsPath, cfg.ChunkSize, b.Size, b.ContentHash, b.Extents)
				if herr != nil {
					if rep.leaveOut(rel, de.AbsPath, herr) {
						continue
					}
					return herr
				}
				if same {
					sameContent(de.MtimeNS)
					continue
				}
			}

			exts, ch, sz, mt, serr := batcher.StageFile(ctx, de.AbsPath, rel, nil)
			if serr != nil {
				if rep.leaveOut(rel, de.AbsPath, serr) {
					continue
				}
				return serr
			}
			if stagedSame(ctx, de.AbsPath, b, sz, ch, exts) {
				sameContent(mt)
				continue
			}

			record := func(headRev string) {
				b.HeadRev = headRev
				b.Size = sz
				b.MtimeNS = mt
				b.Mode = de.Mode
				b.DevID = de.DevID
				b.InoID = de.InoID
				b.ContentHash = ch
				b.Extents = exts
			}
			if re := remoteByRel[rel]; re != nil && !b.IsConflict && !re.IsConflictCopy && slices.Contains(allRemoteObjIDs(re), b.ObjID) && re.ContentHash == ch {
				// This revision came from the vault and was put in place, but never recorded.
				b.is(re)
				record(b.HeadRev)
				continue
			}
			batcher.WhenDurable(func() {
				var parents []hsync.OpID
				if parsed, perr := hsync.ParseOpID(b.HeadRev); perr == nil && !parsed.IsZero() {
					parents = append(parents, parsed)
				}
				parents = append(parents, resolvedPrimaryRevs[b.ObjID]...)
				putOp := eng.LocalPutContent(b.ObjID, parents, de.Mode, sz, mt, exts, b.AllObjIDs()...)
				record(putOp.ID.String())
				rep.LocalModified++
			})
		}
	}

	// --- Step E: Process Remaining Untracked Files & Symlinks (New Creates & Bootstrap Conflicts) ---
	remUntracked := make([]string, 0, len(untracked))
	for rel := range untracked {
		remUntracked = append(remUntracked, rel)
	}
	sort.Strings(remUntracked)

	for _, rel := range remUntracked {
		de := untracked[rel]
		if de.Kind == meta.KindDir {
			continue
		}
		if rep.isBeingWritten(cfg, opts, de.MtimeNS, nowNS) {
			rep.DeferredLocked = append(rep.DeferredLocked, rel)
			continue
		}
		switch de.Kind {
		case meta.KindSymlink:
			if bootRe, isBoot := bootstrapConflicts[rel]; isBoot {
				putOp := eng.LocalPutSymlink(bootRe.ObjID, []hsync.OpID{}, de.Target, de.Mode, de.MtimeNS)
				baseline[rel] = &BaselineEntry{
					RelPath:     rel,
					Kind:        meta.KindSymlink,
					ObjID:       bootRe.ObjID,
					HeadRev:     putOp.ID.String(),
					Mode:        de.Mode,
					MtimeNS:     de.MtimeNS,
					DevID:       de.DevID,
					InoID:       de.InoID,
					Target:      de.Target,
					ContentHash: putOp.ContentHash,
				}
			} else {
				parentObj := resolver.parentObjIDFor(rel)
				objID, _, putOp := eng.LocalCreateSymlinkWithID("", parentObj, path.Base(rel), de.Target, de.Mode, de.MtimeNS)
				baseline[rel] = &BaselineEntry{
					RelPath:     rel,
					Kind:        meta.KindSymlink,
					ObjID:       objID,
					HeadRev:     putOp.ID.String(),
					Mode:        de.Mode,
					MtimeNS:     de.MtimeNS,
					DevID:       de.DevID,
					InoID:       de.InoID,
					Target:      de.Target,
					ContentHash: putOp.ContentHash,
				}
			}
			rep.LocalCreated++

		case meta.KindFile:
			exts, ch, sz, mt, serr := batcher.StageFile(ctx, de.AbsPath, rel, nil)
			if serr != nil {
				if rep.leaveOut(rel, de.AbsPath, serr) {
					continue
				}
				return serr
			}
			batcher.WhenDurable(func() {
				var objID, headRev string
				if bootRe, isBoot := bootstrapConflicts[rel]; isBoot {
					objID = bootRe.ObjID
					headRev = eng.LocalPutContent(objID, []hsync.OpID{}, de.Mode, sz, mt, exts).ID.String()
				} else {
					var putOp hsync.Op
					objID, _, putOp = eng.LocalCreateAndPutFile(resolver.parentObjIDFor(rel), path.Base(rel), de.Mode, sz, mt, exts)
					headRev = putOp.ID.String()
				}
				baseline[rel] = &BaselineEntry{
					RelPath:     rel,
					Kind:        meta.KindFile,
					ObjID:       objID,
					HeadRev:     headRev,
					Size:        sz,
					MtimeNS:     mt,
					Mode:        de.Mode,
					DevID:       de.DevID,
					InoID:       de.InoID,
					ContentHash: ch,
					Extents:     exts,
				}
				rep.LocalCreated++
			})
		}
	}

	return nil
}

// scanBackupOneWay pushes LocalDir -> RemotePrefix as the authoritative source of truth.
// It NEVER modifies, creates, or deletes anything inside LocalDir.
func scanBackupOneWay(
	ctx context.Context,
	cfg Config,
	fc FolderConfig,
	eng *hsync.Engine,
	batcher *packBatcher,
	matcher *folderIgnoreMatcher,
	disk map[string]*diskEntry,
	closed closedPaths,
	baseline map[string]*BaselineEntry,
	sqliteStamps map[string]string,
	remoteProj *hsync.Projection,
	lastScanNS int64,
	opts SyncOptions,
	rep *FolderReport,
) error {
	// In ModeBackup with SQLiteConsistent enabled (default), detect live SQLite DBs by magic
	// header and skip their transient -wal / -shm / -journal siblings because sqliteOnlineBackup
	// folds all committed WAL frames atomically into the main database snapshot.
	sqliteSet := make(map[string]bool)
	if fc.UseSQLiteConsistent() {
		for rel, de := range disk {
			if de.Kind == meta.KindFile && isSQLiteFile(de.AbsPath, de.Size) {
				sqliteSet[rel] = true
			}
		}
		if len(sqliteSet) > 0 {
			for rel := range disk {
				if base, ok := sqliteSiblingBase(rel); ok && sqliteSet[base] {
					delete(disk, rel)
				}
			}
		}
	}

	nowNS := cfg.NowFn().UnixNano()
	remoteByRel := extractRemoteSubtree(remoteProj, fc.RemotePrefix)
	resolver := newDirResolver(eng, fc.RemotePrefix, remoteProj, baseline)
	_ = resolver.ensurePrefixObjID()

	untrackIgnored(baseline, matcher)

	// Build (dev, ino) -> baseline entry for O(1) rename detection in mirror mode.
	missingByID := make(map[fileIDKey]*BaselineEntry)
	for rel, b := range baseline {
		if _, exists := disk[rel]; !exists && b.InoID != 0 && !closed.covers(rel) {
			missingByID[fileIDKey{dev: b.DevID, ino: b.InoID}] = b
		}
	}
	for rel, err := range closed {
		hasOlder := false
		for p, b := range baseline {
			if p == rel || b.Kind != meta.KindDir && strings.HasPrefix(p, rel+"/") {
				if hasOlder = b.Kind != meta.KindDir; hasOlder {
					break
				}
			}
		}
		rep.putOff(rel, cannotRead+": "+plainCause(err), hasOlder, true)
	}
	movedOldPaths := make(map[string]bool)

	// 1. Ensure all local directories exist remotely (shallowest-first).
	diskDirs := make([]string, 0)
	diskLeaves := make([]string, 0)
	for rel, de := range disk {
		if de.Kind == meta.KindDir {
			diskDirs = append(diskDirs, rel)
		} else {
			diskLeaves = append(diskLeaves, rel)
		}
	}
	sortPathsShallowFirst(diskDirs)
	sort.Strings(diskLeaves)

	// The vault gets the permissions of files and directories even if nothing else has changed.
	chmod := func(re *hsync.ProjectedEntry, de *diskEntry) {
		if mode := de.Mode; runtime.GOOS != "windows" && re.Mode&0o777 != mode && eng.HasObj(re.ObjID) {
			eng.LocalChmod(re.ObjID, mode, de.MtimeNS, re.MergedObjIDs...)
			rep.LocalModified++
		}
	}
	for _, rel := range diskDirs {
		de := disk[rel]
		re := remoteByRel[rel]
		if re != nil && re.Kind == meta.KindDir && !re.IsConflictCopy {
			chmod(re, de)
			baseline[rel] = &BaselineEntry{
				RelPath:    rel,
				Kind:       meta.KindDir,
				ObjID:      re.ObjID,
				MergedObjs: strings.Join(re.MergedObjIDs, ","),
				Mode:       de.Mode,
				MtimeNS:    de.MtimeNS,
				DevID:      de.DevID,
				InoID:      de.InoID,
			}
			continue
		}
		if re != nil && fc.BackupPolicy == PolicyMirror {
			eng.LocalDelete(allRemoteObjIDs(re)...)
		}
		parentObj := resolver.parentObjIDFor(rel)
		objID, _ := eng.LocalCreateDir(parentObj, path.Base(rel), de.Mode)
		baseline[rel] = &BaselineEntry{
			RelPath: rel,
			Kind:    meta.KindDir,
			ObjID:   objID,
			Mode:    de.Mode,
			MtimeNS: de.MtimeNS,
			DevID:   de.DevID,
			InoID:   de.InoID,
		}
		rep.LocalCreated++
	}

	// 2. Push all local files & symlinks.
	for _, rel := range diskLeaves {
		if err := ctx.Err(); err != nil {
			return err
		}
		de := disk[rel]
		b := baseline[rel]
		re := remoteByRel[rel]
		isSQLite := fc.UseSQLiteConsistent() && sqliteSet[rel]
		if !isSQLite && (b == nil || de.Size != b.Size || de.MtimeNS != b.MtimeNS) && rep.isBeingWritten(cfg, opts, de.MtimeNS, nowNS) {
			rep.putOff(rel, "it is still being written to", b != nil, false)
			continue
		}

		switch de.Kind {
		case meta.KindSymlink:
			if re != nil && re.Kind == meta.KindSymlink && !re.IsConflictCopy && re.Target == de.Target {
				baseline[rel] = &BaselineEntry{
					RelPath:     rel,
					Kind:        meta.KindSymlink,
					ObjID:       re.ObjID,
					HeadRev:     re.HeadOpID.String(),
					Mode:        de.Mode,
					MtimeNS:     de.MtimeNS,
					DevID:       de.DevID,
					InoID:       de.InoID,
					Target:      de.Target,
					ContentHash: re.ContentHash,
				}
				continue
			}
			if re != nil && re.Kind == meta.KindSymlink && !re.IsConflictCopy {
				parents := eng.ActiveHeadIDs(re.ObjID)
				putOp := eng.LocalPutSymlink(re.ObjID, parents, de.Target, de.Mode, de.MtimeNS, re.MergedObjIDs...)
				baseline[rel] = &BaselineEntry{
					RelPath:     rel,
					Kind:        meta.KindSymlink,
					ObjID:       re.ObjID,
					HeadRev:     putOp.ID.String(),
					Mode:        de.Mode,
					MtimeNS:     de.MtimeNS,
					DevID:       de.DevID,
					InoID:       de.InoID,
					Target:      de.Target,
					ContentHash: putOp.ContentHash,
				}
				rep.LocalModified++
			} else {
				if re != nil && fc.BackupPolicy == PolicyMirror {
					eng.LocalDelete(allRemoteObjIDs(re)...)
				}
				parentObj := resolver.parentObjIDFor(rel)
				objID, _, putOp := eng.LocalCreateSymlinkWithID("", parentObj, path.Base(rel), de.Target, de.Mode, de.MtimeNS)
				baseline[rel] = &BaselineEntry{
					RelPath:     rel,
					Kind:        meta.KindSymlink,
					ObjID:       objID,
					HeadRev:     putOp.ID.String(),
					Mode:        de.Mode,
					MtimeNS:     de.MtimeNS,
					DevID:       de.DevID,
					InoID:       de.InoID,
					Target:      de.Target,
					ContentHash: putOp.ContentHash,
				}
				rep.LocalCreated++
			}

		case meta.KindFile:
			var sqliteCurStamp string
			var sqliteMaxMT int64
			if isSQLite {
				sqliteCurStamp, sqliteMaxMT = sqliteSourceStamp(de.AbsPath, de.Size, de.MtimeNS)
				if b != nil && b.Kind == meta.KindFile && re != nil && re.Kind == meta.KindFile && !re.IsConflictCopy &&
					sqliteStamps != nil && sqliteStamps[rel] == sqliteCurStamp && sqliteCurStamp != "" &&
					!isRacyMtime(sqliteMaxMT, lastScanNS, nowNS) &&
					re.ContentHash == b.ContentHash {
					chmod(re, de)
					b.Mode = de.Mode
					b.ObjID = re.ObjID
					b.HeadRev = re.HeadOpID.String()
					b.DevID = de.DevID
					b.InoID = de.InoID
					continue
				}
			} else if b != nil && b.Kind == meta.KindFile && re != nil && re.Kind == meta.KindFile && !re.IsConflictCopy &&
				de.Size == b.Size && de.MtimeNS == b.MtimeNS && !isRacyMtime(de.MtimeNS, lastScanNS, nowNS) &&
				re.ContentHash == b.ContentHash {
				chmod(re, de)
				b.Mode = de.Mode
				b.ObjID = re.ObjID
				b.HeadRev = re.HeadOpID.String()
				b.DevID = de.DevID
				b.InoID = de.InoID
				continue
			}

			if fc.BackupPolicy == PolicyMirror && re == nil && de.InoID != 0 {
				if oldB, ok := missingByID[fileIDKey{dev: de.DevID, ino: de.InoID}]; ok && oldB.Kind == meta.KindFile && !movedOldPaths[oldB.RelPath] {
					if oldRe, oldRemOK := remoteByRel[oldB.RelPath]; oldRemOK && oldRe.ObjID == oldB.ObjID && eng.HasObj(oldB.ObjID) {
						parentObj := resolver.parentObjIDFor(rel)
						eng.LocalMove(allRemoteObjIDs(oldRe), parentObj, path.Base(rel))
						movedOldPaths[oldB.RelPath] = true
						delete(baseline, oldB.RelPath)
						rep.LocalMoved++
						re = oldRe
						b = oldB.Clone()
						b.RelPath = rel
						baseline[rel] = b
						if !isSQLite && de.Size == b.Size && de.MtimeNS == b.MtimeNS && !isRacyMtime(de.MtimeNS, lastScanNS, nowNS) {
							chmod(re, de)
							b.Mode = de.Mode
							continue
						}
					}
				}
			}

			var exts []hsync.ExtentRef
			var ch string
			var sz, mt int64
			var serr error
			if isSQLite {
				exts, ch, sz, serr = batcher.StageDatabase(ctx, de.AbsPath, rel, rep, nil)
				mt = sqliteMaxMT
				if serr == nil && sqliteStamps != nil {
					sqliteStamps[rel] = sqliteCurStamp
				}
			}
			if !isSQLite || isSQLiteNotADB(serr) {
				exts, ch, sz, mt, serr = batcher.StageFile(ctx, de.AbsPath, rel, nil)
			}
			if serr != nil {
				if rep.putOffFile(rel, de.AbsPath, serr, b != nil) {
					continue
				}
				return serr
			}

			batcher.WhenDurable(func() {
				e := &BaselineEntry{
					RelPath:     rel,
					Kind:        meta.KindFile,
					Size:        sz,
					MtimeNS:     mt,
					Mode:        de.Mode,
					DevID:       de.DevID,
					InoID:       de.InoID,
					ContentHash: ch,
					Extents:     exts,
				}
				baseline[rel] = e
				if re != nil && re.Kind == meta.KindFile && !re.IsConflictCopy {
					e.ObjID = re.ObjID
					if re.ContentHash == ch {
						chmod(re, de)
						e.HeadRev = re.HeadOpID.String()
						return
					}
					e.HeadRev = eng.LocalPutContent(re.ObjID, eng.ActiveHeadIDs(re.ObjID), de.Mode, sz, mt, exts, re.MergedObjIDs...).ID.String()
					rep.LocalModified++
					return
				}
				if re != nil && fc.BackupPolicy == PolicyMirror {
					eng.LocalDelete(allRemoteObjIDs(re)...)
				}
				objID, _, putOp := eng.LocalCreateAndPutFile(resolver.parentObjIDFor(rel), path.Base(rel), de.Mode, sz, mt, exts)
				e.ObjID, e.HeadRev = objID, putOp.ID.String()
				rep.LocalCreated++
			})
		}
	}

	// 3. Handle remote entries missing from LocalDir according to BackupPolicy.
	if fc.BackupPolicy == PolicyMirror {
		remoteMissing := make([]string, 0)
		deletedDirs := make(map[string]bool)
		ignored := ignoredPaths(matcher)
		for rel, re := range remoteByRel {
			if movedOldPaths[rel] {
				continue
			}
			if _, onDisk := disk[rel]; onDisk && !re.IsConflictCopy {
				continue
			}
			if ignored(rel) || closed.covers(rel) {
				continue
			}
			remoteMissing = append(remoteMissing, rel)
			if re.Kind == meta.KindDir && !re.IsConflictCopy {
				deletedDirs[rel] = true
			}
		}
		sortPathsShallowFirst(remoteMissing)
		if err := requireGone(fc.LocalDir, func(yield func(string, meta.InodeKind) bool) {
			for _, rel := range remoteMissing {
				if _, sibling := sqliteSiblingBase(rel); sibling || remoteByRel[rel].IsConflictCopy {
					continue // not looked at, whether it is there or not
				}
				if !yield(rel, remoteByRel[rel].Kind) {
					return
				}
			}
		}); err != nil {
			return err
		}

		hasDelAnc := func(rel string) bool {
			cur := path.Dir(rel)
			for cur != "." && cur != "" && cur != "/" {
				if deletedDirs[cur] {
					return true
				}
				cur = path.Dir(cur)
			}
			return false
		}

		for _, rel := range remoteMissing {
			re := remoteByRel[rel]
			delete(baseline, rel)
			if re.IsConflictCopy && re.ConflictKind == "content" {
				eng.LocalResolveConflict(re.ObjID, re.HeadOpID, re.MergedObjIDs...)
				rep.LocalResolved++
				continue
			}
			if hasDelAnc(rel) {
				continue
			}
			ids := allRemoteObjIDs(re)
			if len(ids) > 0 {
				eng.LocalDelete(ids...)
				rep.LocalDeleted++
			}
		}
	} else {
		// PolicyAppendOnly: NEVER delete anything in the cloud; just prune disappeared entries from local baseline.
		for rel := range baseline {
			if _, onDisk := disk[rel]; !onDisk && !closed.covers(rel) {
				delete(baseline, rel)
			}
		}
	}

	// Prune SQLite stamps for deleted/non-SQLite files so sync_kv stays compact.
	if sqliteStamps != nil {
		for k := range sqliteStamps {
			if !sqliteSet[k] && !closed.covers(k) {
				delete(sqliteStamps, k)
			}
		}
	}

	return nil
}
