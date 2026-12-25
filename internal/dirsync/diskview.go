package dirsync

import (
	"cmp"
	"os"
	"path"
	"slices"
	"strings"
	"sync"

	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/names"
)

// diskView is the content of a synced folder in memory. File events only say where to look: the
// view reads those paths again itself, so an event that is early, late, or repeated does no harm.
type diskView struct {
	root    string
	entries map[string]*diskEntry // used by the sync pass only
	closed  closedPaths           // so is this; what could not be read is tried again every time
	matcher *folderIgnoreMatcher  // the rules entries were read with

	mu      sync.Mutex
	pending map[string]bool // paths to read again; true includes everything below
	full    bool
	recent  []*diskEntry // the files modified last, see checkRecent
}

// recentFiles is how many files checkRecent looks at. It is enough for the logs and databases that
// programs keep open, and reading their status takes well under a millisecond.
const recentFiles = 256

func newDiskView(root string) *diskView {
	return &diskView{root: root, pending: make(map[string]bool), full: true}
}

// mark notes that rel, or with recursive anything below it, may have changed. "" is the root.
func (v *diskView) mark(rel string, recursive bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if rel == "" {
		v.full = v.full || recursive
		return
	}
	if !v.full {
		v.pending[rel] = v.pending[rel] || recursive
	}
}

func (v *diskView) markAll() { v.mark("", true) }

// refresh reads what was marked since the last call and returns the current content of the folder.
func (v *diskView) refresh(matcher *folderIgnoreMatcher) (map[string]*diskEntry, error) {
	v.mu.Lock()
	pending, full := v.pending, v.full
	v.pending, v.full = make(map[string]bool), false
	v.mu.Unlock()

	full = full || v.entries == nil || !slices.Equal(v.matcher.patterns, matcher.patterns) ||
		len(pending) > 1000+len(v.entries)/4
	var err error
	if full {
		var entries map[string]*diskEntry
		var closed closedPaths
		if entries, closed, err = scanDiskTree(v.root, matcher); err == nil {
			v.entries, v.closed, v.matcher = entries, closed, matcher
		}
	} else {
		for rel := range v.closed {
			pending[rel] = true
		}
		err = v.readPaths(pending, matcher)
	}
	if err != nil {
		v.markAll() // some of the paths were read, some were not
		return nil, err
	}
	v.findRecent()
	return v.entries, nil
}

// findRecent collects the most recently modified files.
func (v *diskView) findRecent() {
	var files []*diskEntry
	newest := func(a, b *diskEntry) int { return cmp.Compare(b.MtimeNS, a.MtimeNS) }
	for _, e := range v.entries {
		if e.Kind != meta.KindFile {
			continue
		}
		if files = append(files, e); len(files) >= 16*recentFiles {
			slices.SortFunc(files, newest)
			files = files[:recentFiles]
		}
	}
	slices.SortFunc(files, newest)
	v.mu.Lock()
	v.recent = slices.Clip(files[:min(len(files), recentFiles)])
	v.mu.Unlock()
}

// checkRecent marks recently modified files that changed again and reports whether there are any.
//
// Events do not cover everything: macOS and Windows announce a write only when the file is closed,
// Linux does not announce writes through a memory mapping. A program that keeps a file open would
// otherwise go unnoticed until the next complete scan.
func (v *diskView) checkRecent() bool {
	v.mu.Lock()
	recent := v.recent
	v.mu.Unlock()
	changed := false
	for _, e := range recent {
		fi, err := os.Lstat(e.AbsPath)
		if err != nil || fi.Size() != e.Size || fi.ModTime().UnixNano() != e.MtimeNS {
			v.mark(e.RelPath, false)
			changed = true
		}
	}
	return changed
}

func (v *diskView) abs(rel string) string { return names.Join(v.root, rel) }

func (v *diskView) readPaths(pending map[string]bool, matcher *folderIgnoreMatcher) error {
	paths := make([]string, 0, len(pending))
	for rel := range pending {
		paths = append(paths, rel)
	}
	sortPathsShallowFirst(paths)

	gone := make(map[string]bool) // directories whose known content no longer holds
	fresh := make(map[string]*diskEntry)
	closed := make(closedPaths)
	walked := make(map[string]bool)
	read := func(rel string, recursive bool) error {
		if ignoredPath(matcher, rel) {
			return nil
		}
		// An event can arrive before the one that announces its directory. Start at the topmost
		// directory that is not known yet.
		for dir := parentRel(rel); dir != ""; dir = parentRel(dir) {
			if walked[dir] {
				return nil
			}
			if e := v.entries[dir]; e == nil || e.Kind != meta.KindDir || gone[dir] || v.closed[dir] != nil {
				rel, recursive = dir, true
			}
		}
		if walked[rel] {
			return nil
		}
		e, err := statDiskEntry(v.abs(rel), rel)
		if err != nil {
			closed[rel] = err
		} else if e != nil && !hasExactName(e.AbsPath) {
			e = nil // only a different spelling of this name exists
		}
		old := v.entries[rel]
		if old != nil && old.Kind == meta.KindDir &&
			(e == nil || e.Kind != meta.KindDir || recursive || e.InoID != old.InoID || e.DevID != old.DevID) {
			gone[rel] = true
		}
		if e == nil {
			delete(v.entries, rel)
			return nil
		}
		fresh[rel] = e
		if e.Kind == meta.KindDir && (recursive || old == nil || old.Kind != meta.KindDir || gone[rel]) {
			walked[rel] = true
			return walkDiskTree(e.AbsPath, rel, matcher, fresh, closed)
		}
		return nil
	}
	for _, rel := range paths {
		if err := read(rel, pending[rel]); err != nil {
			return err
		}
	}

	if len(gone) > 0 {
		for rel := range v.entries {
			for dir := parentRel(rel); dir != ""; dir = parentRel(dir) {
				if gone[dir] {
					delete(v.entries, rel)
					break
				}
			}
		}
	}
	for rel, e := range fresh {
		v.entries[rel] = e
	}
	v.closed = closed // all others were read just now
	return nil
}

// recheck reads a path that the view lacks, before its absence is taken for a deletion.
func (v *diskView) recheck(rel string) (*diskEntry, error) {
	e, err := statDiskEntry(v.abs(rel), rel)
	if err != nil || e == nil || !hasExactName(e.AbsPath) {
		return nil, err
	}
	v.entries[rel] = e
	if e.Kind == meta.KindDir {
		v.mark(rel, true)
	}
	return e, nil
}

func parentRel(rel string) string {
	if i := strings.LastIndexByte(rel, '/'); i >= 0 {
		return rel[:i]
	}
	return ""
}

func joinRel(dir, name string) string {
	if dir == "" {
		return name
	}
	return dir + "/" + name
}

// ignoredPath reports whether a rule matches rel or any directory above it.
func ignoredPath(matcher *folderIgnoreMatcher, rel string) bool {
	for p := rel; p != ""; p = parentRel(p) {
		if matcher.Match(p[strings.LastIndexByte(p, '/')+1:], p) {
			return true
		}
	}
	return false
}

// ignoredPaths is ignoredPath for many paths, which mostly share their directories.
func ignoredPaths(matcher *folderIgnoreMatcher) func(rel string) bool {
	dirs := map[string]bool{"": false}
	var below func(dir string) bool
	below = func(dir string) bool {
		ignored, known := dirs[dir]
		if !known {
			ignored = below(parentRel(dir)) || matcher.Match(path.Base(dir), dir)
			dirs[dir] = ignored
		}
		return ignored
	}
	return func(rel string) bool { return below(parentRel(rel)) || matcher.Match(path.Base(rel), rel) }
}

// untrackIgnored forgets what is ignored now. It stays as it is here, in the vault, and on other devices.
func untrackIgnored(baseline map[string]*BaselineEntry, matcher *folderIgnoreMatcher) {
	ignored := ignoredPaths(matcher)
	for rel := range baseline {
		if ignored(rel) {
			delete(baseline, rel)
		}
	}
}
