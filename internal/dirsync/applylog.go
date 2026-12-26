package dirsync

import (
	"cmp"
	"context"
	"encoding/json"
	"maps"
	"path"
	"slices"
	"strings"

	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/names"
	hsync "github.com/wspl/hollow/internal/sync"
)

// applyLog lists changes from other devices that a pass is about to make on disk. It is saved
// before the first of them. If the process dies, or the disk goes away, before the baseline is
// saved as well, the next scan learns from it which differences are its own work. It would take
// them for changes made by the user otherwise, and publish them over newer ones.
type applyLog struct {
	Removes []string          `json:"removes,omitempty"` // old paths, like in Moves
	Moves   map[string]string `json:"moves,omitempty"`   // old path -> new path, see relocation
	Places  []*BaselineEntry  `json:"places,omitempty"`  // as they will be, without what only the disk knows
	Opened  []openedDir       `json:"opened,omitempty"`
}

// stepHook runs before every change a pass makes on disk and before every commit. Tests end the
// process there.
var stepHook func()

func step() {
	if stepHook != nil {
		stepHook()
	}
}

func (l *applyLog) empty() bool {
	return l == nil || len(l.Moves)+len(l.Removes)+len(l.Places)+len(l.Opened) == 0
}

func (l *applyLog) add(more applyLog) {
	if l.Moves == nil {
		l.Moves = make(map[string]string)
	}
	for from, to := range more.Moves {
		l.Moves[from] = to
	}
	l.Removes = append(l.Removes, more.Removes...)
	l.Places = append(l.Places, more.Places...)
	l.Opened = append(l.Opened, more.Opened...)
}

// planned is the baseline entry of a projected path before it is on disk.
func planned(rel string, pe *hsync.ProjectedEntry) *BaselineEntry {
	e := &BaselineEntry{
		RelPath:      rel,
		Kind:         pe.Kind,
		ObjID:        pe.ObjID,
		MergedObjs:   strings.Join(pe.MergedObjIDs, ","),
		HeadRev:      pe.HeadOpID.String(),
		IsConflict:   pe.IsConflictCopy,
		ConflictKind: pe.ConflictKind,
		ConflictRev:  conflictRevString(pe),
		Size:         pe.Size,
		Mode:         pe.Mode,
		MtimeNS:      pe.MtimeNS,
		Target:       pe.Target,
		ContentHash:  pe.ContentHash,
		Extents:      cloneExtents(pe.Extents),
	}
	switch pe.Kind {
	case meta.KindFile:
		e.Target = ""
	case meta.KindDir:
		e.HeadRev, e.Size = dirRev(pe.Mode), 0
	}
	return e
}

// planLocked saves what a pass is about to do in a folder.
func (m *Manager) planLocked(fs *folderState, more applyLog) error {
	if more.empty() {
		return nil
	}
	if fs.applying == nil {
		fs.applying = &applyLog{}
	}
	fs.applying.add(more)
	fs.applyingChanged = true
	return m.commitLocked(commitOptions{placed: []string{}, midPass: true})
}

// settle compares an unfinished log with a fresh scan and moves the baseline to where the pass got.
// It must only be called for the right root, see openRoot.
func (fs *folderState) settle(root string, disk map[string]*diskEntry, closed closedPaths, matcher *folderIgnoreMatcher, chunkSize int64) {
	if fs.applying.empty() {
		return
	}
	// A scan does not have what has gone to an excluded place, see leavingWith. That is no deletion.
	ignored := ignoredPaths(matcher)
	disk = maps.Clone(disk)
	for _, to := range fs.applying.Moves {
		if disk[to] == nil && ignored(to) {
			if de, err := statDiskEntry(names.Join(root, to), to); err == nil && de != nil {
				disk[to] = de
			}
		}
	}
	same := func(b *BaselineEntry, de *diskEntry) bool {
		if b == nil || de == nil || de.Kind != b.Kind {
			return false
		}
		if b.InoID != 0 && de.InoID == b.InoID {
			return true
		}
		return b.Kind == meta.KindSymlink && de.Target == b.Target
	}

	// As the pass did: everything is taken away, what leaves a moving directory before the directory
	// itself, and then put in place. Paths can trade places.
	var olds []string
	for from, to := range fs.applying.Moves {
		if b := fs.baseline[from]; same(b, disk[to]) && !same(b, disk[from]) && !same(fs.baseline[to], disk[to]) {
			olds = append(olds, from)
		}
	}
	sortPathsDeepFirst(olds)
	take := func(root string) map[string]*BaselineEntry { // by path below root
		taken := make(map[string]*BaselineEntry)
		for rel, b := range fs.baseline {
			if rel == root {
				taken[""] = b
			} else if strings.HasPrefix(rel, root+"/") {
				taken[rel[len(root)+1:]] = b
			}
		}
		for sub := range taken {
			delete(fs.baseline, path.Join(root, sub))
		}
		return taken
	}
	was := make(map[string]*BaselineEntry, len(fs.applying.Removes))
	for _, rel := range fs.applying.Removes {
		if b := fs.baseline[rel]; b != nil {
			was[rel] = b
		}
	}
	moved := make(map[string]map[string]*BaselineEntry, len(olds))
	for _, from := range olds {
		moved[from] = take(from)
	}
	slices.SortFunc(olds, func(a, b string) int { // a directory before what goes into it
		return cmp.Compare(pathDepth(fs.applying.Moves[a]), pathDepth(fs.applying.Moves[b]))
	})
	for _, from := range olds {
		to := fs.applying.Moves[from]
		take(to) // nothing was there anymore
		for sub, b := range moved[from] {
			old := path.Join(from, sub)
			b = b.Clone()
			b.RelPath = path.Join(to, sub)
			fs.baseline[b.RelPath] = b
			if was[old] != nil {
				was[old] = b
			}
		}
	}
	// A deletion that failed has left the entry in a directory that may have moved since.
	for _, b := range was {
		if fs.baseline[b.RelPath] == b && disk[b.RelPath] == nil && !closed.covers(b.RelPath) {
			delete(fs.baseline, b.RelPath)
		}
	}

	// It was removed, and made again to put something back that had been in it.
	for _, b := range was {
		if de := disk[b.RelPath]; de != nil && de.Kind == meta.KindDir && b.Kind == de.Kind && de.Mode != b.Mode {
			b.Mode, b.HeadRev = de.Mode, dirRevPending
		}
	}

	for _, e := range fs.applying.Places {
		de, b := disk[e.RelPath], fs.baseline[e.RelPath]
		if de == nil || de.Kind != e.Kind {
			continue
		}
		if b != nil && e.Kind == meta.KindDir && b.Kind == e.Kind && b.ObjID == e.ObjID {
			if de.Mode == e.Mode { // otherwise it is still to be done
				b.Mode, b.HeadRev = e.Mode, e.HeadRev
			}
			continue
		}
		if b != nil && b.ObjID == e.ObjID && b.HeadRev == e.HeadRev && b.ConflictRev == e.ConflictRev {
			if de.Mode == e.Mode { // that may be all that was to change
				b.Mode = de.Mode
			}
			continue
		}
		switch e.Kind {
		case meta.KindSymlink:
			if de.Target != e.Target {
				continue
			}
		case meta.KindFile:
			if de.Size != e.Size {
				continue
			}
			if same, _, err := sameFile(context.Background(), de.AbsPath, chunkSize, e.Size, e.ContentHash, e.Extents); err != nil || !same {
				continue
			}
		}
		e = e.Clone()
		if e.Kind == meta.KindDir && de.Mode != e.Mode {
			e.HeadRev = dirRevPending
		}
		e.DevID, e.InoID, e.MtimeNS, e.Mode = de.DevID, de.InoID, de.MtimeNS, de.Mode
		fs.baseline[e.RelPath] = e
	}
	fs.applying, fs.applyingChanged = nil, true
}

func (fs *folderState) loadApplying(raw []byte) {
	l := &applyLog{}
	if len(raw) > 0 && json.Unmarshal(raw, l) == nil && !l.empty() {
		fs.applying = l
	}
}
