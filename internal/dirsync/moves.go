package dirsync

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"github.com/wspl/hollow/internal/names"
)

// The move log is a file in the staging directory. To apply renames made on other devices, files and
// whole directories pass through the staging directory. If the process or the disk goes away in
// between, their old paths are empty, and the next scan would take that for a deletion. The log says
// where everything belongs. While things are taken away, that is the old path, as nothing else has
// changed. Once the log has its second name, things are being put in place: old parent directories
// may have moved on, so what is left has to go forward too.
const (
	moveLogTaking  = "moves.json"
	moveLogPlacing = "moves.placing.json"
)

type stagedMove relocated

type moveLog struct {
	root  string
	moves map[string]stagedMove // by name in the staging directory
}

func (l *moveLog) path(name string) string { return filepath.Join(l.root, stagingDirName, name) }

// add makes planned moves durable. It is called before the first of them.
func (l *moveLog) add(planned map[string]stagedMove) error {
	if len(planned) == 0 {
		return nil
	}
	if l.moves == nil {
		l.moves = make(map[string]stagedMove)
	}
	maps.Copy(l.moves, planned)
	raw, err := json.Marshal(l.moves)
	if err != nil {
		return err
	}
	tmp := l.path(tmpFilePrefix + moveLogTaking) // removeStaleDownloads clears it away after a crash
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(raw)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	return replaceFileAtomic(tmp, l.path(moveLogTaking))
}

// placing is called when everything has been taken away, before the first thing is put in place.
func (l *moveLog) placing() error {
	if l.moves == nil {
		return nil
	}
	step()
	return replaceFileAtomic(l.path(moveLogTaking), l.path(moveLogPlacing))
}

// finish removes the log once nothing it names is left in the staging directory.
func (l *moveLog) finish() {
	if l.moves == nil {
		return
	}
	for name := range l.moves {
		if _, err := os.Lstat(l.path(name)); err == nil || !os.IsNotExist(err) {
			return
		}
	}
	_ = os.Remove(l.path(moveLogTaking))
	_ = os.Remove(l.path(moveLogPlacing))
}

// recoverMoves empties the staging directory after an interrupted pass, see moveLogTaking. It is
// called before every scan.
func recoverMoves(o *dirOpener) error {
	defer o.close()
	root := o.root
	l := &moveLog{root: root}
	forward := true
	raw, err := os.ReadFile(l.path(moveLogPlacing))
	if errors.Is(err, os.ErrNotExist) {
		forward = false
		raw, err = os.ReadFile(l.path(moveLogTaking))
	}
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := json.Unmarshal(raw, &l.moves); err != nil {
		return fmt.Errorf("%s: %w", l.path("move log"), err)
	}
	type item struct {
		staged, to string
		stagedMove
	}
	var items []item
	for name, mv := range l.moves {
		if filepath.Base(name) != name || ValidateRelPath(mv.From) != nil || ValidateRelPath(mv.To) != nil || ValidateRelPath(mv.Else) != nil {
			return fmt.Errorf("%s: unsafe entry %q: %q", l.path("move log"), name, mv)
		}
		if _, err := os.Lstat(l.path(name)); os.IsNotExist(err) {
			continue
		} else if err != nil {
			return err
		}
		it := item{staged: l.path(name), to: mv.To, stagedMove: mv}
		if !forward {
			it.to, it.Else = mv.From, mv.From
		}
		items = append(items, it)
	}
	slices.SortFunc(items, func(a, b item) int { // a directory before what goes into it
		return cmp.Or(cmp.Compare(pathDepth(a.to), pathDepth(b.to)), strings.Compare(a.to, b.to))
	})
	for _, it := range items {
		ok, err := moveInto(o, it.staged, it.to)
		if !ok && (err == nil || isPathErr(err)) {
			_, err = putBack(o, it.staged, it.stagedMove)
		}
		if err != nil {
			return err
		}
	}
	l.finish()
	_ = os.Remove(filepath.Join(root, stagingDirName)) // only if empty
	return nil
}

// moveInto moves something to a path in the folder. It reports false if that is taken, or if something
// is in the way of its directory. It fails if nothing can go there, or if the disk seems to be gone.
func moveInto(o *dirOpener, staged, rel string) (bool, error) {
	root, to := o.root, names.Join(o.root, rel)
	if _, err := os.Lstat(to); err == nil {
		return false, nil
	}
	from := stagingDirName + "/" + filepath.Base(staged)
	if err := o.allow(from); err != nil { // a directory has to be writable to be put into another one
		return false, err
	}
	if err := o.allowIn(rel); err != nil {
		return false, err
	}
	err := mkdirBelow(root, filepath.Dir(to), 0o755)
	if err == nil {
		step()
		if err = os.Rename(staged, to); err == nil {
			o.moved(from, rel)
			return true, nil
		}
	}
	var gone *rootError
	if errors.As(err, &gone) || errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	if err := requireMarker(root); err != nil {
		return false, err
	}
	if isPathErr(err) {
		return false, err
	}
	return false, nil
}

// putBack returns something that cannot go to its new path, and tells where it is now.
func putBack(o *dirOpener, staged string, mv stagedMove) (string, error) {
	rels := []string{mv.Else, mv.From}
	for i := 1; i < 100; i++ { // something new has taken the place
		rels = append(rels, fmt.Sprintf("%s (recovered %d)", mv.Else, i))
	}
	for i := 1; i < 100; i++ { // or that of a directory above it
		rels = append(rels, fmt.Sprintf("%s (recovered %d)", path.Base(mv.From), i))
	}
	for _, rel := range rels {
		if ok, err := moveInto(o, staged, rel); err != nil && (isLockedFileErr(err) || !isPathErr(err)) {
			return "", err
		} else if ok {
			return rel, nil
		}
	}
	return "", fmt.Errorf("%s cannot be moved back from %s", mv.From, staged)
}
