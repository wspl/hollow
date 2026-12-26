package dirsync

import (
	"fmt"
	"log"
	"os"
	"path"
	"path/filepath"

	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/names"
)

// Leftover directories
//
// Files that the rules exclude are never deleted. If a directory with such files is deleted on another
// machine, it stays here with them. It must not be taken for a new one by the next scan, which would bring
// it back everywhere: a directory in which everything is excluded is synced only if it already was.

// isJunk reports whether a file is one that file managers put into directories they show. It means nothing
// without the directory, and is deleted with it.
func isJunk(name string) bool {
	return name == ".DS_Store" || name == "Thumbs.db" || name == "desktop.ini"
}

// leftovers returns those of dirs that contain nothing but excluded files. A scan has only what is not
// excluded, so directories without any files in it are looked into.
func leftovers(dirs []string, disk map[string]*diskEntry, closed closedPaths, matcher *folderIgnoreMatcher) map[string]bool {
	if len(dirs) == 0 {
		return nil
	}
	content := make(map[string]bool) // directories with something else in them
	add := func(rel string) {
		for dir := rel; dir != "" && !content[dir]; dir = parentRel(dir) {
			content[dir] = true
		}
	}
	for rel, de := range disk {
		if de.Kind != meta.KindDir {
			add(parentRel(rel))
		}
	}
	for rel := range closed {
		add(rel)
	}
	out := make(map[string]bool)
	for _, rel := range dirs {
		if !content[rel] && isLeftover(disk[rel].AbsPath, rel, matcher) {
			out[rel] = true
		}
	}
	return out
}

// isLeftover does the same for one directory.
func isLeftover(abs, rel string, matcher *folderIgnoreMatcher) bool {
	entries, err := os.ReadDir(abs)
	if err != nil || len(entries) == 0 {
		return false
	}
	found := false
	for _, d := range entries {
		name := names.FromDisk(d.Name())
		sub := rel + "/" + name
		switch {
		case matcher.Match(name, sub):
			found = found || !isJunk(name)
		case d.IsDir() && isLeftover(filepath.Join(abs, d.Name()), sub, matcher):
			found = true
		default:
			return false
		}
	}
	return found
}

// removeDir removes a directory that is empty except for junk.
func removeDir(abs string) error {
	err := os.Remove(abs)
	if err == nil || os.IsNotExist(err) {
		return err
	}
	entries, rerr := os.ReadDir(abs)
	if rerr != nil || len(entries) == 0 {
		return err
	}
	for _, d := range entries {
		if !isJunk(d.Name()) || !d.Type().IsRegular() {
			return err
		}
	}
	for _, d := range entries {
		if err := os.Remove(filepath.Join(abs, d.Name())); err != nil {
			return err
		}
	}
	return os.Remove(abs)
}

// otherSpelling returns the name of what is at abs if it differs from the one asked for, in upper and lower
// case, say. The file system takes both for the same, so nothing else can go there.
func otherSpelling(abs string) (string, bool) {
	if _, err := os.Lstat(abs); err != nil {
		return "", false
	}
	entries, err := os.ReadDir(filepath.Dir(abs))
	if err != nil {
		return "", false
	}
	name, other := filepath.Base(abs), ""
	for _, d := range entries {
		if d.Name() == name {
			return "", false
		}
		if names.Fold(d.Name()) == names.Fold(name) {
			other = d.Name()
		}
	}
	return other, other != ""
}

// denySpelling reports that rel cannot be put in place because of otherSpelling.
func (r *FolderReport) denySpelling(root, rel string) bool {
	other, ok := otherSpelling(names.Join(root, rel))
	if ok {
		r.deny(rel, cannotWrite, fmt.Errorf("this disk takes its name for the same as that of %q", names.FromDisk(other)))
	}
	return ok
}

// clearWay moves a leftover directory away from a path where something arrives. It reports whether the
// path is free now. A directory that is excluded itself stays: under another name, all in it would be synced.
func clearWay(root, rel string, matcher *folderIgnoreMatcher) (string, bool) {
	abs := names.Join(root, rel)
	if fi, err := os.Lstat(abs); err != nil || !fi.IsDir() || ignoredPath(matcher, rel) || !isLeftover(abs, rel, matcher) {
		return "", false
	}
	for i := 1; i < 100; i++ {
		to := rel + " (excluded files)"
		if i > 1 {
			to = fmt.Sprintf("%s (excluded files %d)", rel, i)
		}
		if _, err := os.Lstat(names.Join(root, to)); !os.IsNotExist(err) || matcher.Match(path.Base(to), to) {
			continue
		}
		if err := os.Rename(abs, names.Join(root, to)); err != nil {
			return "", false
		}
		log.Printf("dirsync: %s was replaced on another machine; the files in it that are not synced are in %s now", abs, to)
		return to, true
	}
	return "", false
}
