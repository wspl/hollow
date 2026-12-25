package dirsync

import (
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"os"
	"path"
	"path/filepath"

	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/names"
)

// FolderMarkerName is a file in the root of every bidirectional folder. When a disk is not mounted
// or the folder was moved, the path is gone or leads to an empty directory. Without the marker that
// looks like the user deleted everything, and every other device would do the same. Syncthing
// protects its folders in this way with .stfolder.
const FolderMarkerName = ".hollow-folder"

const folderMarkerText = `This file marks a folder that hollow keeps in sync. Do not delete it.
When it is missing, hollow assumes that the disk is not connected and pauses the
folder, instead of deleting its files on your other devices.
`

// rootError pauses one folder: its root is not the directory that was synced before. The other
// folders go on.
type rootError struct{ msg string }

func (e *rootError) Error() string { return e.msg }

const nothingDeleted = "Syncing is paused and nothing was deleted elsewhere; it goes on when the folder is back"

func errNoRoot(dir string, err error) error {
	if errors.Is(err, os.ErrNotExist) {
		return &rootError{fmt.Sprintf("%s is gone. Is its disk connected, or was it moved? %s.", dir, nothingDeleted)}
	}
	return &rootError{fmt.Sprintf("%s cannot be read: %v. %s.", dir, err, nothingDeleted)}
}

func errOtherRoot(dir string) error {
	return &rootError{fmt.Sprintf("%s is not the folder that was synced before: its marker file %s is missing. Is its disk connected? %s. "+
		"If this is the right folder, create an empty file with that name in it.", dir, FolderMarkerName, nothingDeleted)}
}

// inspectRoot reports whether dir is a readable directory and carries the marker.
func inspectRoot(dir string) (marked bool, err error) {
	fi, err := os.Stat(dir)
	if err == nil && !fi.IsDir() {
		err = errors.New("not a directory")
	}
	if err != nil {
		return false, errNoRoot(dir, err)
	}
	switch _, err := os.Lstat(filepath.Join(dir, FolderMarkerName)); {
	case err == nil:
		return true, nil
	case os.IsNotExist(err):
		return false, nil
	default:
		return false, errNoRoot(dir, err)
	}
}

func errFlickered(dir string) error {
	return &rootError{fmt.Sprintf("%s disappeared or came back while it was read. Nothing was deleted elsewhere; it is read again.", dir)}
}

// requireGone is the last check before deletions are recorded. The marker proves that the right disk
// is there now, not that it was there all through the scan, and what was read without it looks
// deleted. Parents that come before what is in them save most of the work.
func requireGone(dir string, missing iter.Seq2[string, meta.InodeKind]) error {
	gone := make(map[string]bool)
	for rel, kind := range missing {
		if !gone[path.Dir(rel)] {
			e, err := statDiskEntry(names.Join(dir, rel), rel)
			if err != nil || e != nil && e.Kind == kind && hasExactPath(dir, rel) {
				return errFlickered(dir)
			}
		}
		if kind == meta.KindDir {
			gone[rel] = true
		}
	}
	return nil
}

// hasExactPath is hasExactName for rel and all the directories it is in. A directory that was renamed
// from "a" to "A" still answers to its old name on many disks, and so does all that is in it.
func hasExactPath(dir, rel string) bool {
	for ; rel != "." && rel != "/" && rel != ""; rel = path.Dir(rel) {
		if !hasExactName(names.Join(dir, rel)) {
			return false
		}
	}
	return true
}

func markRoot(dir string) error {
	p := filepath.Join(dir, FolderMarkerName)
	if err := os.WriteFile(p, []byte(folderMarkerText), 0o644); err != nil {
		return &rootError{fmt.Sprintf("cannot create the marker file of %s: %v", dir, err)}
	}
	hideTempDir(p)
	return nil
}

// openRoot checks that a bidirectional folder is there before it is scanned. Only a folder that has
// never been synced is created.
func (fs *folderState) openRoot(dir string) error {
	known := fs.joined || len(fs.baseline) > 0
	if _, err := os.Stat(dir); os.IsNotExist(err) && !known {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return &rootError{fmt.Sprintf("cannot create %s: %v", dir, err)}
		}
	}
	marked, err := inspectRoot(dir)
	if err != nil {
		return err
	}
	if !marked && !known {
		if err := markRoot(dir); err != nil {
			return err
		}
		marked = true
	}
	fs.joined = fs.joined || marked
	fs.unmarked = !marked
	return nil
}

// confirmRoot is called with a fresh scan that found tracked paths missing, or no marker. It must
// succeed before any deletion is recorded: the disk may have disappeared while it was read.
func (fs *folderState) confirmRoot(dir string, missing map[string]*BaselineEntry, matched map[string]*diskEntry) error {
	marked, err := inspectRoot(dir)
	if err != nil {
		return err
	}
	if marked {
		if fs.unmarked { // it was not there a moment ago
			return errFlickered(dir)
		}
		rels := make([]string, 0, len(missing))
		for rel := range missing {
			rels = append(rels, rel)
		}
		sortPathsShallowFirst(rels)
		return requireGone(dir, func(yield func(string, meta.InodeKind) bool) {
			for _, rel := range rels {
				if !yield(rel, missing[rel].Kind) {
					return
				}
			}
		})
	}
	switch {
	case len(missing) == 0 && len(matched) > 0:
		// Only the marker itself was deleted. Going on deletes nothing.
	case !fs.joined && fs.recognizes(matched):
		// Versions up to v0.4.2 left no marker.
	default:
		return errOtherRoot(dir)
	}
	if err := markRoot(dir); err != nil {
		return err
	}
	fs.joined, fs.unmarked = true, false
	return nil
}

// recognizes reports whether any tracked file is still in its place. Directories prove nothing: every
// ext4 disk has a lost+found.
func (fs *folderState) recognizes(matched map[string]*diskEntry) bool {
	for _, de := range matched {
		if de.Kind != meta.KindDir {
			return true
		}
	}
	for _, b := range fs.baseline {
		if b.Kind != meta.KindDir {
			return false
		}
	}
	return true
}

// rootState sums up everything about a root that decides whether its folder is paused.
func rootState(dir string) string {
	marked, err := inspectRoot(dir)
	if err != nil {
		return err.Error()
	}
	id, _ := rootIdentity(dir)
	return fmt.Sprint(marked, id)
}

// requireMarker is the check before and while files are written into a bidirectional folder.
func requireMarker(dir string) error {
	marked, err := inspectRoot(dir)
	if err == nil && !marked {
		err = errOtherRoot(dir)
	}
	return err
}

// mkdirBelow is os.MkdirAll for a directory in the synced folder root. It never creates root itself,
// nor anything in a directory that has taken its place.
func mkdirBelow(root, dir string, perm os.FileMode) error {
	if fi, err := os.Stat(dir); err == nil && fi.IsDir() {
		return nil
	}
	if dir == root || len(dir) <= len(root) {
		return &os.PathError{Op: "mkdir", Path: dir, Err: os.ErrNotExist}
	}
	if err := mkdirBelow(root, filepath.Dir(dir), 0o755); err != nil {
		return err
	}
	if err := requireMarker(root); err != nil {
		return err
	}
	if err := os.Mkdir(dir, perm); err != nil && !os.IsExist(err) {
		return err
	}
	return nil
}

// rootFailure returns the reason to pause a folder after an error: either err says so itself, or
// the root has disappeared, which makes everything below it fail in some way.
func rootFailure(fc FolderConfig, err error) *rootError {
	var re *rootError
	if errors.As(err, &re) {
		return re
	}
	check := requireMarker
	if fc.Mode == ModeBackup {
		check = func(dir string) error { _, err := inspectRoot(dir); return err }
	}
	if errors.As(check(fc.LocalDir), &re) {
		return re
	}
	return nil
}

// openBackupSource protects a one-way backup in the same way before it is scanned. Its directory is
// never written to, so instead of a marker the identity of the directory is compared. If that has
// changed, at least one of the backed-up files must still be there. tracked yields their paths.
func (m *Manager) openBackupSource(fc FolderConfig, tracked func(yield func(rel string) bool) error) (id string, err error) {
	marked, err := inspectRoot(fc.LocalDir)
	if err != nil {
		return "", err
	}
	if id, err = rootIdentity(fc.LocalDir); err != nil {
		return "", errNoRoot(fc.LocalDir, err)
	}
	saved, err := m.state.LoadKV(kvRootPfx + fc.ID)
	if err != nil || string(saved) == id {
		return id, err
	}
	had, found := false, false
	if err := tracked(func(rel string) bool {
		had = true
		_, err := os.Lstat(names.Join(fc.LocalDir, rel))
		found = err == nil
		return !found
	}); err != nil {
		return "", err
	}
	if had && !found && !marked {
		return "", &rootError{fmt.Sprintf("%s holds none of the files that were backed up from it. Is its disk connected? The backup is paused and keeps its files. "+
			"If they were deleted on purpose, create an empty file named %s in the folder.", fc.LocalDir, FolderMarkerName)}
	}
	return id, m.state.SaveKV(kvRootPfx+fc.ID, []byte(id))
}

// confirmBackupSource is called after the scan and before any deletion is recorded: the disk may
// have disappeared while it was read.
func confirmBackupSource(fc FolderConfig, id string) error {
	now, err := rootIdentity(fc.LocalDir)
	if err != nil {
		return errNoRoot(fc.LocalDir, err)
	}
	if now != id {
		return &rootError{fmt.Sprintf("%s was replaced while it was read. The backup keeps its files.", fc.LocalDir)}
	}
	return nil
}

// FolderProblem returns why a registered folder cannot be synced at the moment, or was not in the last
// pass, or "".
func FolderProblem(dataDir string, fc FolderConfig) string {
	if fc.Normalize() != nil {
		return ""
	}
	check := requireMarker
	if fc.Mode == ModeBackup {
		check = func(dir string) error { _, err := inspectRoot(dir); return err }
	} else if !folderJoined(dataDir, fc.ID) {
		check = func(string) error { return nil } // gets its directory and marker with the first sync
	}
	if err := check(fc.LocalDir); err != nil {
		return err.Error()
	}
	var last folderPause
	if json.Unmarshal(readStateKV(dataDir, kvPausedPfx+fc.ID), &last) != nil || last.Reason == "" {
		return ""
	}
	return fmt.Sprintf("%s (since %s)", last.Reason, last.Since.Local().Format("2006-01-02 15:04"))
}
