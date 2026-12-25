package dirsync

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

// closedPaths holds what a scan could not read, by path: directories that cannot be listed, and
// paths whose status cannot be read. Whatever is known about these paths, and about everything below
// them, is neither confirmed nor refuted by the scan. It must not be taken for deleted.
type closedPaths map[string]error

// covers reports whether the scan says nothing about a path that it has not found.
func (c closedPaths) covers(rel string) bool {
	if len(c) == 0 {
		return false
	}
	for p := rel; p != ""; p = parentRel(p) {
		if c[p] != nil {
			return true
		}
	}
	return false
}

func (c closedPaths) dropBelow(dir string) {
	for rel := range c {
		if rel == dir || strings.HasPrefix(rel, dir+"/") {
			delete(c, rel)
		}
	}
}

// noLinks is for users of Windows who may not create symbolic links. That is the default there, and no
// failure of the pass.
const noLinks = "cannot create symbolic links here"

// deny leaves a path of a synced folder for a later pass, for a reason that will not go away by
// itself. All paths in the same directory whose permissions are the reason count as one.
func (r *FolderReport) deny(rel, doing string, err error) {
	r.DeferredLocked = append(r.DeferredLocked, rel)
	r.denied++
	path, reason := rel, doing
	if errors.Is(err, syscall.EACCES) && doing == cannotWrite {
		path, reason = parentRel(rel), "cannot change what is in it"
		if path == "" {
			path = "."
		}
	}
	reason += ": " + plainCause(err)
	if id := [2]string{path, reason}; !r.told[id] {
		if r.told == nil {
			r.told = make(map[[2]string]bool)
		}
		r.told[id] = true
		r.Missed = append(r.Missed, MissedFile{Path: path, Reason: reason, Sync: true, Failed: doing != noLinks})
	}
}

const (
	cannotRead  = "cannot read it"
	cannotWrite = "cannot put it in place here"
)

// denyClosed reports what the scan of a synced folder could not read.
func (r *FolderReport) denyClosed(closed closedPaths) {
	for rel, err := range closed {
		r.deny(rel, cannotRead, err)
	}
}

// leaveOut leaves a file of a synced folder for a later pass if err is about this file alone. It
// returns false if err has another cause, such as a failed upload.
func (r *FolderReport) leaveOut(rel, abs string, err error) bool {
	var pe *fs.PathError
	switch {
	case isUnsettledFile(err):
		r.DeferredLocked = append(r.DeferredLocked, rel)
	case errors.As(err, &pe) && pe.Path == abs:
		r.deny(rel, cannotRead, err)
	default:
		return false
	}
	return true
}

// leaveUnplaced does the same for a path that could not be created, replaced, moved or deleted.
func (r *FolderReport) leaveUnplaced(rel string, err error) bool {
	switch {
	case isLockedFileErr(err):
		r.DeferredLocked = append(r.DeferredLocked, rel)
	case isPathErr(err):
		r.deny(rel, cannotWrite, err)
	default:
		return false
	}
	return true
}

// plainCause returns an error without the paths that the operating system's functions add.
func plainCause(err error) string {
	var pe *fs.PathError
	if errors.As(err, &pe) {
		return pe.Err.Error()
	}
	var le *os.LinkError
	if errors.As(err, &le) {
		return le.Err.Error()
	}
	return err.Error()
}

// folderPause is what the state keeps about a folder that the last pass has left out.
type folderPause struct {
	Reason string    `json:"reason"`
	Since  time.Time `json:"since"`
}

// noteFailure saves what folderFailure has returned for a folder in this pass, for FolderProblem.
func (m *Manager) noteFailure(id, reason string) error {
	raw, err := m.state.LoadKV(kvPausedPfx + id)
	if err != nil {
		return err
	}
	var last folderPause
	_ = json.Unmarshal(raw, &last)
	if last.Reason == reason {
		return nil
	}
	if reason == "" {
		return m.state.SaveKV(kvPausedPfx+id, []byte{})
	}
	if raw, err = json.Marshal(folderPause{reason, m.cfg.NowFn().UTC().Truncate(time.Second)}); err != nil {
		return err
	}
	return m.state.SaveKV(kvPausedPfx+id, raw)
}

// folderFailure returns the reason to pause a folder after an error that concerns only this one, such
// as a full disk or a command of the user that fails.
func folderFailure(fc FolderConfig, err error) *rootError {
	var he *hookError
	if errors.As(err, &he) {
		return &rootError{he.Error()}
	}
	path := ""
	var pe *fs.PathError
	var le *os.LinkError
	switch {
	case errors.As(err, &pe):
		path = pe.Path
	case errors.As(err, &le):
		path = le.New
	}
	if path != fc.LocalDir && !strings.HasPrefix(path, strings.TrimSuffix(fc.LocalDir, string(filepath.Separator))+string(filepath.Separator)) {
		return nil
	}
	return &rootError{err.Error()}
}
