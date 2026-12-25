package dirsync

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"slices"
	"strings"
	"time"
)

// MissedFile is a file or directory that the last pass could not read or, in a synced folder, not put
// in place. The pass has done everything else. What a backup holds of it is older, or nothing.
type MissedFile struct {
	Path     string    `json:"path"`
	Reason   string    `json:"reason"`
	Since    time.Time `json:"since"`  // the first of the passes in a row that missed it
	Passes   int       `json:"passes"` // how many those are
	HasOlder bool      `json:"has_older_version"`
	Failed   bool      `json:"failed"`         // it needs attention; otherwise the next pass will probably get it
	Sync     bool      `json:"sync,omitempty"` // in a synced folder, where there is no older version to tell about
}

func (f MissedFile) String() string {
	var notes []string
	switch {
	case f.Sync:
	case f.HasOlder:
		notes = append(notes, "the backup has an older version")
	default:
		notes = append(notes, "the backup has no version of it")
	}
	if f.Passes > 1 {
		notes = append(notes, fmt.Sprintf("missed %d times in a row since %s", f.Passes, f.Since.Local().Format("2006-01-02 15:04")))
	}
	if len(notes) == 0 {
		return f.Path + ": " + f.Reason
	}
	return fmt.Sprintf("%s: %s (%s)", f.Path, f.Reason, strings.Join(notes, "; "))
}

// A file in use is usually free in the next pass. After this many passes and this much time it is
// not, and the backup counts as failed.
const (
	missedPasses = 3
	missedFor    = time.Hour
)

// putOff leaves a file of a backup for the next pass. hopeless means that waiting will not help.
func (r *FolderReport) putOff(rel, reason string, hasOlder, hopeless bool) {
	r.DeferredLocked = append(r.DeferredLocked, rel)
	r.Missed = append(r.Missed, MissedFile{Path: rel, Reason: reason, HasOlder: hasOlder, Failed: hopeless})
}

// putOffFile is putOff for a file that could not be read. It returns false if err has another cause,
// such as a failed upload, that concerns more than this file.
func (r *FolderReport) putOffFile(rel, abs string, err error, hasOlder bool) bool {
	var pe *os.PathError
	var de *databaseError
	switch {
	case errors.Is(err, os.ErrNotExist): // deleted since the directory was read: nothing is missing
		r.DeferredLocked = append(r.DeferredLocked, rel)
	case errors.As(err, &de) && isSQLiteBusyErr(err):
		r.putOff(rel, "the database is busy", hasOlder, false)
	case errors.As(err, &de): // a full disk or a damaged file stay as they are
		r.putOff(rel, fmt.Sprintf("cannot copy the database: %v", err), hasOlder, true)
	case errors.Is(err, errFileChangedMidRead):
		r.putOff(rel, "it changed while it was read", hasOlder, false)
	case isLockedFileErr(err):
		r.putOff(rel, "another program keeps it locked", hasOlder, false)
	case errors.As(err, &pe) && pe.Path == abs:
		r.putOff(rel, fmt.Sprintf("%s: %v", cannotRead, pe.Err), hasOlder, true)
	default:
		return false
	}
	return true
}

func notComplete(mode Mode) string {
	if mode == ModeBackup {
		return "is not backed up completely"
	}
	return "is not synced completely"
}

// trackMissed completes what a pass over a folder has missed with what earlier passes did. It
// returns what to save, and whether that has changed.
func (m *Manager) trackMissed(fc FolderConfig, opts SyncOptions, rep *FolderReport) (raw []byte, changed bool, err error) {
	saved, err := m.state.LoadKV(kvMissedPfx + fc.ID)
	if err != nil {
		return nil, false, err
	}
	var last []MissedFile
	_ = json.Unmarshal(saved, &last)
	before := make(map[string]MissedFile, len(last))
	for _, f := range last {
		before[f.Path] = f
	}
	now := m.cfg.NowFn()
	slices.SortFunc(rep.Missed, func(a, b MissedFile) int { return strings.Compare(a.Path, b.Path) }) // folders are read in any order
	for i := range rep.Missed {
		f := &rep.Missed[i]
		b := before[f.Path]
		f.Since, f.Passes = b.Since, b.Passes+1
		if b.Passes == 0 {
			f.Since = now.UTC().Truncate(time.Second)
		}
		f.Failed = f.Failed || !f.Sync && f.Passes >= missedPasses && now.Sub(f.Since) >= missedFor
		if opts.plan != nil && f.Failed && !b.Failed { // nobody reads the report of a daemon's pass
			log.Printf("dirsync: %s %s: %s", fc.ID, notComplete(fc.Mode), f)
		}
	}
	raw = []byte{}
	if len(rep.Missed) > 0 {
		if raw, err = json.Marshal(rep.Missed); err != nil {
			return nil, false, err
		}
	}
	return raw, !bytes.Equal(raw, saved), nil
}

// MissedFiles returns what the last pass over a registered folder has missed.
func MissedFiles(dataDir string, fc FolderConfig) []MissedFile {
	var out []MissedFile
	if fc.Normalize() == nil {
		_ = json.Unmarshal(readStateKV(dataDir, kvMissedPfx+fc.ID), &out)
	}
	return out
}

// failedFiles returns an error if a pass has missed files that need attention.
func (r *FolderReport) failedFiles() error {
	const show = 3
	var failed []string
	for _, f := range r.Missed {
		if f.Failed {
			failed = append(failed, f.String())
		}
	}
	if len(failed) == 0 {
		return nil
	}
	if n := len(failed); n > show {
		failed = append(failed[:show], fmt.Sprintf("and %d more", n-show))
	}
	return fmt.Errorf("folder %s %s: %s", r.FolderID, notComplete(r.Mode), strings.Join(failed, "; "))
}
