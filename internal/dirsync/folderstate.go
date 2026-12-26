package dirsync

import (
	"encoding/json"
	"hash/maphash"
	"maps"
	"strconv"
	"time"

	hsync "github.com/wspl/hollow/internal/sync"
)

// folderState is what the Manager keeps in memory about one folder. After a failed pass it stays
// as it is: the engine keeps the ops it recorded, and a baseline rolled back to the database would
// make the next pass record the same local changes a second time.
type folderState struct {
	baseline   map[string]*BaselineEntry
	saved      map[string]uint64 // fingerprint of every baseline row in the database
	lastScanNS int64
	savedScan  bool
	view       *diskView // nil unless a directory watch keeps it current

	// reflects tells which ops of other devices were known when the folder last matched the vault.
	// Later ones may not have reached the disk yet, because a download failed or a file was locked,
	// so a deletion made here must not cover them.
	reflects      hsync.VersionVector
	savedReflects hsync.VersionVector

	joined      bool // the folder has had its marker
	savedJoined bool
	unmarked    bool // the marker was missing when the current pass began

	applying        *applyLog // what an unfinished pass was about to do on disk
	applyingChanged bool      // since it was saved

	// The folder matches the vault as of treeVersion, unless settled is false.
	treeVersion uint64
	settled     bool
	conflicts   int

	readCost time.Duration // how long reading the directory took last time
}

var fingerprintSeed = maphash.MakeSeed()

func fingerprint(e *BaselineEntry) uint64 {
	var h maphash.Hash
	h.SetSeed(fingerprintSeed)
	str := func(s string) {
		_, _ = h.WriteString(s)
		_ = h.WriteByte(0)
	}
	num := func(vs ...uint64) {
		for _, v := range vs {
			maphash.WriteComparable(&h, v)
		}
	}
	str(e.ObjID)
	str(e.MergedObjs)
	str(e.HeadRev)
	str(e.ConflictKind)
	str(e.ConflictRev)
	str(e.ContentHash)
	str(e.Target)
	conflict := uint64(0)
	if e.IsConflict {
		conflict = 1
	}
	num(uint64(e.Kind), conflict, uint64(e.Size), uint64(e.MtimeNS), uint64(e.Mode), e.DevID, e.InoID, uint64(len(e.Extents)))
	for _, ex := range e.Extents {
		num(uint64(ex.FileOffset), uint64(ex.Length), uint64(ex.BlobOffset))
		str(ex.BlobHash)
	}
	return h.Sum64()
}

func (m *Manager) folderStateLocked(fc FolderConfig) (*folderState, error) {
	if fs := m.states[fc.ID]; fs != nil {
		return fs, nil
	}
	fs := &folderState{}
	if err := m.reloadLocked(fc.ID, fs); err != nil {
		return nil, err
	}
	if raw, _ := m.state.LoadKV(kvLastScanPfx + fc.ID); len(raw) > 0 {
		fs.lastScanNS, _ = strconv.ParseInt(string(raw), 10, 64)
		fs.savedScan = true
	}
	if raw, _ := m.state.LoadKV(kvReflectsPfx + fc.ID); len(raw) > 0 && json.Unmarshal(raw, &fs.reflects) == nil {
		fs.savedReflects = fs.reflects
	} else if len(fs.baseline) > 0 {
		fs.reflects = m.othersObserved() // written by a version that only saved completed passes
	} else {
		fs.reflects = hsync.VersionVector{}
	}
	if raw, _ := m.state.LoadKV(kvJoinedPfx + fc.ID); len(raw) > 0 {
		fs.joined, fs.savedJoined = true, true
	}
	m.states[fc.ID] = fs
	return fs, nil
}

// reloadLocked sets the baseline and the applyLog to what was saved last.
func (m *Manager) reloadLocked(id string, fs *folderState) error {
	bl, err := m.state.LoadBaseline(id)
	if err != nil {
		return err
	}
	raw, err := m.state.LoadKV(kvApplyingPfx + id)
	if err != nil {
		return err
	}
	fs.baseline, fs.saved = bl, make(map[string]uint64, len(bl))
	for rel, e := range bl {
		fs.saved[rel] = fingerprint(e)
	}
	fs.applying, fs.applyingChanged = nil, false
	fs.loadApplying(raw)
	return nil
}

// othersObserved returns which ops of other devices the engine has applied.
func (m *Manager) othersObserved() hsync.VersionVector {
	vv := m.eng.Observed()
	delete(vv, m.eng.DeviceID())
	return vv
}

// commitOptions says what to write besides the changes the Manager finds itself.
type commitOptions struct {
	kv map[string][]byte
	// placed limits the search for baseline changes to these paths of folder placedIn.
	placedIn string
	placed   []string
	// applied says that everything in the folder's applyLog is in the baseline now.
	applied *folderState
	// engine writes the engine state even if only the time of the last poll has moved.
	engine bool
	// midPass leaves the engine state to the end of the pass and writes only what a pull, with which
	// every process starts, does not bring back. The state grows with the vault, and a pass commits
	// several times.
	midPass bool
}

// minEngineSave is how much has to change before the state of the engine is written as a whole again.
var minEngineSave = 1 << 20

// commitLocked writes what changed since the last commit: baseline rows, and the engine state with
// them, in one transaction. Without changes it writes nothing.
func (m *Manager) commitLocked(opt commitOptions) (err error) {
	c := &stateCommit{kv: opt.kv}
	defer func() {
		if err != nil {
			m.eng.SaveFailed()
		}
	}()
	engVersion := m.eng.SaveVersion()
	var engineSize int
	if opt.midPass {
		if engVersion != m.savedEngine && engVersion != m.savedOutbox && m.eng.HasPending() {
			raw, err := m.eng.MarshalOutbox()
			if err != nil {
				return err
			}
			c.outbox = raw
		}
	} else if opt.engine || engVersion != m.savedEngine {
		if c.delta, err = m.eng.MarshalDelta(); err != nil {
			return err
		}
		if c.nDelta = m.deltas; c.delta == nil || m.deltaSize+len(c.delta) > max(minEngineSave, m.engineSize) {
			c.delta = nil
			if c.engine, engineSize, err = compressedSnapshot(m.eng, m.engineComp); err != nil {
				return err
			}
		}
	}

	type change struct {
		fs    *folderState
		rel   string
		print uint64
		gone  bool
	}
	var changes []change
	setKV := func(key string, val []byte) {
		if c.kv == nil {
			c.kv = make(map[string][]byte)
		}
		c.kv[key] = val
	}
	diff := func(id string, fs *folderState, rel string) {
		e, ok := fs.baseline[rel]
		prev, had := fs.saved[rel]
		switch {
		case ok:
			if fp := fingerprint(e); !had || fp != prev {
				if c.upserts == nil {
					c.upserts = make(map[string][]*BaselineEntry)
				}
				c.upserts[id] = append(c.upserts[id], e)
				changes = append(changes, change{fs: fs, rel: rel, print: fp})
			}
		case had:
			if c.deletes == nil {
				c.deletes = make(map[string][]string)
			}
			c.deletes[id] = append(c.deletes[id], rel)
			changes = append(changes, change{fs: fs, rel: rel, gone: true})
		}
	}
	if fs := opt.applied; fs != nil && fs.applying != nil {
		// Directories stay open until the end of the pass.
		fs.applying, fs.applyingChanged = &applyLog{Opened: fs.applying.Opened}, true
	}
	var reflects, joined, applying, scanned []*folderState
	for id, fs := range m.states {
		if fs.applyingChanged {
			raw := []byte{}
			if !fs.applying.empty() {
				var err error
				if raw, err = json.Marshal(fs.applying); err != nil {
					return err
				}
			}
			setKV(kvApplyingPfx+id, raw)
			applying = append(applying, fs)
		}
		if fs.joined && !fs.savedJoined {
			setKV(kvJoinedPfx+id, []byte("1"))
			joined = append(joined, fs)
		}
		if fs.savedReflects == nil || !maps.Equal(fs.reflects, fs.savedReflects) {
			raw, err := json.Marshal(fs.reflects)
			if err != nil {
				return err
			}
			setKV(kvReflectsPfx+id, raw)
			reflects = append(reflects, fs)
		}
	}
	if opt.placed != nil {
		for _, rel := range opt.placed {
			diff(opt.placedIn, m.states[opt.placedIn], rel)
		}
	} else {
		for id, fs := range m.states {
			for rel := range fs.baseline {
				diff(id, fs, rel)
			}
			for rel := range fs.saved {
				if _, ok := fs.baseline[rel]; !ok {
					diff(id, fs, rel)
				}
			}
			// The time of the last scan matters next to rows it wrote: it tells which of them were so
			// fresh that a later edit could hide behind the same timestamp. The first one also tells that
			// the folder has been synced, even if there is nothing in it.
			if len(c.upserts[id])+len(c.deletes[id]) > 0 || !opt.midPass && !fs.savedScan && fs.lastScanNS > 0 {
				setKV(kvLastScanPfx+id, []byte(strconv.FormatInt(fs.lastScanNS, 10)))
				scanned = append(scanned, fs)
			}
		}
	}

	step()
	if err := m.state.Commit(c); err != nil {
		return err
	}
	switch {
	case c.engine != nil:
		m.savedEngine, m.engineComp, m.engineSize, m.deltaSize, m.deltas = engVersion, len(c.engine), engineSize, 0, 0
	case c.delta != nil:
		m.savedEngine, m.deltaSize, m.deltas = engVersion, m.deltaSize+len(c.delta), m.deltas+1
	}
	if c.outbox != nil {
		m.savedOutbox = engVersion
	}
	for _, fs := range reflects {
		fs.savedReflects = fs.reflects
	}
	for _, fs := range joined {
		fs.savedJoined = true
	}
	for _, fs := range scanned {
		fs.savedScan = true
	}
	for _, fs := range applying {
		fs.applyingChanged = false
	}
	for _, ch := range changes {
		if ch.gone {
			delete(ch.fs.saved, ch.rel)
		} else {
			ch.fs.saved[ch.rel] = ch.print
		}
	}
	return nil
}
