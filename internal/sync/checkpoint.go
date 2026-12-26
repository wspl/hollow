package hsync

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"time"
)

// Checkpoints
//
// A checkpoint holds the whole state, so that a device that joins or was away for long does not have to
// read all journals, and gc can delete them. That of a large vault has more than a hundred megabytes. So
// it is written only when it is worth that, and read only by those who need it: its writer announces with
// its heartbeats what is in it.

const (
	// journalCost is how many bytes of a large download take as long as one more small object.
	journalCost = 256 << 10
	// maxCheckpointAge is after how long any change is worth a checkpoint.
	maxCheckpointAge = 24 * time.Hour
	// journalFetches is how many journals are downloaded at the same time.
	journalFetches = 8
)

// checkpointInfo describes a checkpoint.
type checkpointInfo struct {
	Path    string            `json:"path"`
	AtMS    int64             `json:"at"`
	Size    int64             `json:"size"`
	VV      VersionVector     `json:"vv"`
	Covered map[string]uint64 `json:"covered"` // the last journal of each device that is in it with all before it
}

func (cp *Checkpoint) info(path string, size int64) *checkpointInfo {
	return &checkpointInfo{Path: path, AtMS: cp.HLC.PhysMS, Size: size, VV: cp.VV, Covered: cp.CoveredJournals}
}

// announcedLocked returns what is known of a checkpoint without reading it: nothing if a version up to
// v0.5.7 has written it, or if its writer has written another one since.
func (e *Engine) announcedLocked(path string) *checkpointInfo {
	for _, hb := range e.devices {
		if hb.Checkpoint != nil && hb.Checkpoint.Path == path {
			return hb.Checkpoint
		}
	}
	return nil
}

func (e *Engine) noteCheckpointLocked(c *checkpointInfo) {
	if e.checkpoint == nil || c.VV.Dominates(e.checkpoint.VV) {
		e.checkpoint = c
		e.dirty++
	}
}

// contiguousLocked returns for each device up to which journal this one knows all of them.
func (e *Engine) contiguousLocked() map[string]uint64 {
	later := make(map[string]map[uint64]bool)
	for p := range e.appliedObjects {
		if dev, seq, ok := ParseJournalObjectPath(p); ok && seq > e.coveredJournals[dev] {
			if later[dev] == nil {
				later[dev] = make(map[uint64]bool)
			}
			later[dev][seq] = true
		}
	}
	out := maps.Clone(e.coveredJournals)
	for dev, seqs := range later {
		upTo := out[dev]
		for seqs[upTo+1] {
			upTo++
		}
		if upTo > 0 {
			out[dev] = upTo
		}
	}
	return out
}

// journalsSufficeLocked reports whether journals, which are listed and not applied yet, bring all that is in
// a checkpoint, and without taking longer than the checkpoint.
func (e *Engine) journalsSufficeLocked(o CloudObject, c *checkpointInfo, journals []CloudObject) bool {
	listed := make(map[string]int64, len(journals))
	for _, j := range journals {
		listed[j.Path] = j.Size
	}
	have := e.contiguousLocked()
	var cost int64
	for dev, upTo := range c.Covered {
		for seq := have[dev] + 1; seq <= upTo; seq++ {
			path := JournalObjectPath(dev, seq)
			if e.appliedObjects[path] {
				continue
			}
			size, ok := listed[path]
			if !ok {
				return false // a gc has deleted it
			}
			cost += size + journalCost
		}
	}
	return cost <= cmp.Or(o.Size, c.Size)
}

// fetchCheckpoint downloads and applies a checkpoint.
func (e *Engine) fetchCheckpoint(ctx context.Context, o CloudObject) (applied int, err error) {
	enc, err := e.store.GetObject(ctx, o.RemoteID)
	if err != nil {
		return 0, fmt.Errorf("get checkpoint %s: %w", o.Path, err)
	}
	cp, err := DecodeCheckpoint(e.cfg.MasterKey, enc)
	if err != nil {
		return 0, fmt.Errorf("decode checkpoint %s: %w", o.Path, err)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	applied = e.applyCheckpointLocked(cp)
	e.noteCheckpointLocked(cp.info(o.Path, int64(len(enc))))
	e.markAppliedLocked(o.Path)
	return applied, nil
}

// neededCheckpoints applies the new checkpoints that this device needs before it reads the journals. It
// returns the other ones.
func (e *Engine) neededCheckpoints(ctx context.Context, news *remoteNews) (applied int, rest []CloudObject, err error) {
	for i, o := range slices.Backward(news.checkpoints) {
		e.mu.Lock()
		c := e.announcedLocked(o.Path)
		// Of those that nobody has announced, the newest one has what is in the other ones.
		need := c == nil && i == len(news.checkpoints)-1 || c != nil && !e.journalsSufficeLocked(o, c, news.journals)
		e.mu.Unlock()
		if !need {
			rest = append(rest, o)
			continue
		}
		n, err := e.fetchCheckpoint(ctx, o)
		if applied += n; err != nil {
			return applied, nil, err
		}
	}
	return applied, rest, nil
}

// passOverLocked marks a checkpoint as known if there is nothing new in it. It returns false if there is: it can
// have changes that its writer had not published yet.
func (e *Engine) passOverLocked(o CloudObject) bool {
	c := e.announcedLocked(o.Path)
	if c != nil {
		if !e.State.VV.Dominates(c.VV) {
			return false
		}
		e.noteCheckpointLocked(c)
	}
	e.markAppliedLocked(o.Path)
	return true
}

// CheckpointDue reports whether a new checkpoint is worth it: if a joining device had to read about as much
// again after the newest one, or a tenth of all changes came later, or it is old.
func (e *Engine) CheckpointDue() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.nextOpSeq == 0 || len(e.pendingOps) > 0 {
		return false
	}
	c := e.checkpoint
	if c == nil {
		return true
	}
	changes := 0
	for dev, seq := range e.State.VV {
		if seq > c.VV[dev] {
			changes += int(seq - c.VV[dev])
		}
	}
	if changes == 0 {
		return false
	}
	if changes*10 >= len(e.State.SeenOps) || e.cfg.NowFn().UnixMilli()-c.AtMS >= maxCheckpointAge.Milliseconds() {
		return true
	}
	var journals int64
	for dev, seq := range e.contiguousLocked() {
		if seq > c.Covered[dev] {
			journals += int64(seq - c.Covered[dev])
		}
	}
	return journals*journalCost >= c.Size
}

// WriteCheckpoint persists a full encrypted Checkpoint to cloud so new devices catch up in 1 GET.
func (e *Engine) WriteCheckpoint(ctx context.Context) (string, error) {
	e.mu.Lock()
	// Joining devices skip these journals, and gc can delete them.
	covered := e.contiguousLocked()
	e.coveredJournals = maps.Clone(covered)
	hlc := e.clock.Tick()
	cp := &Checkpoint{
		Version:         WireFormatVersion,
		DeviceID:        e.cfg.DeviceID,
		HLC:             hlc,
		StableHLC:       e.stableHLC,
		VV:              e.State.VV.Clone(),
		MoveOps:         e.State.moves(),
		Revs:            maps.Clone(e.State.Revs), // what is in it never changes, see revisions.with
		DroppedRevs:     e.State.droppedRevs(),
		Attrs:           maps.Clone(e.State.Attrs),
		PackTombstones:  slices.Collect(maps.Values(e.State.PackTombstones)),
		Packs:           slices.Collect(maps.Values(e.packs)),
		CoveredJournals: covered,
	}
	objPath := CheckpointObjectPath(hlc, e.cfg.DeviceID)
	size := 0
	if e.checkpoint != nil {
		size = int(e.checkpoint.Size)
	}
	e.mu.Unlock()

	enc, err := EncodeCheckpoint(e.cfg.MasterKey, cp, size)
	if err != nil {
		return "", err
	}
	// Whoever sees the checkpoint should know by then whether to read it.
	info := cp.info(objPath, int64(len(enc)))
	if err := e.publishHeartbeat(ctx, info); err != nil {
		return "", fmt.Errorf("announce the checkpoint: %w", err)
	}
	if _, err := e.store.PutObject(ctx, objPath, enc); err != nil {
		return "", err
	}
	e.mu.Lock()
	e.markAppliedLocked(objPath)
	e.checkpoint = info
	e.dirty++
	e.mu.Unlock()
	return objPath, nil
}

// PruneObsoleteJournals deletes the journals that are in a checkpoint, and all but the newest two
// checkpoints. Everything has to be older than grace, so that no device misses it that looks regularly.
func (e *Engine) PruneObsoleteJournals(ctx context.Context, grace time.Duration) (deletedJournals, deletedCheckpoints int, err error) {
	cpObjs, err := e.store.ListObjects(ctx, PrefixCheckpoints)
	if err != nil {
		return 0, 0, fmt.Errorf("prune journals: list checkpoints: %w", err)
	}
	slices.SortFunc(cpObjs, func(a, b CloudObject) int { return cmp.Compare(a.Path, b.Path) })
	now := e.cfg.NowFn()
	young := func(o CloudObject) bool { return grace > 0 && !o.ModTime.IsZero() && now.Sub(o.ModTime) < grace }
	at := len(cpObjs) - 1
	for at >= 0 && young(cpObjs[at]) {
		at--
	}
	if at < 0 {
		return 0, 0, nil
	}

	// Reading it also makes sure that it can be read.
	enc, err := e.store.GetObject(ctx, cpObjs[at].RemoteID)
	if err != nil {
		return 0, 0, fmt.Errorf("prune journals: read checkpoint: %w", err)
	}
	covered, err := decodeCovered(e.cfg.MasterKey, enc)
	if err != nil {
		return 0, 0, fmt.Errorf("prune journals: decode checkpoint: %w", err)
	}
	if len(covered) > 0 {
		jnlObjs, jerr := e.store.ListObjects(ctx, PrefixJournals)
		if jerr != nil {
			return 0, 0, fmt.Errorf("prune journals: list journals: %w", jerr)
		}
		for _, o := range jnlObjs {
			dev, seq, ok := ParseJournalObjectPath(o.Path)
			if !ok || seq == 0 || seq > covered[dev] || young(o) {
				continue
			}
			if e.store.DeleteObject(ctx, o.RemoteID) == nil {
				deletedJournals++
			}
		}
	}
	for _, o := range cpObjs[:min(at, max(0, len(cpObjs)-2))] {
		if !young(o) && e.store.DeleteObject(ctx, o.RemoteID) == nil {
			deletedCheckpoints++
		}
	}
	return deletedJournals, deletedCheckpoints, nil
}
