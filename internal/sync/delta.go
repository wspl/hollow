package hsync

import (
	"encoding/json"
	"fmt"
	"time"
)

// Deltas
//
// The state of an engine grows with the vault, to tens of megabytes. Writing all of it after every change
// would take longer than the change, and wear out the disk. So most of the time only what is new is
// written. A snapshot and the deltas since then, in their order, restore the engine.

// unsaved is what has changed since the last snapshot or delta.
type unsaved struct {
	full      bool // too much, or something that no delta describes
	ops       []Op
	packs     []string // that have become known
	pending   []string // that wait to be published
	published []string
	deleted   []string
	applied   []string
}

func (u *unsaved) note(list *[]string, id string) {
	if !u.full {
		*list = append(*list, id)
	}
}

type engineDelta struct {
	NextOpSeq       uint64            `json:"next_op_seq"`
	NextBatchSeq    uint64            `json:"next_batch_seq"`
	NextHBSeq       uint64            `json:"next_hb_seq"`
	ClockLast       HLC               `json:"clock"`
	StableHLC       HLC               `json:"stable_hlc"`
	Ops             []Op              `json:"ops,omitempty"`
	FirstPending    uint64            `json:"first_pending,omitempty"` // own ops from this one on wait to be published
	Packs           []PackRecord      `json:"packs,omitempty"`
	Pending         []string          `json:"pending,omitempty"`
	Published       []string          `json:"published,omitempty"`
	Deleted         []string          `json:"deleted,omitempty"`
	Applied         []string          `json:"applied,omitempty"`
	CoveredJournals map[string]uint64 `json:"covered,omitempty"`
	Devices         []DeviceHeartbeat `json:"devices,omitempty"`
	OwnHeartbeats   []heartbeatRef    `json:"own_hbs,omitempty"`
	CheckpointVV    VersionVector     `json:"checkpoint_vv,omitempty"`
	ChangeToken     string            `json:"token,omitempty"`
	LastPullAtNS    int64             `json:"last_pull,omitempty"`
}

// MarshalDelta returns what has changed since the last snapshot or delta. It returns nil if only a new
// snapshot will do. If it cannot be saved, SaveFailed has to be called.
func (e *Engine) MarshalDelta() ([]byte, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	u := e.unsaved
	if u.full {
		return nil, nil
	}
	d := engineDelta{
		NextOpSeq: e.nextOpSeq, NextBatchSeq: e.nextBatchSeq, NextHBSeq: e.nextHBSeq,
		StableHLC: e.stableHLC, Ops: u.ops,
		Pending: u.pending, Published: u.published, Deleted: u.deleted, Applied: u.applied,
		CoveredJournals: e.coveredJournals, OwnHeartbeats: e.ownHeartbeats, CheckpointVV: e.checkpointVV, ChangeToken: e.changeToken,
	}
	e.clock.mu.Lock()
	d.ClockLast = e.clock.last
	e.clock.mu.Unlock()
	if len(e.pendingOps) > 0 {
		d.FirstPending = e.pendingOps[0].ID.Seq
	}
	for _, id := range u.packs {
		if pr, ok := e.packs[id]; ok {
			d.Packs = append(d.Packs, pr)
		}
	}
	for _, hb := range e.devices {
		d.Devices = append(d.Devices, hb)
	}
	if !e.lastPullAt.IsZero() {
		d.LastPullAtNS = e.lastPullAt.UnixNano()
	}
	raw, err := json.Marshal(d)
	if err != nil {
		return nil, err
	}
	e.unsaved = unsaved{}
	return raw, nil
}

// SaveFailed tells that the last snapshot or delta did not reach the disk.
func (e *Engine) SaveFailed() {
	e.mu.Lock()
	e.unsaved.full = true
	e.mu.Unlock()
}

// ApplyDelta continues UnmarshalSnapshot with one delta.
func (e *Engine) ApplyDelta(raw []byte) error {
	var d engineDelta
	if err := json.Unmarshal(raw, &d); err != nil {
		return fmt.Errorf("unmarshal sync engine delta: %w", err)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, pr := range d.Packs {
		e.indexPackLocked(pr)
	}
	e.foreign++
	for _, id := range d.Pending {
		if pr, ok := e.packs[id]; ok {
			e.pendingPacks[id] = pr
		}
	}
	for _, id := range d.Published {
		delete(e.pendingPacks, id)
	}
	for _, id := range d.Deleted {
		e.forgetPackLocked(id)
	}
	for _, op := range d.Ops {
		if e.applyLocked(op) && op.ID.Device == e.cfg.DeviceID {
			e.pendingOps = append(e.pendingOps, op)
		}
	}
	for len(e.pendingOps) > 0 && (d.FirstPending == 0 || e.pendingOps[0].ID.Seq < d.FirstPending) {
		e.pendingOps = e.pendingOps[1:]
	}
	for _, p := range d.Applied {
		e.markAppliedLocked(p)
	}
	for dev, seq := range d.CoveredJournals {
		e.coveredJournals[dev] = seq
	}
	for _, hb := range d.Devices {
		e.devices[hb.DeviceID] = hb
	}
	e.ownHeartbeats = d.OwnHeartbeats
	e.nextOpSeq, e.nextBatchSeq, e.nextHBSeq = d.NextOpSeq, d.NextBatchSeq, d.NextHBSeq
	e.clock.SetLast(d.ClockLast)
	e.stableHLC, e.checkpointVV, e.changeToken = d.StableHLC, d.CheckpointVV, d.ChangeToken
	if d.LastPullAtNS > 0 {
		e.lastPullAt = time.Unix(0, d.LastPullAtNS)
	}
	e.dirty++
	e.unsaved = unsaved{}
	return nil
}
