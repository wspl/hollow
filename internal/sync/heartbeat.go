package hsync

import (
	"context"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultHeartbeatInterval = time.Hour
	defaultHeartbeatKeep     = 2
	maxHeartbeatFetchTries   = 5
)

// heartbeatRef locates one heartbeat object this device published and has not deleted yet.
type heartbeatRef struct {
	Seq      uint64 `json:"s"`
	RemoteID string `json:"r"`
}

// heartbeatDueLocked reports whether this device should advertise itself again.
//
// Peers gate tombstones and physical deletes on ObservedVV, so a heartbeat is due once the version
// vector has grown, at most once per minGap. Without changes it only refreshes liveness, which must
// happen well within DeviceActiveTTL: a device that peers consider gone no longer blocks their GC.
func (e *Engine) heartbeatDueLocked(minGap time.Duration) bool {
	last, ok := e.devices[e.cfg.DeviceID]
	if !ok {
		return true
	}
	age := e.cfg.NowFn().Sub(time.Unix(0, last.SeenAtNS))
	if age < 0 || age >= e.cfg.HeartbeatInterval {
		return true
	}
	return age >= minGap && !last.ObservedVV.Dominates(e.State.VV)
}

// PublishHeartbeatIfDue publishes a heartbeat when heartbeatDueLocked asks for one.
func (e *Engine) PublishHeartbeatIfDue(ctx context.Context, minGap time.Duration) (published bool, err error) {
	e.mu.Lock()
	due := e.heartbeatDueLocked(minGap)
	e.mu.Unlock()
	if !due {
		return false, nil
	}
	if err := e.PublishHeartbeat(ctx); err != nil {
		return false, err
	}
	return true, nil
}

// PublishHeartbeat writes an encrypted DeviceHeartbeat advertising this device's ObservedVV, then
// deletes the ones it supersedes. The new object lands first, so at every moment at least one
// heartbeat of this device is visible to peers.
func (e *Engine) PublishHeartbeat(ctx context.Context) error {
	e.mu.Lock()
	last := e.devices[e.cfg.DeviceID].Checkpoint
	e.mu.Unlock()
	return e.publishHeartbeat(ctx, last)
}

func (e *Engine) publishHeartbeat(ctx context.Context, checkpoint *checkpointInfo) error {
	e.mu.Lock()
	seq := e.nextHBSeq + 1
	hb := &DeviceHeartbeat{
		Version:    WireFormatVersion,
		DeviceID:   e.cfg.DeviceID,
		Hostname:   e.cfg.Hostname,
		OS:         e.cfg.OS,
		Seq:        seq,
		HLC:        e.clock.Tick(),
		SeenAtNS:   e.cfg.NowFn().UnixNano(),
		ObservedVV: e.State.VV.Clone(),
		Checkpoint: checkpoint,
	}
	objPath := HeartbeatObjectPath(e.cfg.DeviceID, seq)
	e.mu.Unlock()

	enc, err := EncodeHeartbeat(e.cfg.MasterKey, hb)
	if err != nil {
		return err
	}
	rid, err := e.store.PutObject(ctx, objPath, enc)
	if err != nil {
		return err
	}

	e.mu.Lock()
	e.nextHBSeq = seq
	e.devices[e.cfg.DeviceID] = *hb
	refs := make([]heartbeatRef, 0, len(e.ownHeartbeats)+1)
	for _, r := range e.ownHeartbeats {
		// A sequence number reused after a crash overwrites the same object on some backends.
		if r.Seq != seq && r.RemoteID != rid {
			refs = append(refs, r)
		}
	}
	refs = append(refs, heartbeatRef{Seq: seq, RemoteID: rid})
	e.ownHeartbeats = refs
	var stale []heartbeatRef
	if n := len(refs) - e.cfg.HeartbeatKeep; n > 0 {
		stale = append(stale, refs[:n]...)
	}
	e.dirty++
	e.mu.Unlock()

	for _, r := range stale {
		if e.store.DeleteObject(ctx, r.RemoteID) != nil {
			break // retried with the next heartbeat
		}
		e.mu.Lock()
		if len(e.ownHeartbeats) > 0 && e.ownHeartbeats[0] == r {
			e.ownHeartbeats = e.ownHeartbeats[1:]
		}
		e.mu.Unlock()
	}
	return nil
}

// absorbHeartbeats fetches the newest unseen heartbeat of every peer. Superseded ones are never
// downloaded: a heartbeat replaces all earlier ones of its device.
func (e *Engine) absorbHeartbeats(ctx context.Context, objs []CloudObject) {
	newest := make(map[string]CloudObject)
	newestSeq := make(map[string]uint64)
	e.mu.Lock()
	for dev, r := range e.heartbeatRetry {
		if _, seq, ok := ParseHeartbeatObjectPath(r.obj.Path); ok && seq > e.devices[dev].Seq {
			newest[dev], newestSeq[dev] = r.obj, seq
		} else {
			delete(e.heartbeatRetry, dev)
		}
	}
	for _, o := range objs {
		dev, seq, ok := ParseHeartbeatObjectPath(o.Path)
		if !ok {
			continue
		}
		if dev == e.cfg.DeviceID {
			// After a crash or a restored data directory the cloud may be ahead of the local
			// counter. Peers ignore sequence numbers they have already passed, so continue above it.
			if seq > e.nextHBSeq {
				e.nextHBSeq = seq
				e.dirty++
			}
			continue
		}
		if seq > e.devices[dev].Seq && seq > newestSeq[dev] {
			newest[dev], newestSeq[dev] = o, seq
		}
	}
	e.mu.Unlock()

	for dev, o := range newest {
		var hb *DeviceHeartbeat
		enc, err := e.store.GetObject(ctx, o.RemoteID)
		if err == nil {
			hb, err = DecodeHeartbeat(e.cfg.MasterKey, enc)
		}
		e.mu.Lock()
		if err != nil {
			// An unknown device does not block GC, so do not give up after one failed download.
			r := e.heartbeatRetry[dev]
			if r.obj.Path != o.Path {
				r = heartbeatRetry{obj: o}
			}
			if r.tries++; r.tries < maxHeartbeatFetchTries {
				e.heartbeatRetry[dev] = r
			} else {
				delete(e.heartbeatRetry, dev)
			}
		} else {
			delete(e.heartbeatRetry, dev)
			if cur, ok := e.devices[hb.DeviceID]; !ok || hb.Seq > cur.Seq {
				e.devices[hb.DeviceID] = *hb
				e.dirty++
			}
		}
		e.mu.Unlock()
	}
}

type heartbeatRetry struct {
	obj   CloudObject
	tries int
}

// SweepHeartbeats deletes heartbeat objects that newer ones supersede, keeping the newest
// HeartbeatKeep of each device. deviceID limits the sweep to one device; "" covers all of them,
// including retired ones. It clears what versions up to v0.4.2 left behind, about one object per
// second and device.
func (e *Engine) SweepHeartbeats(ctx context.Context, deviceID string, workers int) (deleted int, err error) {
	prefix := PrefixDevices
	if deviceID != "" {
		prefix += deviceID + "/"
	}
	objs, err := e.store.ListObjects(ctx, prefix)
	if err != nil {
		return 0, err
	}
	type item struct {
		obj CloudObject
		seq uint64
	}
	byDev := make(map[string][]item)
	for _, o := range objs {
		if dev, seq, ok := ParseHeartbeatObjectPath(o.Path); ok && (deviceID == "" || dev == deviceID) {
			byDev[dev] = append(byDev[dev], item{obj: o, seq: seq})
		}
	}
	var stale []CloudObject
	for _, items := range byDev {
		sort.Slice(items, func(i, j int) bool {
			if items[i].seq != items[j].seq {
				return items[i].seq > items[j].seq
			}
			return items[i].obj.ModTime.After(items[j].obj.ModTime)
		})
		// A device restored from an old data directory restarts at a lower sequence number, so the
		// most recently written object stays as well.
		latest := 0
		for i := range items {
			if items[i].obj.ModTime.After(items[latest].obj.ModTime) {
				latest = i
			}
		}
		for i := e.cfg.HeartbeatKeep; i < len(items); i++ {
			if i != latest {
				stale = append(stale, items[i].obj)
			}
		}
	}
	if len(stale) == 0 {
		return 0, nil
	}

	var done atomic.Int64
	var next atomic.Int64
	var wg sync.WaitGroup
	for range min(max(workers, 1), len(stale)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				i := int(next.Add(1)) - 1
				if i >= len(stale) {
					return
				}
				// Another device may be sweeping too; what is already gone needs no retry.
				if e.store.DeleteObject(ctx, stale[i].RemoteID) == nil {
					done.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	return int(done.Load()), ctx.Err()
}
