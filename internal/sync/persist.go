package hsync

import (
	"bytes"
	jsonv1 "encoding/json"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"io"
	"maps"
	"slices"
	"time"

	"github.com/wspl/hollow/internal/crypto"
)

// The state of a large vault is hundreds of megabytes of JSON. It is written and read piece by piece, and
// what is read goes straight into the structures that stay, so that neither needs much more memory than
// the engine itself.

// jsonOptions make JSON like the package encoding/json does, which older versions use. But that reads all
// into memory first, to report errors like it always has.
var jsonOptions = json.JoinOptions(jsonv1.DefaultOptionsV1(), jsonv1.ReportErrorsWithLegacySemantics(false), json.Deterministic(false))

type engineSnapshot struct {
	Version          uint32               `json:"v"`
	DeviceID         string               `json:"dev"`
	NextOpSeq        uint64               `json:"next_op"`
	NextBatchSeq     uint64               `json:"next_batch"`
	NextHBSeq        uint64               `json:"next_hb"`
	ClockLast        HLC                  `json:"clock_last"`
	VV               VersionVector        `json:"vv"`
	Packs            []PackRecord         `json:"packs,omitempty"` // before Revs, whose hashes are the same strings
	MoveOps          []moveOp             `json:"move_ops"`
	Revs             map[string]revisions `json:"revs"`
	DroppedRevs      map[string][]OpID    `json:"dropped_revs,omitempty"`
	Attrs            map[string]attrLWW   `json:"attrs,omitempty"`
	PackTombstones   []packTombstone      `json:"pack_tombstones,omitempty"`
	HardDeletedPacks []string             `json:"hard_deleted_packs,omitempty"`
	PendingPacks     []PackRecord         `json:"pending_packs,omitempty"`
	PendingOps       []Op                 `json:"pending_ops,omitempty"`
	AppliedObjects   []string             `json:"applied_objs,omitempty"`
	CoveredJournals  map[string]uint64    `json:"covered_journals,omitempty"`
	Devices          []DeviceHeartbeat    `json:"devices,omitempty"`
	ChangeToken      string               `json:"change_token,omitempty"`
	LastPullAtNS     int64                `json:"last_pull_ns,omitempty"`
	StableHLC        HLC                  `json:"stable_hlc,omitempty"`
	OwnHeartbeats    []heartbeatRef       `json:"own_hbs,omitempty"`
	Checkpoint       *checkpointInfo      `json:"checkpoint,omitempty"`
}

// In a snapshot or checkpoint, moves look like any other Op.

func (m moveOp) MarshalJSONTo(enc *jsontext.Encoder) error {
	op := m.full()
	return json.MarshalEncode(enc, &op)
}

func (m *moveOp) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	var op Op
	if err := json.UnmarshalDecode(dec, &op); err != nil {
		return err
	}
	*m = moveOpOf(op)
	return nil
}

func (s *CRDTState) moves() []moveOp {
	out := make([]moveOp, len(s.MoveLog))
	for i := range s.MoveLog {
		out[i] = s.MoveLog[i].op
	}
	return out
}

func (s *CRDTState) droppedRevs() map[string][]OpID {
	out := make(map[string][]OpID, len(s.DroppedRevs))
	for id, dm := range s.DroppedRevs {
		out[id] = slices.Collect(maps.Keys(dm))
	}
	return out
}

// countedBytes counts what is written to W, or read from R.
type countedBytes struct {
	W io.Writer
	R io.Reader
	n int
}

func (c *countedBytes) Write(p []byte) (int, error) {
	n, err := c.W.Write(p)
	c.n += n
	return n, err
}

func (c *countedBytes) Read(p []byte) (int, error) {
	n, err := c.R.Read(p)
	c.n += n
	return n, err
}

// MarshalSnapshot is WriteSnapshot into memory, compressed. size is how much it is uncompressed, and last
// how long the previous one was.
func (e *Engine) MarshalSnapshot(last int) (comp []byte, size int, err error) {
	var buf bytes.Buffer
	buf.Grow(last + last/16 + 1<<10)
	err = crypto.CompressTo(&buf, func(w io.Writer) error {
		c := countedBytes{W: w}
		defer func() { size = c.n }()
		return e.WriteSnapshot(&c)
	})
	return buf.Bytes(), size, err
}

// WriteSnapshot writes the full state of the engine.
func (e *Engine) WriteSnapshot(w io.Writer) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	snap := engineSnapshot{
		Version:          WireFormatVersion,
		DeviceID:         e.cfg.DeviceID,
		NextOpSeq:        e.nextOpSeq,
		NextBatchSeq:     e.nextBatchSeq,
		NextHBSeq:        e.nextHBSeq,
		VV:               e.State.VV,
		Packs:            slices.Collect(maps.Values(e.packs)),
		MoveOps:          e.State.moves(),
		Revs:             e.State.Revs,
		DroppedRevs:      e.State.droppedRevs(),
		Attrs:            e.State.Attrs,
		PackTombstones:   slices.Collect(maps.Values(e.State.PackTombstones)),
		HardDeletedPacks: slices.Sorted(maps.Keys(e.hardDeletedPacks)),
		PendingPacks:     slices.Collect(maps.Values(e.pendingPacks)),
		PendingOps:       e.pendingOps,
		AppliedObjects:   slices.Collect(maps.Keys(e.appliedObjects)),
		CoveredJournals:  e.coveredJournals,
		Devices:          slices.Collect(maps.Values(e.devices)),
		ChangeToken:      e.changeToken,
		StableHLC:        e.stableHLC,
		OwnHeartbeats:    e.ownHeartbeats,
		Checkpoint:       e.checkpoint,
	}
	e.clock.mu.Lock()
	snap.ClockLast = e.clock.last
	e.clock.mu.Unlock()
	if !e.lastPullAt.IsZero() {
		snap.LastPullAtNS = e.lastPullAt.UnixNano()
	}
	if err := json.MarshalWrite(w, &snap, jsonOptions); err != nil {
		return err
	}
	e.unsaved = unsaved{}
	return nil
}

// UnmarshalSnapshot is ReadSnapshot from memory. It returns how large the state is uncompressed.
func (e *Engine) UnmarshalSnapshot(raw []byte) (size int, err error) {
	c := countedBytes{R: bytes.NewReader(raw)}
	if !bytes.HasPrefix(raw, []byte("{")) { // versions up to v0.5.7 did not always compress it
		z, err := crypto.Decompress(c.R)
		if err != nil {
			return 0, err
		}
		defer z.Close()
		c.R = z
	}
	err = e.ReadSnapshot(&c)
	return c.n, err
}

// snapshotReader is an engineSnapshot that puts the large parts into a new engine while it is read.
type snapshotReader struct {
	engineSnapshot
	Packs   intoPacks `json:"packs"`
	MoveOps intoMoves `json:"move_ops"`
	Revs    intoRevs  `json:"revs"`
}

type (
	intoPacks struct{ *Engine }
	intoMoves struct{ *Engine }
	intoRevs  struct{ *Engine }
)

// eachElement calls read before every element of an array, or before every name of an object.
func eachElement(dec *jsontext.Decoder, read func() error) error {
	if dec.PeekKind() == 'n' {
		return dec.SkipValue()
	}
	if _, err := dec.ReadToken(); err != nil {
		return err
	}
	for {
		switch dec.PeekKind() {
		case ']', '}':
			_, err := dec.ReadToken()
			return err
		case 0:
			_, err := dec.ReadToken()
			if err == nil {
				err = io.ErrUnexpectedEOF
			}
			return err
		}
		if err := read(); err != nil {
			return err
		}
	}
}

func (to *intoPacks) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	var pr PackRecord
	return eachElement(dec, func() error {
		pr = PackRecord{Blobs: pr.Blobs[:0]}
		err := json.UnmarshalDecode(dec, &pr)
		if err == nil {
			to.indexPackLocked(pr)
		}
		return err
	})
}

func (to *intoMoves) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	return eachElement(dec, func() error {
		var op Op
		err := json.UnmarshalDecode(dec, &op)
		if err == nil {
			to.State.Apply(op)
		}
		return err
	})
}

func (to *intoRevs) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	var r FileRevision
	return eachElement(dec, func() error {
		name, err := dec.ReadToken()
		if err != nil {
			return err
		}
		id := name.String()
		return eachElement(dec, func() error {
			r = FileRevision{Extents: r.Extents[:0]}
			err := json.UnmarshalDecode(dec, &r)
			if err == nil {
				to.State.addRev(id, r)
				to.State.SeenOps[r.OpID] = true
				to.State.VV.Record(r.OpID)
			}
			return err
		})
	})
}

// ReadSnapshot restores what WriteSnapshot has written. If that fails, the engine stays as it is.
func (e *Engine) ReadSnapshot(r io.Reader) error {
	n := NewEngine(e.cfg, nil)
	snap := snapshotReader{Packs: intoPacks{n}, MoveOps: intoMoves{n}, Revs: intoRevs{n}}
	if err := json.UnmarshalRead(r, &snap, jsonOptions); err != nil {
		return fmt.Errorf("unmarshal sync engine snapshot: %w", err)
	}
	for _, id := range snap.HardDeletedPacks {
		n.forgetPackLocked(id)
	}
	for _, revs := range n.State.Revs { // versions up to v0.5.7 wrote the packs after them
		for i := range revs {
			for k := range revs[i].Extents {
				revs[i].Extents[k].BlobHash = n.State.sameHash(revs[i].Extents[k].BlobHash)
			}
		}
	}
	for id, list := range snap.DroppedRevs {
		dm := make(map[OpID]bool, len(list))
		for _, oid := range list {
			dm[oid] = true
		}
		n.State.DroppedRevs[id] = dm
	}
	maps.Copy(n.State.Attrs, snap.Attrs)
	for _, pt := range snap.PackTombstones {
		n.State.PackTombstones[pt.PackID] = pt
	}
	n.State.VV.Merge(snap.VV)

	e.mu.Lock()
	defer e.mu.Unlock()
	e.dirty += e.State.version + 1
	e.packEpoch += e.State.version + 1
	e.projCache, e.gcNeeds = nil, gcNeeds{}
	e.packs, e.blobLocs, e.moreLocs, e.hardDeletedPacks = n.packs, n.blobLocs, n.moreLocs, n.hardDeletedPacks
	e.setState(n.State)
	e.nextOpSeq = snap.NextOpSeq
	e.nextBatchSeq = snap.NextBatchSeq
	e.nextHBSeq = snap.NextHBSeq
	e.clock.SetLast(snap.ClockLast)
	e.stableHLC = snap.StableHLC
	e.changeToken = snap.ChangeToken
	if snap.LastPullAtNS > 0 {
		e.lastPullAt = time.Unix(0, snap.LastPullAtNS)
	}
	e.pendingPacks = make(map[string]PackRecord, len(snap.PendingPacks))
	for _, pr := range snap.PendingPacks {
		e.waitLocked(pr)
	}
	e.pendingOps = snap.PendingOps
	e.appliedObjects = make(map[string]bool, len(snap.AppliedObjects))
	for _, p := range snap.AppliedObjects {
		// Versions up to v0.4.2 listed every heartbeat ever seen here.
		if !hasPrefix(p, PrefixDevices) {
			e.appliedObjects[p] = true
		}
	}
	e.coveredJournals = make(map[string]uint64, len(snap.CoveredJournals))
	maps.Copy(e.coveredJournals, snap.CoveredJournals)
	e.devices = make(map[string]DeviceHeartbeat, len(snap.Devices))
	for _, hb := range snap.Devices {
		e.devices[hb.DeviceID] = hb
	}
	e.ownHeartbeats = snap.OwnHeartbeats
	e.checkpoint = snap.Checkpoint
	e.foreign++
	e.unsaved = unsaved{}
	return nil
}
