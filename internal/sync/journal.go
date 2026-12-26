package hsync

import (
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"fmt"
	"io"
	"strings"

	"github.com/wspl/hollow/internal/crypto"
)

const (
	WireFormatVersion = 1

	PrefixJournals    = "journals/"
	PrefixCheckpoints = "checkpoints/"
	PrefixDevices     = "devices/"
)

var (
	journalAAD    = []byte("hollow-sync-journal-v1")
	checkpointAAD = []byte("hollow-sync-checkpoint-v1")
	heartbeatAAD  = []byte("hollow-sync-heartbeat-v1")
)

// BlobRecord describes one encrypted blob's location inside an immutable .hpk pack.
type BlobRecord struct {
	Hash       string `json:"h"`
	PackID     string `json:"p"`
	RemoteID   string `json:"r"`
	PackOffset int64  `json:"o"`
	EncLen     int64  `json:"e"`
	RawLen     int64  `json:"raw"`
	Flags      uint8  `json:"f"`
}

// PackRecord describes an immutable cloud .hpk pack and all blobs it contains.
// Carrying PackRecords inside the JournalBatch guarantees the Pack-Before-Journal invariant:
// every remote device receives blob/pack locations atomically with the ops referencing them.
type PackRecord struct {
	PackID       string       `json:"id"`
	RemoteID     string       `json:"rid"`
	Size         int64        `json:"sz"`
	BlobCount    int          `json:"bc"`
	CreatedNS    int64        `json:"ts"`
	OriginDevice string       `json:"dev"`
	Blobs        []BlobRecord `json:"blobs"`
}

// JournalBatch is an immutable, append-only batch of CRDT operations authored by one device.
// Stored encrypted at journals/<DeviceID>/seq_<BatchSeq>.jnl.enc.
type JournalBatch struct {
	Version  uint32        `json:"v"`
	DeviceID string        `json:"dev"`
	BatchSeq uint64        `json:"bseq"`
	HLC      HLC           `json:"hlc"`
	VV       VersionVector `json:"vv"`
	Packs    []PackRecord  `json:"packs,omitempty"`
	Ops      []Op          `json:"ops"`
}

func JournalObjectPath(deviceID string, batchSeq uint64) string {
	return fmt.Sprintf("%s%s/seq_%012d.jnl.enc", PrefixJournals, deviceID, batchSeq)
}

// ParseJournalObjectPath extracts (deviceID, batchSeq) from "journals/<dev>/seq_<seq>.jnl.enc".
func ParseJournalObjectPath(objPath string) (deviceID string, batchSeq uint64, ok bool) {
	return parseSeqObjectPath(objPath, PrefixJournals, "seq_", ".jnl.enc")
}

// ParseHeartbeatObjectPath extracts (deviceID, seq) from "devices/<dev>/hb_<seq>.hb.enc".
func ParseHeartbeatObjectPath(objPath string) (deviceID string, seq uint64, ok bool) {
	return parseSeqObjectPath(objPath, PrefixDevices, "hb_", ".hb.enc")
}

func parseSeqObjectPath(objPath, dirPrefix, namePrefix, suffix string) (deviceID string, seq uint64, ok bool) {
	if !strings.HasPrefix(objPath, dirPrefix) || !strings.HasSuffix(objPath, suffix) {
		return "", 0, false
	}
	rest := strings.TrimPrefix(objPath, dirPrefix)
	slash := strings.LastIndexByte(rest, '/')
	if slash <= 0 {
		return "", 0, false
	}
	deviceID = rest[:slash]
	base := strings.TrimSuffix(rest[slash+1:], suffix)
	if !strings.HasPrefix(base, namePrefix) {
		return "", 0, false
	}
	numStr := strings.TrimPrefix(base, namePrefix)
	if numStr == "" {
		return "", 0, false
	}
	for i := 0; i < len(numStr); i++ {
		c := numStr[i]
		if c < '0' || c > '9' {
			return "", 0, false
		}
		seq = seq*10 + uint64(c-'0')
	}
	return deviceID, seq, true
}

func EncodeJournalBatch(masterKey [32]byte, b *JournalBatch) ([]byte, error) {
	if b.Version == 0 {
		b.Version = WireFormatVersion
	}
	raw, err := json.Marshal(b)
	if err != nil {
		return nil, err
	}
	return crypto.EncryptEnvelope(masterKey, journalAAD, raw)
}

func DecodeJournalBatch(masterKey [32]byte, enc []byte) (*JournalBatch, error) {
	raw, err := crypto.DecryptEnvelope(masterKey, journalAAD, enc)
	if err != nil {
		return nil, err
	}
	var b JournalBatch
	if err := json.Unmarshal(raw, &b); err != nil {
		return nil, fmt.Errorf("decode journal batch: %w", err)
	}
	if b.Version != WireFormatVersion {
		return nil, fmt.Errorf("unsupported journal version %d", b.Version)
	}
	return &b, nil
}

// DeviceHeartbeat advertises a device's liveness and causal observation watermark (for multi-device GC).
// Stored encrypted at devices/<DeviceID>/hb_<Seq>.hb.enc (append-only, lock-free).
type DeviceHeartbeat struct {
	Version    uint32        `json:"v"`
	DeviceID   string        `json:"dev"`
	Hostname   string        `json:"host,omitempty"`
	OS         string        `json:"os,omitempty"`
	Seq        uint64        `json:"seq"`
	HLC        HLC           `json:"hlc"`
	SeenAtNS   int64         `json:"ts"`
	ObservedVV VersionVector `json:"vv"`

	Checkpoint *checkpointInfo `json:"cp,omitempty"` // the last one that this device has written
}

func HeartbeatObjectPath(deviceID string, seq uint64) string {
	return fmt.Sprintf("%s%s/hb_%012d.hb.enc", PrefixDevices, deviceID, seq)
}

func EncodeHeartbeat(masterKey [32]byte, hb *DeviceHeartbeat) ([]byte, error) {
	if hb.Version == 0 {
		hb.Version = WireFormatVersion
	}
	raw, err := json.Marshal(hb)
	if err != nil {
		return nil, err
	}
	return crypto.EncryptEnvelope(masterKey, heartbeatAAD, raw)
}

func DecodeHeartbeat(masterKey [32]byte, enc []byte) (*DeviceHeartbeat, error) {
	raw, err := crypto.DecryptEnvelope(masterKey, heartbeatAAD, enc)
	if err != nil {
		return nil, err
	}
	var hb DeviceHeartbeat
	if err := json.Unmarshal(raw, &hb); err != nil {
		return nil, fmt.Errorf("decode heartbeat: %w", err)
	}
	return &hb, nil
}

// Checkpoint captures a compacted, self-contained CRDT state so newly joining devices
// do not need to replay the entire history of journals from day zero.
type Checkpoint struct {
	Version        uint32                    `json:"v"`
	DeviceID       string                    `json:"dev"`
	HLC            HLC                       `json:"hlc"`
	StableHLC      HLC                       `json:"stable_hlc"`
	VV             VersionVector             `json:"vv"`
	Packs           []PackRecord         `json:"packs,omitempty"`
	MoveOps         []moveOp             `json:"move_ops"`
	Revs            map[string]revisions `json:"revs"`
	DroppedRevs     map[string][]OpID    `json:"dropped_revs,omitempty"`
	Attrs           map[string]attrLWW   `json:"attrs,omitempty"`
	PackTombstones  []packTombstone      `json:"pack_tombstones,omitempty"`
	CoveredJournals map[string]uint64    `json:"covered_journals,omitempty"`
}

func CheckpointObjectPath(hlc HLC, deviceID string) string {
	return fmt.Sprintf("%scp_%016d_%06d_%s.snap.enc", PrefixCheckpoints, hlc.PhysMS, hlc.Logical, deviceID)
}

// EncodeCheckpoint needs less memory if it knows how large the result will be.
func EncodeCheckpoint(masterKey [32]byte, cp *Checkpoint, size int) ([]byte, error) {
	if cp.Version == 0 {
		cp.Version = WireFormatVersion
	}
	return crypto.EncryptEnvelopeFrom(masterKey, checkpointAAD, size, func(w io.Writer) error { return jsonv2.MarshalWrite(w, cp, jsonOptions) })
}

func DecodeCheckpoint(masterKey [32]byte, enc []byte) (*Checkpoint, error) {
	var cp Checkpoint
	if err := decodeCheckpoint(masterKey, enc, &cp); err != nil {
		return nil, err
	}
	return &cp, nil
}

func decodeCheckpoint(masterKey [32]byte, enc []byte, into any) error {
	r, err := crypto.OpenEnvelope(masterKey, checkpointAAD, enc)
	if err != nil {
		return err
	}
	defer r.Close()
	if err := jsonv2.UnmarshalRead(r, into, jsonOptions); err != nil {
		return fmt.Errorf("decode checkpoint: %w", err)
	}
	return nil
}

// decodeCovered reads a whole checkpoint, but keeps only which journals are in it.
func decodeCovered(masterKey [32]byte, enc []byte) (map[string]uint64, error) {
	var cp struct {
		CoveredJournals map[string]uint64 `json:"covered_journals"`
	}
	err := decodeCheckpoint(masterKey, enc, &cp)
	return cp.CoveredJournals, err
}
