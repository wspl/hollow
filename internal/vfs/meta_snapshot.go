package vfs

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/durable"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/store"
)

const (
	defaultCompactMaxDeltas = 64
	defaultCompactMaxBytes  = 16 * 1024 * 1024
	defaultKeepBases        = 2
)

// MetaSnapshotResult describes the outcome of a full base or incremental delta metadata upload.
type MetaSnapshotResult struct {
	Kind     string // "base", "delta", or "noop"
	BaseID   string
	Name     string
	RemoteID string
	RawBytes int64
	EncBytes int64
	FromSeq  int64
	ToSeq    int64
	OpCount  int
}

// MetaRecoverReport summarizes a base + contiguous delta metadata recovery operation.
type MetaRecoverReport struct {
	BaseSnapshot  store.SnapshotInfo
	BaseID        string
	BaseSeq       int64
	FinalSeq      int64
	DeltasApplied int
	OpsApplied    int
	CloudFiles    int64
}

type parsedDeltaSnap struct {
	info    store.SnapshotInfo
	baseID  string
	fromSeq int64
	toSeq   int64
}

func isBaseSnapshotName(name string) bool {
	return strings.HasSuffix(name, ".db.enc")
}

func parseBaseID(name string) (string, bool) {
	if !strings.HasPrefix(name, "snap_") || !strings.HasSuffix(name, ".db.enc") {
		return "", false
	}
	id := strings.TrimSuffix(strings.TrimPrefix(name, "snap_"), ".db.enc")
	if id == "" || strings.Contains(id, "_d_") {
		return "", false
	}
	return id, true
}

func formatDeltaName(baseID string, fromSeq, toSeq int64) string {
	return fmt.Sprintf("snap_%s_d_%020d_%020d.delta.enc", baseID, fromSeq, toSeq)
}

func parseDeltaName(name string) (baseID string, fromSeq, toSeq int64, ok bool) {
	if !strings.HasPrefix(name, "snap_") || !strings.HasSuffix(name, ".delta.enc") {
		return "", 0, 0, false
	}
	body := strings.TrimSuffix(strings.TrimPrefix(name, "snap_"), ".delta.enc")
	idx := strings.LastIndex(body, "_d_")
	if idx <= 0 {
		return "", 0, 0, false
	}
	baseID = body[:idx]
	rest := body[idx+3:]
	parts := strings.Split(rest, "_")
	if len(parts) != 2 || len(parts[0]) == 0 || len(parts[1]) == 0 {
		return "", 0, 0, false
	}
	fSeq, err1 := strconv.ParseInt(parts[0], 10, 64)
	tSeq, err2 := strconv.ParseInt(parts[1], 10, 64)
	if err1 != nil || err2 != nil || fSeq <= 0 || tSeq < fSeq {
		return "", 0, 0, false
	}
	return baseID, fSeq, tSeq, true
}

func chooseSnapshotTempDir(stagingDir, dbPath string) string {
	tmpDir := os.TempDir()
	if tmpDir == "" {
		return stagingDir
	}
	var dbSize int64
	if fi, err := os.Stat(dbPath); err == nil {
		dbSize = fi.Size()
	}
	stageAvail := cache.AvailableBytes(stagingDir)
	tmpAvail := cache.AvailableBytes(tmpDir)
	need := dbSize * 2
	// Prefer os.TempDir() (e.g. RAM-backed /tmp tmpfs on servers with tight root `/`)
	// whenever it has strictly more headroom and can comfortably hold both VACUUM INTO + .enc.
	if tmpAvail > stageAvail && (need == 0 || tmpAvail >= need) {
		return tmpDir
	}
	if stageAvail > 0 && (need == 0 || stageAvail >= need) {
		return stagingDir
	}
	if tmpAvail > stageAvail {
		return tmpDir
	}
	return stagingDir
}

func (f *FS) compactThresholds() (interval time.Duration, maxDeltas int, maxBytes int64, keepBases int) {
	interval = f.cfg.AutoSnapshotCompactInterval
	maxDeltas = f.cfg.AutoSnapshotCompactMaxDeltas
	if maxDeltas <= 0 {
		maxDeltas = defaultCompactMaxDeltas
	}
	maxBytes = f.cfg.AutoSnapshotCompactMaxBytes
	if maxBytes <= 0 {
		maxBytes = defaultCompactMaxBytes
	}
	keepBases = f.cfg.AutoSnapshotKeepBases
	if keepBases <= 0 {
		keepBases = defaultKeepBases
	}
	return
}

func (f *FS) shouldCompactBase(st meta.MetaSnapshotState) bool {
	if st.BaseID == "" || st.ForceBase != "" {
		return true
	}
	compactInt, maxDeltas, maxBytes, _ := f.compactThresholds()
	if st.DeltaCount >= maxDeltas || st.DeltaBytes >= maxBytes {
		return true
	}
	if compactInt > 0 && st.BaseAtNS > 0 && (st.DeltaCount > 0 || st.PendingCount > 0) {
		if time.Since(time.Unix(0, st.BaseAtNS)) >= compactInt {
			return true
		}
	}
	return false
}

// NeedsAutoSnapshot reports whether pending metadata mutations or a compaction policy require
// an incremental delta upload or base snapshot compaction.
func (f *FS) NeedsAutoSnapshot() bool {
	st, err := f.meta.SnapshotState()
	if err != nil {
		return false
	}
	if st.BaseID == "" || st.ForceBase != "" || st.PendingCount > 0 {
		return true
	}
	return f.shouldCompactBase(st)
}

func (f *FS) nextBaseIDLocked() string {
	now := time.Now().UTC()
	cand := now.Format("20060102T150405.000Z")
	if cand <= f.lastBaseID {
		// Ensure strictly monotonic base IDs even for back-to-back calls within the same millisecond.
		if prevT, err := time.Parse("20060102T150405.000Z", f.lastBaseID); err == nil {
			cand = prevT.Add(time.Millisecond).UTC().Format("20060102T150405.000Z")
		} else {
			time.Sleep(2 * time.Millisecond)
			cand = time.Now().UTC().Format("20060102T150405.000Z")
		}
	}
	f.lastBaseID = cand
	return cand
}

// SnapshotMeta takes an atomic online SQLite backup (VACUUM INTO), streams Zstd + HLWS2 framed
// AEAD encryption directly to a temp file in O(1) RAM, and uploads a full compacted base snapshot.
func (f *FS) SnapshotMeta(ctx context.Context) (name string, remoteID string, rawBytes int64, encBytes int64, err error) {
	f.snapOpMu.Lock()
	defer f.snapOpMu.Unlock()
	res, err := f.snapshotBaseLocked(ctx)
	if err != nil {
		return "", "", 0, 0, err
	}
	return res.Name, res.RemoteID, res.RawBytes, res.EncBytes, nil
}

// SnapshotMetaIncremental uploads a small encrypted HLWD1 logical delta when a valid base snapshot
// exists, or compacts to a fresh HLWS2 base snapshot when no base exists or compaction thresholds trigger.
func (f *FS) SnapshotMetaIncremental(ctx context.Context) (MetaSnapshotResult, error) {
	f.snapOpMu.Lock()
	defer f.snapOpMu.Unlock()

	f.meta.SetOplogEnabled(true)
	st, err := f.meta.SnapshotState()
	if err != nil {
		return MetaSnapshotResult{}, err
	}
	if f.shouldCompactBase(st) {
		return f.snapshotBaseLocked(ctx)
	}
	return f.uploadDeltaLocked(ctx, st)
}

func (f *FS) snapshotBaseLocked(ctx context.Context) (MetaSnapshotResult, error) {
	f.meta.SetOplogEnabled(true)
	// If this ends between the upload and FinalizeBaseSnapshot, the vault has a base that this drive
	// does not know. Recovery would take that one and miss all later changes, which are for the old
	// base. The mark makes the drive upload another base first.
	if err := f.meta.ForceBase(); err != nil {
		return MetaSnapshotResult{}, err
	}

	tmpDir := chooseSnapshotTempDir(f.cache.StagingDir(), f.meta.Path())
	tmpFile, err := os.CreateTemp(tmpDir, ".tmp_snap_*.db")
	if err != nil {
		return MetaSnapshotResult{}, err
	}
	tmpPath := tmpFile.Name()
	_ = tmpFile.Close()
	defer os.Remove(tmpPath)

	exp, err := f.meta.ExportBaseSnapshot(ctx, tmpPath)
	if err != nil {
		return MetaSnapshotResult{}, fmt.Errorf("sqlite backup: %w", err)
	}
	finalized := false
	defer func() {
		if !finalized {
			f.meta.ClearPendingBaseMaxIno()
		}
	}()

	baseID := f.nextBaseIDLocked()
	nowNS := time.Now().UnixNano()
	if err := meta.StampExportedBaseSnapshot(tmpPath, baseID, exp.ExactSeq, exp.ExactMaxIno, nowNS); err != nil {
		return MetaSnapshotResult{}, fmt.Errorf("stamp exported base snapshot: %w", err)
	}

	rawFile, err := os.Open(tmpPath)
	if err != nil {
		return MetaSnapshotResult{}, err
	}
	var rawBytes int64
	if fi, serr := rawFile.Stat(); serr == nil {
		rawBytes = fi.Size()
	}

	encFile, err := os.CreateTemp(tmpDir, ".tmp_snap_*.enc")
	if err != nil {
		_ = rawFile.Close()
		return MetaSnapshotResult{}, err
	}
	encPath := encFile.Name()
	defer func() {
		_ = encFile.Close()
		_ = os.Remove(encPath)
	}()

	encErr := crypto.EncryptSnapshotStream(f.masterKey, rawFile, encFile)
	_ = rawFile.Close()
	// Free the uncompressed SQLite backup immediately before starting network upload.
	_ = os.Remove(tmpPath)
	if encErr != nil {
		return MetaSnapshotResult{}, encErr
	}
	var encBytes int64
	if fi, serr := encFile.Stat(); serr != nil {
		return MetaSnapshotResult{}, serr
	} else {
		encBytes = fi.Size()
	}
	if _, err := encFile.Seek(0, io.SeekStart); err != nil {
		return MetaSnapshotResult{}, err
	}

	f.listBase(ctx, baseID)
	if err := f.meta.Flush(); err != nil {
		return MetaSnapshotResult{}, fmt.Errorf("flush the metadata: %w", err)
	}
	name := fmt.Sprintf("snap_%s.db.enc", baseID)
	rid, err := f.backend.PutSnapshot(ctx, name, encFile, encBytes)
	if err != nil {
		return MetaSnapshotResult{}, err
	}
	if err := f.meta.FinalizeBaseSnapshot(baseID, exp.ExactSeq, exp.ExactMaxIno, nowNS, exp.ExportedForceBase); err != nil {
		return MetaSnapshotResult{}, fmt.Errorf("finalize base snapshot state: %w", err)
	}
	finalized = true

	f.snapDirtyMu.Lock()
	f.lastAutoSnapAt = time.Now()
	f.snapDirtyMu.Unlock()

	f.cleanupOldSnapshots(ctx, baseID)

	return MetaSnapshotResult{
		Kind:     "base",
		BaseID:   baseID,
		Name:     name,
		RemoteID: rid,
		RawBytes: rawBytes,
		EncBytes: encBytes,
		ToSeq:    exp.ExactSeq,
	}, nil
}

func (f *FS) uploadDeltaLocked(ctx context.Context, st meta.MetaSnapshotState) (MetaSnapshotResult, error) {
	entries, err := f.meta.ReadOplogAfter(st.LastDeltaSeq)
	if err != nil {
		return MetaSnapshotResult{}, err
	}
	if len(entries) == 0 {
		return MetaSnapshotResult{
			Kind:   "noop",
			BaseID: st.BaseID,
			ToSeq:  st.LastDeltaSeq,
		}, nil
	}

	fromSeq := st.LastDeltaSeq + 1
	toSeq := entries[len(entries)-1].Seq
	if toSeq < fromSeq {
		return MetaSnapshotResult{}, fmt.Errorf("non-monotonic oplog seq %d < expected %d", toSeq, fromSeq)
	}
	batch := meta.DeltaBatch{
		Version: 1,
		BaseID:  st.BaseID,
		FromSeq: fromSeq,
		ToSeq:   toSeq,
		Entries: entries,
	}
	raw, err := json.Marshal(batch)
	if err != nil {
		return MetaSnapshotResult{}, fmt.Errorf("marshal delta batch: %w", err)
	}
	enc, err := crypto.EncryptDelta(f.masterKey, st.BaseID, fromSeq, toSeq, raw)
	if err != nil {
		return MetaSnapshotResult{}, err
	}

	// The numbers of these changes are taken once they are in the vault: a power cut must not give them
	// to others.
	if err := f.meta.Flush(); err != nil {
		return MetaSnapshotResult{}, fmt.Errorf("flush the metadata: %w", err)
	}
	name := formatDeltaName(st.BaseID, fromSeq, toSeq)
	rid, err := f.backend.PutSnapshot(ctx, name, bytes.NewReader(enc), int64(len(enc)))
	if err != nil {
		return MetaSnapshotResult{}, err
	}
	if err := f.meta.FinalizeDeltaUpload(st.BaseID, toSeq, int64(len(enc))); err != nil {
		return MetaSnapshotResult{}, fmt.Errorf("finalize delta upload: %w", err)
	}

	f.snapDirtyMu.Lock()
	f.lastAutoSnapAt = time.Now()
	f.snapDirtyMu.Unlock()

	return MetaSnapshotResult{
		Kind:     "delta",
		BaseID:   st.BaseID,
		Name:     name,
		RemoteID: rid,
		RawBytes: int64(len(raw)),
		EncBytes: int64(len(enc)),
		FromSeq:  fromSeq,
		ToSeq:    toSeq,
		OpCount:  len(entries),
	}, nil
}

// cleanupOldSnapshots moves superseded base snapshots (beyond AutoSnapshotKeepBases) and their
// orphaned delta segments to Trash (best-effort; never fails the freshly committed snapshot).
func (f *FS) cleanupOldSnapshots(ctx context.Context, newestBaseID string) {
	_, _, _, keepBases := f.compactThresholds()
	snaps, err := f.backend.ListSnapshots(ctx)
	if err != nil {
		log.Printf("snapshot cleanup list warning: %v", err)
		return
	}
	var bases []store.SnapshotInfo
	var deltas []parsedDeltaSnap
	for _, s := range snaps {
		if bid, from, to, ok := parseDeltaName(s.Name); ok {
			deltas = append(deltas, parsedDeltaSnap{info: s, baseID: bid, fromSeq: from, toSeq: to})
		} else if isBaseSnapshotName(s.Name) {
			bases = append(bases, s)
		}
	}
	sortBaseSnapshotsDesc(bases)

	keepBaseIDs := map[string]bool{newestBaseID: true}
	keptCount := 0
	var toTrash []store.SnapshotInfo
	for _, b := range bases {
		bid, ok := parseBaseID(b.Name)
		if ok && bid == newestBaseID {
			keptCount++
			continue
		}
		if keptCount < keepBases {
			keptCount++
			if ok {
				keepBaseIDs[bid] = true
			}
			continue
		}
		toTrash = append(toTrash, b)
	}
	for _, d := range deltas {
		if !keepBaseIDs[d.baseID] {
			toTrash = append(toTrash, d.info)
		}
	}
	for _, s := range toTrash {
		if err := f.backend.Trash(ctx, s.RemoteID); err != nil {
			log.Printf("snapshot cleanup trash %s warning: %v", s.Name, err)
		}
	}
}

func sortBaseSnapshotsDesc(bases []store.SnapshotInfo) {
	sort.Slice(bases, func(i, j int) bool {
		idI, okI := parseBaseID(bases[i].Name)
		idJ, okJ := parseBaseID(bases[j].Name)
		if okI && okJ && idI != idJ {
			return idI > idJ
		}
		if !bases[i].ModTime.Equal(bases[j].ModTime) {
			return bases[i].ModTime.After(bases[j].ModTime)
		}
		return bases[i].Name > bases[j].Name
	})
}

type rangeChunkReader struct {
	ctx      context.Context
	backend  store.Backend
	remoteID string
	total    int64
	chunkSz  int64
	offset   int64
	buf      []byte
}

func (r *rangeChunkReader) Read(p []byte) (int, error) {
	if len(r.buf) > 0 {
		n := copy(p, r.buf)
		r.buf = r.buf[n:]
		return n, nil
	}
	if r.offset >= r.total {
		return 0, io.EOF
	}
	want := r.chunkSz
	if rem := r.total - r.offset; want > rem {
		want = rem
	}
	chunk, err := r.backend.GetRange(r.ctx, r.remoteID, r.offset, want)
	if err != nil {
		return 0, err
	}
	if len(chunk) == 0 {
		return 0, io.ErrUnexpectedEOF
	}
	r.offset += int64(len(chunk))
	r.buf = chunk
	n := copy(p, r.buf)
	r.buf = r.buf[n:]
	return n, nil
}

// RecoverMetaDB downloads and decrypts the newest (or named) cloud metadata snapshot (plus all
// strictly contiguous HLWD1 delta segments when recovering latest or a specific delta) into
// destDBPath, verifies SQLite + foreign-key integrity, and marks clean cached files as CLOUD_ONLY.
func RecoverMetaDB(ctx context.Context, masterKey [32]byte, backend store.Backend, destDBPath string, snapshotName string) (chosen store.SnapshotInfo, cloudFiles int64, err error) {
	rep, err := RecoverMetaDBWithReport(ctx, masterKey, backend, destDBPath, snapshotName)
	return rep.BaseSnapshot, rep.CloudFiles, err
}

// RecoverMetaDBWithReport performs full Base + Delta metadata recovery and returns detailed
// recovery statistics (base snapshot, applied delta count, replayed ops, final seq, cloud files).
func RecoverMetaDBWithReport(ctx context.Context, masterKey [32]byte, backend store.Backend, destDBPath string, snapshotName string) (MetaRecoverReport, error) {
	var rep MetaRecoverReport
	snaps, err := backend.ListSnapshots(ctx)
	if err != nil {
		return rep, fmt.Errorf("list snapshots: %w", err)
	}
	if len(snaps) == 0 {
		return rep, errors.New("no metadata snapshots found on backend")
	}

	var bases []store.SnapshotInfo
	deltasByBase := make(map[string][]parsedDeltaSnap)
	for _, s := range snaps {
		if bid, from, to, ok := parseDeltaName(s.Name); ok {
			deltasByBase[bid] = append(deltasByBase[bid], parsedDeltaSnap{
				info:    s,
				baseID:  bid,
				fromSeq: from,
				toSeq:   to,
			})
		} else if isBaseSnapshotName(s.Name) {
			bases = append(bases, s)
		}
	}
	sortBaseSnapshotsDesc(bases)

	var chosen store.SnapshotInfo
	replayDeltas := false
	stopAtSeq := int64(0)

	if snapshotName == "" {
		if len(bases) == 0 {
			return rep, errors.New("no base metadata snapshots (.db.enc) found on backend")
		}
		chosen = bases[0]
		replayDeltas = true
	} else if targetBaseID, _, targetToSeq, ok := parseDeltaName(snapshotName); ok {
		// Point-in-time recovery through a specific delta segment.
		foundBase := false
		for _, b := range bases {
			if bid, bok := parseBaseID(b.Name); bok && bid == targetBaseID {
				chosen = b
				foundBase = true
				break
			}
		}
		if !foundBase {
			return rep, fmt.Errorf("base snapshot for delta %q (base=%s) not found on backend", snapshotName, targetBaseID)
		}
		replayDeltas = true
		stopAtSeq = targetToSeq
	} else {
		found := false
		for _, b := range bases {
			if b.Name == snapshotName {
				chosen = b
				found = true
				break
			}
		}
		if !found {
			return rep, fmt.Errorf("snapshot %q not found on backend", snapshotName)
		}
		// Exact base snapshot requested: restore point-in-time base with 0 deltas.
		replayDeltas = false
	}
	rep.BaseSnapshot = chosen

	var src io.Reader
	thresh := recoverStreamThreshold
	if thresh <= 0 {
		thresh = 16 * 1024 * 1024
	}
	if chosen.Size > thresh {
		src = &rangeChunkReader{
			ctx:      ctx,
			backend:  backend,
			remoteID: chosen.RemoteID,
			total:    chosen.Size,
			chunkSz:  thresh,
		}
	} else {
		enc, err := backend.GetRange(ctx, chosen.RemoteID, 0, -1)
		if err != nil {
			return rep, fmt.Errorf("download snapshot %s: %w", chosen.Name, err)
		}
		src = bytes.NewReader(enc)
	}

	if err := os.MkdirAll(filepath.Dir(destDBPath), 0o700); err != nil {
		return rep, err
	}
	tmp := destDBPath + ".recover.tmp"
	cleanupTmp := func() {
		_ = os.Remove(tmp)
		_ = os.Remove(tmp + "-wal")
		_ = os.Remove(tmp + "-shm")
	}
	outFile, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return rep, err
	}
	decErr := crypto.DecryptSnapshotStream(masterKey, src, outFile)
	if cerr := outFile.Close(); decErr == nil {
		decErr = cerr
	}
	if decErr != nil {
		cleanupTmp()
		return rep, decErr
	}
	st, err := meta.Open(tmp)
	if err != nil {
		cleanupTmp()
		return rep, fmt.Errorf("open recovered db: %w", err)
	}
	// Never record replay mutations into meta_oplog while applying deltas.
	st.SetOplogEnabled(false)

	if err := st.IntegrityCheck(); err != nil {
		_ = st.Close()
		cleanupTmp()
		return rep, err
	}

	snapSt, _ := st.SnapshotState()
	rep.BaseID = snapSt.BaseID
	rep.BaseSeq = snapSt.BaseSeq
	rep.FinalSeq = snapSt.BaseSeq

	if replayDeltas && snapSt.BaseID != "" {
		cands := deltasByBase[snapSt.BaseID]
		plan, err := selectContiguousDeltas(snapSt.BaseID, snapSt.BaseSeq, stopAtSeq, cands)
		if err != nil {
			_ = st.Close()
			cleanupTmp()
			return rep, err
		}
		var deltaBytes int64
		for _, d := range plan {
			enc, err := backend.GetRange(ctx, d.info.RemoteID, 0, -1)
			if err != nil {
				_ = st.Close()
				cleanupTmp()
				return rep, fmt.Errorf("download delta %s: %w", d.info.Name, err)
			}
			raw, err := crypto.DecryptDelta(masterKey, snapSt.BaseID, d.fromSeq, d.toSeq, enc)
			if err != nil {
				_ = st.Close()
				cleanupTmp()
				return rep, fmt.Errorf("decrypt delta %s: %w", d.info.Name, err)
			}
			var batch meta.DeltaBatch
			if err := json.Unmarshal(raw, &batch); err != nil {
				_ = st.Close()
				cleanupTmp()
				return rep, fmt.Errorf("decode delta %s: %w", d.info.Name, err)
			}
			if batch.Version != 1 || batch.BaseID != snapSt.BaseID || batch.FromSeq != d.fromSeq || batch.ToSeq != d.toSeq {
				_ = st.Close()
				cleanupTmp()
				return rep, fmt.Errorf("delta header mismatch in %s (got base=%s %d..%d)", d.info.Name, batch.BaseID, batch.FromSeq, batch.ToSeq)
			}
			if err := st.ApplyDeltaBatch(batch); err != nil {
				_ = st.Close()
				cleanupTmp()
				return rep, fmt.Errorf("apply delta %s: %w", d.info.Name, err)
			}
			rep.DeltasApplied++
			rep.OpsApplied += len(batch.Entries)
			rep.FinalSeq = d.toSeq
			deltaBytes += d.info.Size
		}
		if rep.DeltasApplied > 0 {
			if err := st.FinalizeRecoveredState(snapSt.BaseID, snapSt.BaseSeq, rep.FinalSeq, rep.DeltasApplied, deltaBytes); err != nil {
				_ = st.Close()
				cleanupTmp()
				return rep, fmt.Errorf("finalize recovered state: %w", err)
			}
			if err := st.IntegrityCheck(); err != nil {
				_ = st.Close()
				cleanupTmp()
				return rep, err
			}
			if err := st.ForeignKeyCheck(); err != nil {
				_ = st.Close()
				cleanupTmp()
				return rep, err
			}
		}
	} else if stopAtSeq > 0 {
		_ = st.Close()
		cleanupTmp()
		return rep, fmt.Errorf("base snapshot %s is legacy (no snap_base_id) and cannot replay delta %q", chosen.Name, snapshotName)
	}

	_, _ = st.ResetAllCachedToCloud()
	stats, _ := st.Stats()
	if stats != nil {
		rep.CloudFiles = stats.CloudFiles
	}
	_ = st.Close()
	if err := durable.Files(ctx, []string{tmp}); err != nil {
		cleanupTmp()
		return rep, err
	}
	// Remove any WAL/SHM sidecars of tmp and atomically move into destDBPath.
	_ = os.Remove(tmp + "-wal")
	_ = os.Remove(tmp + "-shm")
	_ = os.Remove(destDBPath + "-wal")
	_ = os.Remove(destDBPath + "-shm")
	if err := os.Rename(tmp, destDBPath); err != nil {
		cleanupTmp()
		return rep, err
	}
	return rep, durable.Names(filepath.Dir(destDBPath))
}

// selectContiguousDeltas orders delta segments for baseID starting strictly at baseSeq+1.
// Duplicate retries starting at the exact same fromSeq choose the largest toSeq (superset);
// any missing sequence gap or partial overlap returns a loud error.
func selectContiguousDeltas(baseID string, baseSeq, stopAtSeq int64, cands []parsedDeltaSnap) ([]parsedDeltaSnap, error) {
	if len(cands) == 0 {
		if stopAtSeq > baseSeq {
			return nil, fmt.Errorf("incomplete metadata delta chain for base %s: missing seq range [%d..%d]", baseID, baseSeq+1, stopAtSeq)
		}
		return nil, nil
	}
	// Filter to relevant deltas (> baseSeq, and <= stopAtSeq if point-in-time target was given).
	filtered := make([]parsedDeltaSnap, 0, len(cands))
	for _, d := range cands {
		if d.toSeq <= baseSeq {
			continue
		}
		if stopAtSeq > 0 && d.fromSeq > stopAtSeq {
			continue
		}
		filtered = append(filtered, d)
	}
	sort.Slice(filtered, func(i, j int) bool {
		if filtered[i].fromSeq != filtered[j].fromSeq {
			return filtered[i].fromSeq < filtered[j].fromSeq
		}
		return filtered[i].toSeq > filtered[j].toSeq
	})

	var plan []parsedDeltaSnap
	needFrom := baseSeq + 1
	for i := 0; i < len(filtered); {
		if stopAtSeq > 0 && needFrom > stopAtSeq {
			break
		}
		d := filtered[i]
		// Skip superseded retries already completely covered by an earlier selected superset delta.
		if d.toSeq < needFrom {
			i++
			continue
		}
		if d.fromSeq < needFrom && d.toSeq >= needFrom {
			return nil, fmt.Errorf("overlapping metadata delta %s (got %d..%d, expected fromSeq %d)", d.info.Name, d.fromSeq, d.toSeq, needFrom)
		}
		if d.fromSeq > needFrom {
			return nil, fmt.Errorf("incomplete metadata delta chain for base %s: missing seq range [%d..%d] before %s", baseID, needFrom, d.fromSeq-1, d.info.Name)
		}
		// d.fromSeq == needFrom: choose the best candidate at this fromSeq (largest toSeq <= stopAtSeq).
		bestIdx := -1
		for j := i; j < len(filtered) && filtered[j].fromSeq == needFrom; j++ {
			if stopAtSeq > 0 && filtered[j].toSeq > stopAtSeq {
				continue
			}
			if bestIdx < 0 || filtered[j].toSeq > filtered[bestIdx].toSeq {
				bestIdx = j
			}
		}
		if bestIdx < 0 {
			return nil, fmt.Errorf("no metadata delta for base %s starts at %d within target seq %d", baseID, needFrom, stopAtSeq)
		}
		chosen := filtered[bestIdx]
		plan = append(plan, chosen)
		needFrom = chosen.toSeq + 1
		// Advance past all candidates with the same fromSeq.
		for i < len(filtered) && filtered[i].fromSeq == chosen.fromSeq {
			i++
		}
	}
	if stopAtSeq > 0 && needFrom-1 != stopAtSeq {
		return nil, fmt.Errorf("incomplete metadata delta chain for base %s: reached seq %d, target was %d", baseID, needFrom-1, stopAtSeq)
	}
	return plan, nil
}
