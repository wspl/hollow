package meta

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

const (
	KVSnapBaseID       = "snap_base_id"
	KVSnapBaseSeq      = "snap_base_seq"
	KVSnapBaseAtNS     = "snap_base_at_ns"
	KVSnapBaseMaxIno   = "snap_base_max_ino"
	KVSnapLastDeltaSeq = "snap_last_delta_seq"
	KVSnapDeltaCount   = "snap_delta_count"
	KVSnapDeltaBytes   = "snap_delta_bytes"
	KVSnapForceBase    = "snap_force_base"
)

const (
	opCreateNode       = "create_node"
	opBatchCreateNodes = "batch_create_nodes"
	opCommitPack       = "commit_pack"
	opSetAttr          = "set_attr"
	opSetPinned        = "set_pinned"
	opLink             = "link"
	opUnlink           = "unlink"
	opRmdir            = "rmdir"
	opRename           = "rename"
	opDeleteSubtree    = "delete_subtree"
	opCreateSnapshot   = "create_snapshot"
	opDeleteSnapshot   = "delete_snapshot"
	opCommitGC         = "commit_gc"
	opAddOffload       = "add_offload"
	opRemoveOffload    = "remove_offload"
	opSaveSyncKV       = "save_sync_kv"
	opSetHeadRev       = "set_head_rev"
	opSetKV            = "set_kv"
)

var forceBaseCounter atomic.Int64

// OplogEntry is one logical metadata mutation captured inside meta_oplog.
type OplogEntry struct {
	Seq     int64           `json:"seq"`
	Op      string          `json:"op"`
	Payload json.RawMessage `json:"payload"`
}

// DeltaBatch is the plaintext JSON envelope encrypted into an HLWD1 .delta.enc object.
type DeltaBatch struct {
	Version int          `json:"version"`
	BaseID  string       `json:"base_id"`
	FromSeq int64        `json:"from_seq"`
	ToSeq   int64        `json:"to_seq"`
	Entries []OplogEntry `json:"entries"`
}

// MetaSnapshotState summarizes the current base + incremental delta checkpoint state stored in kv.
type MetaSnapshotState struct {
	BaseID        string
	BaseSeq       int64
	BaseAtNS      int64
	BaseMaxIno    int64
	LastDeltaSeq  int64
	DeltaCount    int
	DeltaBytes    int64
	ForceBase     string
	PendingCount  int64
	PendingMaxSeq int64
}

// BaseExportResult carries the exact MVCC boundary captured atomically alongside VACUUM INTO.
type BaseExportResult struct {
	ExactSeq          int64
	ExactMaxIno       int64
	ExportedForceBase string
}

type oplogInode struct {
	Ino          int64      `json:"ino"`
	Kind         InodeKind  `json:"kind"`
	Mode         uint32     `json:"mode"`
	Size         int64      `json:"size"`
	MtimeNS      int64      `json:"mtime_ns"`
	CtimeNS      int64      `json:"ctime_ns"`
	State        InodeState `json:"state"`
	Pinned       bool       `json:"pinned,omitempty"`
	EvictOnSync  bool       `json:"evict_on_sync,omitempty"`
	Target       string     `json:"target,omitempty"`
	LocalPath    string     `json:"local_path,omitempty"`
	DirtyGen     int64      `json:"dirty_gen,omitempty"`
	ClosedAtNS   int64      `json:"closed_at_ns,omitempty"`
	ObjID        string     `json:"obj_id,omitempty"`
	MergedObjs   string     `json:"merged_objs,omitempty"`
	HeadRev      string     `json:"head_rev,omitempty"`
	BaseRev      string     `json:"base_rev,omitempty"`
	ConflictRev  string     `json:"conflict_rev,omitempty"`
	ConflictKind string     `json:"conflict_kind,omitempty"`
}

func toOplogInode(n Inode) oplogInode {
	return oplogInode{
		Ino:          n.Ino,
		Kind:         n.Kind,
		Mode:         n.Mode,
		Size:         n.Size,
		MtimeNS:      n.MtimeNS,
		CtimeNS:      n.CtimeNS,
		State:        n.State,
		Pinned:       n.Pinned,
		EvictOnSync:  n.EvictOnSync,
		Target:       n.Target,
		LocalPath:    n.LocalPath,
		DirtyGen:     n.DirtyGen,
		ClosedAtNS:   n.ClosedAtNS,
		ObjID:        n.ObjID,
		MergedObjs:   n.MergedObjs,
		HeadRev:      n.HeadRev,
		BaseRev:      n.BaseRev,
		ConflictRev:  n.ConflictRev,
		ConflictKind: n.ConflictKind,
	}
}

type opDentRef struct {
	ParentIno int64  `json:"parent_ino"`
	Name      string `json:"name"`
}

type opInodeTime struct {
	Ino     int64 `json:"ino"`
	MtimeNS int64 `json:"mtime_ns"`
	CtimeNS int64 `json:"ctime_ns"`
}

type opCreateNodePayload struct {
	Inode         oplogInode `json:"inode"`
	ParentIno     int64      `json:"parent_ino"`
	Name          string     `json:"name"`
	ParentMtimeNS int64      `json:"parent_mtime_ns"`
	ParentCtimeNS int64      `json:"parent_ctime_ns"`
}

type opBatchNodeItem struct {
	Inode     oplogInode `json:"inode"`
	ParentIno int64      `json:"parent_ino"`
	Name      string     `json:"name"`
}

type opBatchCreateNodesPayload struct {
	Nodes       []opBatchNodeItem `json:"nodes"`
	ParentTimes []opInodeTime     `json:"parent_times,omitempty"`
}

type opCommittedFile struct {
	Inode   oplogInode  `json:"inode"`
	Dents   []opDentRef `json:"dents,omitempty"`
	Extents []Extent    `json:"extents,omitempty"`
}

type opCommitPackPayload struct {
	Pack        *Pack             `json:"pack,omitempty"`
	Blobs       []Blob            `json:"blobs,omitempty"`
	Files       []opCommittedFile `json:"files,omitempty"`
	ParentTimes []opInodeTime     `json:"parent_times,omitempty"`
}

type opSetAttrPayload struct {
	Ino     int64   `json:"ino"`
	Mode    *uint32 `json:"mode,omitempty"`
	MtimeNS *int64  `json:"mtime_ns,omitempty"`
	CtimeNS int64   `json:"ctime_ns"`
}

type opSetPinnedPayload struct {
	Ino    int64 `json:"ino"`
	Pinned bool  `json:"pinned"`
}

type opLinkPayload struct {
	ParentIno     int64  `json:"parent_ino"`
	Name          string `json:"name"`
	ChildIno      int64  `json:"child_ino"`
	ChildCtimeNS  int64  `json:"child_ctime_ns"`
	ParentMtimeNS int64  `json:"parent_mtime_ns"`
	ParentCtimeNS int64  `json:"parent_ctime_ns"`
}

type opUnlinkPayload struct {
	ParentIno     int64  `json:"parent_ino"`
	Name          string `json:"name"`
	ChildIno      int64  `json:"child_ino"`
	DeleteInode   bool   `json:"delete_inode"`
	ChildCtimeNS  int64  `json:"child_ctime_ns,omitempty"`
	ParentMtimeNS int64  `json:"parent_mtime_ns"`
	ParentCtimeNS int64  `json:"parent_ctime_ns"`
}

type opRmdirPayload struct {
	ParentIno     int64  `json:"parent_ino"`
	Name          string `json:"name"`
	ChildIno      int64  `json:"child_ino"`
	ParentMtimeNS int64  `json:"parent_mtime_ns"`
	ParentCtimeNS int64  `json:"parent_ctime_ns"`
}

type opRenamePayload struct {
	OldParent      int64  `json:"old_parent"`
	OldName        string `json:"old_name"`
	NewParent      int64  `json:"new_parent"`
	NewName        string `json:"new_name"`
	ChildIno       int64  `json:"child_ino"`
	ReplacedIno    int64  `json:"replaced_ino,omitempty"`
	DeleteReplaced bool   `json:"delete_replaced,omitempty"`
	NowNS          int64  `json:"now_ns"`
}

type opDeleteSubtreePayload struct {
	RootIno   int64 `json:"root_ino"`
	ParentIno int64 `json:"parent_ino,omitempty"`
	NowNS     int64 `json:"now_ns"`
}

type opCreateSnapshotPayload struct {
	SnapID      int64   `json:"snap_id"`
	Name        string  `json:"name"`
	CreatedNS   int64   `json:"created_ns"`
	Note        string  `json:"note,omitempty"`
	ExcludeInos []int64 `json:"exclude_inos,omitempty"`
}

type opDeleteSnapshotPayload struct {
	Name string `json:"name"`
}

type opCommitGCPayload struct {
	NewPacks     []Pack     `json:"new_packs,omitempty"`
	Moves        []BlobMove `json:"moves,omitempty"`
	DeletedBlobs []string   `json:"deleted_blobs,omitempty"`
	RemovedPacks []string   `json:"removed_packs,omitempty"`
}

type opAddOffloadPayload struct {
	ID          int64  `json:"id"`
	OrigPath    string `json:"orig_path"`
	VaultPath   string `json:"vault_path,omitempty"`
	RootIno     int64  `json:"root_ino"`
	Policy      string `json:"policy"`
	EvictOnSync bool   `json:"evict_on_sync,omitempty"`
	CreatedNS   int64  `json:"created_ns"`
}

type opRemoveOffloadPayload struct {
	OrigPath string `json:"orig_path"`
}

type opSaveSyncKVPayload struct {
	Key   string `json:"key"`
	Value []byte `json:"value"`
	Drop  string `json:"drop,omitempty"` // all keys that begin with this go
}

func (p opSaveSyncKVPayload) apply(tx *sql.Tx) error {
	if p.Drop != "" {
		if _, err := tx.Exec(`DELETE FROM sync_kv WHERE substr(key, 1, ?) = ?`, len(p.Drop), p.Drop); err != nil {
			return err
		}
	}
	_, err := tx.Exec(`INSERT INTO sync_kv (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value`, p.Key, p.Value)
	return err
}

type opSetHeadRevPayload struct {
	Ino     int64  `json:"ino"`
	HeadRev string `json:"head_rev"`
	ObjID   string `json:"obj_id,omitempty"` // only for what is no conflict copy anymore
}

func (p opSetHeadRevPayload) apply(tx *sql.Tx) error {
	if p.ObjID == "" {
		_, err := tx.Exec(`UPDATE inodes SET head_rev = ?, base_rev = '' WHERE ino = ?`, p.HeadRev, p.Ino)
		return err
	}
	_, err := tx.Exec(`UPDATE inodes SET obj_id = ?, head_rev = ?, base_rev = '', conflict_rev = '', conflict_kind = '',
		merged_objs = CASE WHEN kind = ? THEN merged_objs ELSE '' END WHERE ino = ?`, p.ObjID, p.HeadRev, KindDir, p.Ino)
	return err
}

type opSetKVPayload struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// Path returns the filesystem path of the backing meta.db file.
func (s *Store) Path() string {
	return s.path
}

// SetOplogEnabled enables or disables ACID capture of logical mutations into meta_oplog.
func (s *Store) SetOplogEnabled(enabled bool) {
	s.oplogEnabled.Store(enabled)
}

// OplogEnabled reports whether ACID meta_oplog recording is currently active.
func (s *Store) OplogEnabled() bool {
	return s.oplogEnabled.Load()
}

func (s *Store) initOplogState() {
	if baseID, err := s.GetKV(KVSnapBaseID); err == nil && baseID != "" {
		s.oplogEnabled.Store(true)
	}
	if maxStr, err := s.GetKV(KVSnapBaseMaxIno); err == nil && maxStr != "" {
		if v, perr := strconv.ParseInt(maxStr, 10, 64); perr == nil && v > 0 {
			s.baseMaxIno.Store(v)
		}
	}
}

func (s *Store) effectiveBaseMaxIno() int64 {
	b := s.baseMaxIno.Load()
	p := s.pendingBaseMaxIno.Load()
	if p > b {
		return p
	}
	return b
}

// ClearPendingBaseMaxIno clears any in-flight base snapshot watermark after an aborted/failed upload.
func (s *Store) ClearPendingBaseMaxIno() {
	s.pendingBaseMaxIno.Store(0)
}

func (s *Store) isDurableNodeTx(tx *sql.Tx, ino int64, kind InodeKind, state InodeState) bool {
	if kind != KindFile {
		return true
	}
	if state != StateLocalDirty && state != StateLocalOnly {
		return true
	}
	if ino <= s.effectiveBaseMaxIno() {
		return true
	}
	if state == StateLocalOnly {
		return false
	}
	var one int
	if err := tx.QueryRow(`SELECT 1 FROM extents WHERE ino = ? LIMIT 1`, ino).Scan(&one); err == nil {
		return true
	}
	if err := tx.QueryRow(`SELECT 1 FROM meta_oplog_cloud_inos WHERE ino = ? LIMIT 1`, ino).Scan(&one); err == nil {
		return true
	}
	return false
}

func (s *Store) isDurableInoTx(tx *sql.Tx, ino int64) (bool, error) {
	var kind InodeKind
	var state InodeState
	err := tx.QueryRow(`SELECT kind, state FROM inodes WHERE ino = ?`, ino).Scan(&kind, &state)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return s.isDurableNodeTx(tx, ino, kind, state), nil
}

func (s *Store) appendOplogTx(tx *sql.Tx, op string, payload any) error {
	if !s.oplogEnabled.Load() {
		return nil
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal oplog %s: %w", op, err)
	}
	_, err = tx.Exec(`INSERT INTO meta_oplog (op, payload) VALUES (?, ?)`, op, string(raw))
	return err
}

func (s *Store) markForceBaseTx(tx *sql.Tx) error {
	if !s.oplogEnabled.Load() {
		return nil
	}
	val := fmt.Sprintf("%d-%d", time.Now().UnixNano(), forceBaseCounter.Add(1))
	_, err := tx.Exec(`INSERT INTO kv(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value`,
		KVSnapForceBase, val)
	return err
}

// ForceBase makes the next metadata snapshot a base. FinalizeBaseSnapshot takes that back.
func (s *Store) ForceBase() error {
	tx, err := s.wdb.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := s.markForceBaseTx(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func setKVTx(tx *sql.Tx, key, value string) error {
	_, err := tx.Exec(`INSERT INTO kv(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value`, key, value)
	return err
}

func getKVInt64(tx *sql.Tx, key string) int64 {
	var v string
	if err := tx.QueryRow(`SELECT value FROM kv WHERE key = ?`, key).Scan(&v); err != nil {
		return 0
	}
	n, _ := strconv.ParseInt(v, 10, 64)
	return n
}

// ExportBaseSnapshot runs VACUUM INTO destPath on the serialized write connection and atomically
// captures the exact MVCC boundary (exactSeq, exactMaxIno, exportedForceBase) while raising
// pendingBaseMaxIno before any subsequent write transaction can proceed.
func (s *Store) ExportBaseSnapshot(ctx context.Context, destPath string) (BaseExportResult, error) {
	var res BaseExportResult
	_ = os.Remove(destPath)

	conn, err := s.wdb.Conn(ctx)
	if err != nil {
		return res, err
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, `VACUUM INTO ?`, destPath); err != nil {
		return res, fmt.Errorf("vacuum into: %w", err)
	}

	var maxRowSeq int64
	if err := conn.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq), 0) FROM meta_oplog`).Scan(&maxRowSeq); err != nil {
		return res, err
	}
	var sqliteSeq int64
	_ = conn.QueryRowContext(ctx, `SELECT seq FROM sqlite_sequence WHERE name = 'meta_oplog'`).Scan(&sqliteSeq)

	var prevBaseSeq, prevLastDeltaSeq int64
	var v string
	if err := conn.QueryRowContext(ctx, `SELECT value FROM kv WHERE key = ?`, KVSnapBaseSeq).Scan(&v); err == nil {
		prevBaseSeq, _ = strconv.ParseInt(v, 10, 64)
	}
	v = ""
	if err := conn.QueryRowContext(ctx, `SELECT value FROM kv WHERE key = ?`, KVSnapLastDeltaSeq).Scan(&v); err == nil {
		prevLastDeltaSeq, _ = strconv.ParseInt(v, 10, 64)
	}
	exactSeq := maxRowSeq
	if sqliteSeq > exactSeq {
		exactSeq = sqliteSeq
	}
	if prevBaseSeq > exactSeq {
		exactSeq = prevBaseSeq
	}
	if prevLastDeltaSeq > exactSeq {
		exactSeq = prevLastDeltaSeq
	}

	var exactMaxIno int64
	if err := conn.QueryRowContext(ctx, `SELECT COALESCE(MAX(ino), 0) FROM inodes`).Scan(&exactMaxIno); err != nil {
		return res, err
	}

	var forceVal string
	_ = conn.QueryRowContext(ctx, `SELECT value FROM kv WHERE key = ?`, KVSnapForceBase).Scan(&forceVal)

	s.pendingBaseMaxIno.Store(exactMaxIno)
	res = BaseExportResult{
		ExactSeq:          exactSeq,
		ExactMaxIno:       exactMaxIno,
		ExportedForceBase: forceVal,
	}
	return res, nil
}

// StampExportedBaseSnapshot records the exact base checkpoint markers into an offline VACUUM INTO
// file (in DELETE journal mode so all data is flushed into the single standalone DB file) and
// clears its transient meta_oplog rows before encryption and upload.
func StampExportedBaseSnapshot(exportedDBPath, baseID string, exactSeq, exactMaxIno, nowNS int64) error {
	dsn := fmt.Sprintf("file:%s?_pragma=journal_mode(DELETE)&_pragma=synchronous(OFF)&_pragma=busy_timeout(10000)", exportedDBPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return err
	}
	defer db.Close()

	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	kvs := map[string]string{
		KVSnapBaseID:       baseID,
		KVSnapBaseSeq:      strconv.FormatInt(exactSeq, 10),
		KVSnapBaseAtNS:     strconv.FormatInt(nowNS, 10),
		KVSnapBaseMaxIno:   strconv.FormatInt(exactMaxIno, 10),
		KVSnapLastDeltaSeq: strconv.FormatInt(exactSeq, 10),
		KVSnapDeltaCount:   "0",
		KVSnapDeltaBytes:   "0",
		KVSnapForceBase:    "",
	}
	for k, v := range kvs {
		if err := setKVTx(tx, k, v); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(`DELETE FROM meta_oplog`); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM meta_oplog_cloud_inos`); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	return db.Close()
}

// FinalizeBaseSnapshot commits the uploaded base snapshot metadata into the live meta.db and
// prunes all meta_oplog entries through exactSeq while preserving any newer entries committed
// concurrently during the upload.
func (s *Store) FinalizeBaseSnapshot(baseID string, exactSeq, exactMaxIno, nowNS int64, exportedForceBase string) error {
	tx, err := s.wdb.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	kvs := map[string]string{
		KVSnapBaseID:       baseID,
		KVSnapBaseSeq:      strconv.FormatInt(exactSeq, 10),
		KVSnapBaseAtNS:     strconv.FormatInt(nowNS, 10),
		KVSnapBaseMaxIno:   strconv.FormatInt(exactMaxIno, 10),
		KVSnapLastDeltaSeq: strconv.FormatInt(exactSeq, 10),
		KVSnapDeltaCount:   "0",
		KVSnapDeltaBytes:   "0",
	}
	for k, v := range kvs {
		if err := setKVTx(tx, k, v); err != nil {
			return err
		}
	}
	if exportedForceBase != "" {
		if _, err := tx.Exec(`UPDATE kv SET value = '' WHERE key = ? AND value = ?`, KVSnapForceBase, exportedForceBase); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(`DELETE FROM meta_oplog WHERE seq <= ?`, exactSeq); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM meta_oplog_cloud_inos WHERE ino <= ?`, exactMaxIno); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.baseMaxIno.Store(exactMaxIno)
	s.pendingBaseMaxIno.Store(0)
	return nil
}

// SnapshotState reads the current incremental snapshot checkpoint metadata and pending oplog stats.
func (s *Store) SnapshotState() (MetaSnapshotState, error) {
	var st MetaSnapshotState
	rows, err := s.rdb.Query(`SELECT key, value FROM kv WHERE key LIKE 'snap_%'`)
	if err != nil {
		return st, err
	}
	for rows.Next() {
		var k, v string
		if err := rows.Scan(&k, &v); err != nil {
			rows.Close()
			return st, err
		}
		switch k {
		case KVSnapBaseID:
			st.BaseID = v
		case KVSnapBaseSeq:
			st.BaseSeq, _ = strconv.ParseInt(v, 10, 64)
		case KVSnapBaseAtNS:
			st.BaseAtNS, _ = strconv.ParseInt(v, 10, 64)
		case KVSnapBaseMaxIno:
			st.BaseMaxIno, _ = strconv.ParseInt(v, 10, 64)
		case KVSnapLastDeltaSeq:
			st.LastDeltaSeq, _ = strconv.ParseInt(v, 10, 64)
		case KVSnapDeltaCount:
			n, _ := strconv.Atoi(v)
			st.DeltaCount = n
		case KVSnapDeltaBytes:
			st.DeltaBytes, _ = strconv.ParseInt(v, 10, 64)
		case KVSnapForceBase:
			st.ForceBase = v
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return st, err
	}
	rows.Close()

	if err := s.rdb.QueryRow(`SELECT COUNT(*), COALESCE(MAX(seq), 0) FROM meta_oplog WHERE seq > ?`, st.LastDeltaSeq).Scan(&st.PendingCount, &st.PendingMaxSeq); err != nil {
		return st, err
	}
	return st, nil
}

// HasPendingOplog reports whether any un-uploaded logical metadata mutations exist in meta_oplog.
func (s *Store) HasPendingOplog() bool {
	st, err := s.SnapshotState()
	if err != nil {
		return false
	}
	return st.PendingCount > 0 || st.ForceBase != ""
}

// ReadOplogAfter returns all pending meta_oplog entries with seq > afterSeq in ascending seq order.
func (s *Store) ReadOplogAfter(afterSeq int64) ([]OplogEntry, error) {
	rows, err := s.rdb.Query(`SELECT seq, op, payload FROM meta_oplog WHERE seq > ? ORDER BY seq ASC`, afterSeq)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []OplogEntry
	for rows.Next() {
		var e OplogEntry
		var payloadStr string
		if err := rows.Scan(&e.Seq, &e.Op, &payloadStr); err != nil {
			return nil, err
		}
		e.Payload = json.RawMessage(payloadStr)
		out = append(out, e)
	}
	return out, rows.Err()
}

// FinalizeDeltaUpload advances snap_last_delta_seq, updates cumulative delta counters, and prunes
// uploaded oplog rows through toSeq inside one atomic SQLite transaction.
func (s *Store) FinalizeDeltaUpload(baseID string, toSeq int64, encBytes int64) error {
	tx, err := s.wdb.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var curBase string
	if err := tx.QueryRow(`SELECT value FROM kv WHERE key = ?`, KVSnapBaseID).Scan(&curBase); err != nil {
		return err
	}
	if curBase != baseID {
		return fmt.Errorf("base snapshot changed concurrently (%s != %s)", curBase, baseID)
	}
	curCount := getKVInt64(tx, KVSnapDeltaCount)
	curBytes := getKVInt64(tx, KVSnapDeltaBytes)

	if err := setKVTx(tx, KVSnapLastDeltaSeq, strconv.FormatInt(toSeq, 10)); err != nil {
		return err
	}
	if err := setKVTx(tx, KVSnapDeltaCount, strconv.FormatInt(curCount+1, 10)); err != nil {
		return err
	}
	if err := setKVTx(tx, KVSnapDeltaBytes, strconv.FormatInt(curBytes+encBytes, 10)); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM meta_oplog WHERE seq <= ?`, toSeq); err != nil {
		return err
	}
	return tx.Commit()
}

// FinalizeRecoveredState updates kv checkpoint markers and advances SQLite's meta_oplog
// AUTOINCREMENT sequence to finalSeq so a recovered vault can seamlessly continue appending
// contiguous deltas on top of the recovered base without requiring a full re-upload.
func (s *Store) FinalizeRecoveredState(baseID string, baseSeq, finalSeq int64, deltaCount int, deltaBytes int64) error {
	tx, err := s.wdb.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var maxIno int64
	if err := tx.QueryRow(`SELECT COALESCE(MAX(ino), 0) FROM inodes`).Scan(&maxIno); err != nil {
		return err
	}
	kvs := map[string]string{
		KVSnapBaseID:       baseID,
		KVSnapBaseSeq:      strconv.FormatInt(baseSeq, 10),
		KVSnapBaseMaxIno:   strconv.FormatInt(maxIno, 10),
		KVSnapLastDeltaSeq: strconv.FormatInt(finalSeq, 10),
		KVSnapDeltaCount:   strconv.Itoa(deltaCount),
		KVSnapDeltaBytes:   strconv.FormatInt(deltaBytes, 10),
		KVSnapForceBase:    "",
	}
	for k, v := range kvs {
		if err := setKVTx(tx, k, v); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(`DELETE FROM meta_oplog`); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM meta_oplog_cloud_inos`); err != nil {
		return err
	}
	if finalSeq > 0 {
		if _, err := tx.Exec(`INSERT INTO meta_oplog (seq, op, payload) VALUES (?, '_barrier', '{}')`, finalSeq); err != nil {
			return err
		}
		if _, err := tx.Exec(`DELETE FROM meta_oplog WHERE seq = ?`, finalSeq); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.baseMaxIno.Store(maxIno)
	s.oplogEnabled.Store(true)
	return nil
}

// ForeignKeyCheck runs PRAGMA foreign_key_check and fails if any referential integrity error exists.
func (s *Store) ForeignKeyCheck() error {
	rows, err := s.rdb.Query(`PRAGMA foreign_key_check`)
	if err != nil {
		return err
	}
	defer rows.Close()
	if rows.Next() {
		var tbl, parent string
		var rowid, fkid sql.NullInt64
		_ = rows.Scan(&tbl, &rowid, &parent, &fkid)
		return fmt.Errorf("sqlite foreign_key_check violation in table %q (rowid=%d -> %q)", tbl, rowid.Int64, parent)
	}
	return rows.Err()
}

func upsertInodeTx(tx *sql.Tx, n oplogInode) error {
	pinned := 0
	if n.Pinned {
		pinned = 1
	}
	evict := 0
	if n.EvictOnSync {
		evict = 1
	}
	// CRITICAL: Use ON CONFLICT(ino) DO UPDATE (never INSERT OR REPLACE!) so SQLite never fires
	// ON DELETE CASCADE on extents(ino) for existing inodes.
	_, err := tx.Exec(`
		INSERT INTO inodes (
			ino, kind, mode, size, mtime_ns, ctime_ns, state, pinned, evict_on_sync,
			target, local_path, dirty_gen, closed_at_ns, obj_id, merged_objs,
			head_rev, base_rev, conflict_rev, conflict_kind
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(ino) DO UPDATE SET
			kind          = excluded.kind,
			mode          = excluded.mode,
			size          = excluded.size,
			mtime_ns      = excluded.mtime_ns,
			ctime_ns      = excluded.ctime_ns,
			state         = excluded.state,
			pinned        = excluded.pinned,
			evict_on_sync = excluded.evict_on_sync,
			target        = excluded.target,
			local_path    = excluded.local_path,
			dirty_gen     = excluded.dirty_gen,
			closed_at_ns  = excluded.closed_at_ns,
			obj_id        = excluded.obj_id,
			merged_objs   = excluded.merged_objs,
			head_rev      = excluded.head_rev,
			base_rev      = excluded.base_rev,
			conflict_rev  = excluded.conflict_rev,
			conflict_kind = excluded.conflict_kind`,
		n.Ino, n.Kind, n.Mode, n.Size, n.MtimeNS, n.CtimeNS, n.State, pinned, evict,
		n.Target, n.LocalPath, n.DirtyGen, n.ClosedAtNS, n.ObjID, n.MergedObjs,
		n.HeadRev, n.BaseRev, n.ConflictRev, n.ConflictKind)
	return err
}

// ApplyDeltaBatch replays all logical mutations in batch inside a single atomic SQLite transaction.
func (s *Store) ApplyDeltaBatch(batch DeltaBatch) error {
	if batch.Version != 1 {
		return fmt.Errorf("unsupported delta batch version %d", batch.Version)
	}
	tx, err := s.wdb.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	for _, e := range batch.Entries {
		if err := applyOplogEntryTx(tx, e); err != nil {
			return fmt.Errorf("replay seq %d (%s): %w", e.Seq, e.Op, err)
		}
	}
	return tx.Commit()
}

func applyOplogEntryTx(tx *sql.Tx, e OplogEntry) error {
	switch e.Op {
	case opCreateNode:
		var p opCreateNodePayload
		if err := json.Unmarshal(e.Payload, &p); err != nil {
			return err
		}
		if err := upsertInodeTx(tx, p.Inode); err != nil {
			return err
		}
		if _, err := tx.Exec(`INSERT INTO dents (parent_ino, name, child_ino) VALUES (?, ?, ?) ON CONFLICT(parent_ino, name) DO UPDATE SET child_ino = excluded.child_ino`,
			p.ParentIno, p.Name, p.Inode.Ino); err != nil {
			return err
		}
		_, err := tx.Exec(`UPDATE inodes SET mtime_ns = ?, ctime_ns = ? WHERE ino = ?`,
			p.ParentMtimeNS, p.ParentCtimeNS, p.ParentIno)
		return err

	case opBatchCreateNodes:
		var p opBatchCreateNodesPayload
		if err := json.Unmarshal(e.Payload, &p); err != nil {
			return err
		}
		for _, item := range p.Nodes {
			if err := upsertInodeTx(tx, item.Inode); err != nil {
				return err
			}
			if _, err := tx.Exec(`INSERT INTO dents (parent_ino, name, child_ino) VALUES (?, ?, ?) ON CONFLICT(parent_ino, name) DO UPDATE SET child_ino = excluded.child_ino`,
				item.ParentIno, item.Name, item.Inode.Ino); err != nil {
				return err
			}
		}
		for _, pt := range p.ParentTimes {
			if _, err := tx.Exec(`UPDATE inodes SET mtime_ns = ?, ctime_ns = ? WHERE ino = ?`,
				pt.MtimeNS, pt.CtimeNS, pt.Ino); err != nil {
				return err
			}
		}
		return nil

	case opCommitPack:
		var p opCommitPackPayload
		if err := json.Unmarshal(e.Payload, &p); err != nil {
			return err
		}
		if p.Pack != nil && p.Pack.PackID != "" {
			if _, err := tx.Exec(`INSERT OR IGNORE INTO packs (pack_id, remote_id, size, blob_count, created_ns) VALUES (?, ?, ?, ?, ?)`,
				p.Pack.PackID, p.Pack.RemoteID, p.Pack.Size, p.Pack.BlobCount, p.Pack.CreatedNS); err != nil {
				return err
			}
		}
		for _, b := range p.Blobs {
			if _, err := tx.Exec(`INSERT OR IGNORE INTO blobs (hash, pack_id, pack_offset, enc_len, raw_len, flags) VALUES (?, ?, ?, ?, ?, ?)`,
				b.Hash, b.PackID, b.PackOffset, b.EncLen, b.RawLen, b.Flags); err != nil {
				return err
			}
		}
		for _, f := range p.Files {
			if err := upsertInodeTx(tx, f.Inode); err != nil {
				return err
			}
			if _, err := tx.Exec(`DELETE FROM extents WHERE ino = ?`, f.Inode.Ino); err != nil {
				return err
			}
			for _, ex := range f.Extents {
				if _, err := tx.Exec(`INSERT INTO extents (ino, file_offset, length, blob_hash, blob_offset) VALUES (?, ?, ?, ?, ?)`,
					f.Inode.Ino, ex.FileOffset, ex.Length, ex.BlobHash, ex.BlobOffset); err != nil {
					return err
				}
			}
			if _, err := tx.Exec(`DELETE FROM dents WHERE child_ino = ?`, f.Inode.Ino); err != nil {
				return err
			}
			for _, d := range f.Dents {
				if _, err := tx.Exec(`INSERT INTO dents (parent_ino, name, child_ino) VALUES (?, ?, ?) ON CONFLICT(parent_ino, name) DO UPDATE SET child_ino = excluded.child_ino`,
					d.ParentIno, d.Name, f.Inode.Ino); err != nil {
					return err
				}
			}
		}
		for _, pt := range p.ParentTimes {
			if _, err := tx.Exec(`UPDATE inodes SET mtime_ns = ?, ctime_ns = ? WHERE ino = ?`,
				pt.MtimeNS, pt.CtimeNS, pt.Ino); err != nil {
				return err
			}
		}
		return nil

	case opSetAttr:
		var p opSetAttrPayload
		if err := json.Unmarshal(e.Payload, &p); err != nil {
			return err
		}
		if p.Mode != nil && p.MtimeNS != nil {
			_, err := tx.Exec(`UPDATE inodes SET mode = ?, mtime_ns = ?, ctime_ns = ? WHERE ino = ?`,
				*p.Mode, *p.MtimeNS, p.CtimeNS, p.Ino)
			return err
		}
		if p.Mode != nil {
			_, err := tx.Exec(`UPDATE inodes SET mode = ?, ctime_ns = ? WHERE ino = ?`,
				*p.Mode, p.CtimeNS, p.Ino)
			return err
		}
		if p.MtimeNS != nil {
			_, err := tx.Exec(`UPDATE inodes SET mtime_ns = ?, ctime_ns = ? WHERE ino = ?`,
				*p.MtimeNS, p.CtimeNS, p.Ino)
			return err
		}
		return nil

	case opSetPinned:
		var p opSetPinnedPayload
		if err := json.Unmarshal(e.Payload, &p); err != nil {
			return err
		}
		v := 0
		if p.Pinned {
			v = 1
		}
		_, err := tx.Exec(`UPDATE inodes SET pinned = ? WHERE ino = ?`, v, p.Ino)
		return err

	case opLink:
		var p opLinkPayload
		if err := json.Unmarshal(e.Payload, &p); err != nil {
			return err
		}
		if _, err := tx.Exec(`INSERT INTO dents (parent_ino, name, child_ino) VALUES (?, ?, ?) ON CONFLICT(parent_ino, name) DO UPDATE SET child_ino = excluded.child_ino`,
			p.ParentIno, p.Name, p.ChildIno); err != nil {
			return err
		}
		if _, err := tx.Exec(`UPDATE inodes SET ctime_ns = ? WHERE ino = ?`, p.ChildCtimeNS, p.ChildIno); err != nil {
			return err
		}
		_, err := tx.Exec(`UPDATE inodes SET mtime_ns = ?, ctime_ns = ? WHERE ino = ?`,
			p.ParentMtimeNS, p.ParentCtimeNS, p.ParentIno)
		return err

	case opUnlink:
		var p opUnlinkPayload
		if err := json.Unmarshal(e.Payload, &p); err != nil {
			return err
		}
		if _, err := tx.Exec(`DELETE FROM dents WHERE parent_ino = ? AND name = ?`, p.ParentIno, p.Name); err != nil {
			return err
		}
		if p.DeleteInode {
			if p.ChildIno > 0 {
				if _, err := tx.Exec(`DELETE FROM inodes WHERE ino = ?`, p.ChildIno); err != nil {
					return err
				}
			}
		} else if p.ChildIno > 0 && p.ChildCtimeNS > 0 {
			if _, err := tx.Exec(`UPDATE inodes SET ctime_ns = ? WHERE ino = ?`, p.ChildCtimeNS, p.ChildIno); err != nil {
				return err
			}
		}
		_, err := tx.Exec(`UPDATE inodes SET mtime_ns = ?, ctime_ns = ? WHERE ino = ?`,
			p.ParentMtimeNS, p.ParentCtimeNS, p.ParentIno)
		return err

	case opRmdir:
		var p opRmdirPayload
		if err := json.Unmarshal(e.Payload, &p); err != nil {
			return err
		}
		if _, err := tx.Exec(`DELETE FROM dents WHERE parent_ino = ? AND name = ?`, p.ParentIno, p.Name); err != nil {
			return err
		}
		if _, err := tx.Exec(`DELETE FROM inodes WHERE ino = ?`, p.ChildIno); err != nil {
			return err
		}
		_, err := tx.Exec(`UPDATE inodes SET mtime_ns = ?, ctime_ns = ? WHERE ino = ?`,
			p.ParentMtimeNS, p.ParentCtimeNS, p.ParentIno)
		return err

	case opRename:
		var p opRenamePayload
		if err := json.Unmarshal(e.Payload, &p); err != nil {
			return err
		}
		if _, err := tx.Exec(`DELETE FROM dents WHERE parent_ino = ? AND name = ?`, p.NewParent, p.NewName); err != nil {
			return err
		}
		if p.DeleteReplaced && p.ReplacedIno > 0 {
			if _, err := tx.Exec(`DELETE FROM inodes WHERE ino = ?`, p.ReplacedIno); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(`DELETE FROM dents WHERE parent_ino = ? AND name = ?`, p.OldParent, p.OldName); err != nil {
			return err
		}
		if _, err := tx.Exec(`INSERT INTO dents (parent_ino, name, child_ino) VALUES (?, ?, ?) ON CONFLICT(parent_ino, name) DO UPDATE SET child_ino = excluded.child_ino`,
			p.NewParent, p.NewName, p.ChildIno); err != nil {
			return err
		}
		_, err := tx.Exec(`UPDATE inodes SET mtime_ns = ?, ctime_ns = ? WHERE ino IN (?, ?)`,
			p.NowNS, p.NowNS, p.OldParent, p.NewParent)
		return err

	case opDeleteSubtree:
		var p opDeleteSubtreePayload
		if err := json.Unmarshal(e.Payload, &p); err != nil {
			return err
		}
		rows, err := tx.Query(`
			WITH RECURSIVE tree(ino) AS (
				SELECT ?
				UNION
				SELECT d.child_ino FROM dents d JOIN tree t ON d.parent_ino = t.ino
			)
			SELECT i.ino FROM inodes i JOIN tree t ON i.ino = t.ino`, p.RootIno)
		if err != nil {
			return err
		}
		var inos []int64
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return err
			}
			inos = append(inos, id)
		}
		rows.Close()
		if len(inos) > 0 {
			if _, err := tx.Exec(`DELETE FROM dents WHERE child_ino = ?`, p.RootIno); err != nil {
				return err
			}
			for start := 0; start < len(inos); start += sqlBatchSize {
				end := min(start+sqlBatchSize, len(inos))
				chunk := inos[start:end]
				args := make([]any, len(chunk))
				for i, id := range chunk {
					args[i] = id
				}
				ph := placeholders(len(chunk))
				if _, err := tx.Exec(`DELETE FROM dents WHERE parent_ino IN (`+ph+`)`, args...); err != nil {
					return err
				}
			}
			for start := 0; start < len(inos); start += sqlBatchSize {
				end := min(start+sqlBatchSize, len(inos))
				chunk := inos[start:end]
				args := make([]any, len(chunk))
				for i, id := range chunk {
					args[i] = id
				}
				ph := placeholders(len(chunk))
				if _, err := tx.Exec(`DELETE FROM inodes WHERE ino IN (`+ph+`) AND NOT EXISTS (SELECT 1 FROM dents WHERE child_ino = inodes.ino)`, args...); err != nil {
					return err
				}
			}
		}
		if p.ParentIno > 0 {
			_, err := tx.Exec(`UPDATE inodes SET mtime_ns = ?, ctime_ns = ? WHERE ino = ?`,
				p.NowNS, p.NowNS, p.ParentIno)
			return err
		}
		return nil

	case opCreateSnapshot:
		var p opCreateSnapshotPayload
		if err := json.Unmarshal(e.Payload, &p); err != nil {
			return err
		}
		if _, err := tx.Exec(`INSERT INTO snapshots (snap_id, name, created_ns, note) VALUES (?, ?, ?, ?) ON CONFLICT(snap_id) DO NOTHING`,
			p.SnapID, p.Name, p.CreatedNS, p.Note); err != nil {
			return err
		}
		if _, err := tx.Exec(`
			INSERT INTO snap_inodes (snap_id, ino, kind, mode, size, mtime_ns, ctime_ns, target)
			SELECT ?, ino, kind, mode, size, mtime_ns, ctime_ns, target
			FROM inodes
			WHERE kind != ? OR state IN (?, ?)`, p.SnapID, KindFile, StateCachedClean, StateCloudOnly); err != nil {
			return err
		}
		for start := 0; start < len(p.ExcludeInos); start += sqlBatchSize {
			end := min(start+sqlBatchSize, len(p.ExcludeInos))
			chunk := p.ExcludeInos[start:end]
			args := make([]any, 1+len(chunk))
			args[0] = p.SnapID
			for i, id := range chunk {
				args[1+i] = id
			}
			if _, err := tx.Exec(`DELETE FROM snap_inodes WHERE snap_id = ? AND ino IN (`+placeholders(len(chunk))+`)`, args...); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(`
			INSERT INTO snap_dents (snap_id, parent_ino, name, child_ino)
			SELECT ?, d.parent_ino, d.name, d.child_ino
			FROM dents d
			JOIN snap_inodes si ON si.snap_id = ? AND si.ino = d.child_ino`, p.SnapID, p.SnapID); err != nil {
			return err
		}
		_, err := tx.Exec(`
			INSERT INTO snap_extents (snap_id, ino, file_offset, length, blob_hash, blob_offset)
			SELECT ?, e.ino, e.file_offset, e.length, e.blob_hash, e.blob_offset
			FROM extents e
			JOIN snap_inodes si ON si.snap_id = ? AND si.ino = e.ino`, p.SnapID, p.SnapID)
		return err

	case opDeleteSnapshot:
		var p opDeleteSnapshotPayload
		if err := json.Unmarshal(e.Payload, &p); err != nil {
			return err
		}
		_, err := tx.Exec(`DELETE FROM snapshots WHERE name = ?`, p.Name)
		return err

	case opCommitGC:
		var p opCommitGCPayload
		if err := json.Unmarshal(e.Payload, &p); err != nil {
			return err
		}
		for _, pk := range p.NewPacks {
			if _, err := tx.Exec(`INSERT OR IGNORE INTO packs (pack_id, remote_id, size, blob_count, created_ns) VALUES (?, ?, ?, ?, ?)`,
				pk.PackID, pk.RemoteID, pk.Size, pk.BlobCount, pk.CreatedNS); err != nil {
				return err
			}
		}
		for _, mv := range p.Moves {
			if _, err := tx.Exec(`UPDATE blobs SET pack_id = ?, pack_offset = ? WHERE hash = ?`,
				mv.NewPackID, mv.NewOffset, mv.Hash); err != nil {
				return err
			}
		}
		for start := 0; start < len(p.DeletedBlobs); start += sqlBatchSize {
			end := min(start+sqlBatchSize, len(p.DeletedBlobs))
			chunk := p.DeletedBlobs[start:end]
			args := make([]any, len(chunk))
			for i, h := range chunk {
				args[i] = h
			}
			if _, err := tx.Exec(`DELETE FROM blobs WHERE hash IN (`+placeholders(len(chunk))+`)`, args...); err != nil {
				return err
			}
		}
		for start := 0; start < len(p.RemovedPacks); start += sqlBatchSize {
			end := min(start+sqlBatchSize, len(p.RemovedPacks))
			chunk := p.RemovedPacks[start:end]
			args := make([]any, len(chunk))
			for i, pid := range chunk {
				args[i] = pid
			}
			if _, err := tx.Exec(`DELETE FROM packs WHERE pack_id IN (`+placeholders(len(chunk))+`)`, args...); err != nil {
				return err
			}
		}
		return nil

	case opAddOffload:
		var p opAddOffloadPayload
		if err := json.Unmarshal(e.Payload, &p); err != nil {
			return err
		}
		ev := 0
		if p.EvictOnSync {
			ev = 1
		}
		_, err := tx.Exec(`
			INSERT INTO offloads (id, orig_path, vault_path, root_ino, policy, evict_on_sync, created_ns)
			VALUES (?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(orig_path) DO UPDATE SET
				vault_path    = excluded.vault_path,
				root_ino      = excluded.root_ino,
				policy        = excluded.policy,
				evict_on_sync = excluded.evict_on_sync,
				created_ns    = excluded.created_ns`,
			p.ID, p.OrigPath, p.VaultPath, p.RootIno, p.Policy, ev, p.CreatedNS)
		return err

	case opRemoveOffload:
		var p opRemoveOffloadPayload
		if err := json.Unmarshal(e.Payload, &p); err != nil {
			return err
		}
		_, err := tx.Exec(`DELETE FROM offloads WHERE orig_path = ?`, p.OrigPath)
		return err

	case opSaveSyncKV:
		var p opSaveSyncKVPayload
		if err := json.Unmarshal(e.Payload, &p); err != nil {
			return err
		}
		return p.apply(tx)

	case opSetHeadRev:
		var p opSetHeadRevPayload
		if err := json.Unmarshal(e.Payload, &p); err != nil {
			return err
		}
		return p.apply(tx)

	case opSetKV:
		var p opSetKVPayload
		if err := json.Unmarshal(e.Payload, &p); err != nil {
			return err
		}
		return setKVTx(tx, p.Key, p.Value)

	default:
		return fmt.Errorf("unknown oplog op %q", e.Op)
	}
}

func isSnapInternalKV(key string) bool {
	return strings.HasPrefix(key, "snap_")
}
