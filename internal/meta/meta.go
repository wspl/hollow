package meta

import (
	"crypto/rand"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	_ "modernc.org/sqlite"
)

const RootObjID = "00000000000000000000000000000001"

var objIDSeq atomic.Uint32

// newObjID generates a time-ordered 128-bit hex object ID (48-bit Unix ms + 16-bit sequence +
// 64-bit CSPRNG). Right-edge monotonic insertion eliminates random B-tree page thrashing in
// idx_inodes_obj at 1M+ rows while remaining globally unique across devices.
func newObjID() string {
	var b [16]byte
	ms := uint64(time.Now().UnixMilli())
	b[0] = byte(ms >> 40)
	b[1] = byte(ms >> 32)
	b[2] = byte(ms >> 24)
	b[3] = byte(ms >> 16)
	b[4] = byte(ms >> 8)
	b[5] = byte(ms)
	binary.BigEndian.PutUint16(b[6:8], uint16(objIDSeq.Add(1)))
	_, _ = rand.Read(b[8:16])
	return hex.EncodeToString(b[:])
}

type InodeKind int

const (
	KindFile    InodeKind = 1
	KindDir     InodeKind = 2
	KindSymlink InodeKind = 3
)

type InodeState int

const (
	StateLocalDirty  InodeState = 0
	StateCachedClean InodeState = 1
	StateCloudOnly   InodeState = 2
	StateLocalOnly   InodeState = 3 // ignored patterns like target/, node_modules/
)

func (s InodeState) String() string {
	switch s {
	case StateLocalDirty:
		return "dirty"
	case StateCachedClean:
		return "cached"
	case StateCloudOnly:
		return "cloud"
	case StateLocalOnly:
		return "local-only"
	default:
		return "unknown"
	}
}

var (
	ErrNotFound = errors.New("not found")
	ErrExists   = errors.New("already exists")
	ErrNotEmpty = errors.New("directory not empty")
	ErrNotDir   = errors.New("not a directory")
	ErrIsDir    = errors.New("is a directory")
	ErrReadOnly = errors.New("read-only filesystem")
)

type SnapshotRecord struct {
	SnapID    int64
	Name      string
	CreatedNS int64
	Note      string
	FileCount int64
	TotalSize int64
}

type PackGCInfo struct {
	Pack      Pack
	LiveBlobs []Blob
	DeadBlobs []Blob
	LiveBytes int64
	DeadBytes int64
	LiveRatio float64
}

// PackGCSummary holds per-pack live/dead aggregates computed directly in SQLite
// in O(packs) RAM without materializing every blob row into Go heap.
type PackGCSummary struct {
	Pack          Pack
	LiveBlobCount int
	DeadBlobCount int
	LiveBytes     int64
	DeadBytes     int64
	LiveRatio     float64
}

// OffloadNodeSpec describes a single file or symlink node to insert inside BatchCreateOffloadNodes.
type OffloadNodeSpec struct {
	ParentIno   int64
	Name        string
	Kind        InodeKind
	Mode        uint32
	State       InodeState
	Size        int64
	MtimeNS     int64
	Target      string
	LocalPath   string
	EvictOnSync bool
}

// OffloadCreatedNode is returned by BatchCreateOffloadNodes for each inserted node.
type OffloadCreatedNode struct {
	Ino   int64
	State InodeState
	Size  int64
}

// InoRange represents an inclusive contiguous range [Min, Max] of inode numbers.
type InoRange struct {
	Min int64
	Max int64
}

// InoRangeStateCounts aggregates file counts and bytes across a set of inode ranges by state.
type InoRangeStateCounts struct {
	SyncedFiles int
	SyncedBytes int64
	DirtyFiles  int
	DirtyBytes  int64
	OtherFiles  int
	OtherBytes  int64
}

// ImportedNodeSpec describes a single CLOUD_ONLY file or symlink to import directly from a
// cloud BackupSnapshot into meta.db without re-uploading any blob data.
type ImportedNodeSpec struct {
	ParentIno int64
	Name      string
	Kind      InodeKind
	Mode      uint32
	Size      int64
	MtimeNS   int64
	Target    string
	Extents   []Extent
}

type BlobMove struct {
	Hash      string
	NewPackID string
	NewOffset int64
}

type Inode struct {
	Ino          int64
	Kind         InodeKind
	Mode         uint32
	Size         int64
	MtimeNS      int64
	CtimeNS      int64
	State        InodeState
	Pinned       bool
	EvictOnSync  bool   // if true, packer commits directly to CLOUD_ONLY and deletes staging immediately
	Target       string
	LocalPath    string // optional direct path in staging for zero-copy offload imports
	DirtyGen     int64  // incremented on every write so packer won't overwrite newer edits
	ClosedAtNS   int64  // last close time for quiescence packing
	ObjID        string // globally unique 128-bit CRDT object ID
	MergedObjs   string // comma-separated ObjIDs of a directory or file that is several objects in the vault
	HeadRev      string // current committed CRDT revision OpID ("<dev>:<seq>")
	BaseRev      string // HeadRev frozen on clean->dirty transition for causal conflict detection
	ConflictRev  string // non-empty iff this inode is a projected MVR content conflict copy
	ConflictKind string // "", "content", "name", "case"
	Nlink        int    // optional live hard-link count (0 means default: 2 for dirs, 1 for files/symlinks)
}

type StagedRef struct {
	Ino       int64
	State     InodeState
	LocalPath string
}

type RemovedInode struct {
	Ino          int64
	State        InodeState
	LocalPath    string
	ObjID        string
	MergedObjs   string
	ConflictRev  string
	ConflictKind string
	StillLinked  bool // true if other hard links still reference Ino (inode & staging must be kept!)
}

type DirEntry struct {
	Name  string
	Inode Inode
}

type Pack struct {
	PackID    string
	RemoteID  string
	Size      int64
	BlobCount int
	CreatedNS int64
}

type Blob struct {
	Hash       string
	PackID     string
	RemoteID   string
	PackOffset int64
	EncLen     int64
	RawLen     int64
	Flags      uint8

	// PartlyUsed is set if some file uses only a part of the blob. The rest is usually needed
	// elsewhere in the same file.
	PartlyUsed bool `json:"-"`
}

// Extent says that Length bytes of a file are those of a blob, from BlobOffset on.
type Extent struct {
	FileOffset int64
	Length     int64
	BlobHash   string
	BlobOffset int64 `json:",omitempty"`
}

type ExtentWithBlob struct {
	FileOffset int64
	Length     int64
	Blob       Blob
	BlobOffset int64
}

// blobPartlyUsed is set in the flags of blobs of which some extent uses only a part. Older versions
// of hollow know no offsets into blobs. With an unknown flag they fail to read the file instead of
// returning the wrong data.
const blobPartlyUsed = 0x80

type DirtyFile struct {
	ParentIno     int64
	ParentMtimeNS int64
	Name          string
	Inode         Inode
}

type FileExtentCommit struct {
	Ino         int64
	ExpectedGen int64
	Size        int64
	Extents     []Extent
	NewState    InodeState
}

type OffloadRecord struct {
	ID          int64  `json:"id"`
	OrigPath    string `json:"orig_path"`
	VaultPath   string `json:"vault_path"`
	RootIno     int64  `json:"root_ino"`
	Policy      string `json:"policy"`
	EvictOnSync bool   `json:"evict_on_sync"`
	CreatedNS   int64  `json:"created_ns"`
}

type OffloadSummary struct {
	OffloadRecord
	Status         string `json:"status"` // uploading, cloud_only, cached, mixed, local_only
	TotalFiles     int64  `json:"total_files"`
	TotalBytes     int64  `json:"total_bytes"`
	DirtyFiles     int64  `json:"dirty_files"`
	DirtyBytes     int64  `json:"dirty_bytes"`
	CachedFiles    int64  `json:"cached_files"`
	CachedBytes    int64  `json:"cached_bytes"`
	CloudFiles     int64  `json:"cloud_files"`
	CloudBytes     int64  `json:"cloud_bytes"`
	LocalOnlyFiles int64  `json:"local_only_files"`
	LocalOnlyBytes int64  `json:"local_only_bytes"`
	LastModifiedNS int64  `json:"last_modified_ns"`
}

type VaultStats struct {
	TotalFiles   int64
	TotalDirs    int64
	DirtyFiles   int64
	DirtyBytes   int64
	CachedFiles  int64
	CachedBytes  int64
	CloudFiles   int64
	CloudBytes   int64
	PackCount    int64
	PackBytes    int64
	BlobCount    int64
	BlobRawBytes int64
}

// writeCacheKiB of pages are kept in memory by the connection that writes.
const writeCacheKiB = 32000

type Store struct {
	path              string
	wdb               *sql.DB
	rdb               *sql.DB
	oplogEnabled      atomic.Bool
	baseMaxIno        atomic.Int64
	pendingBaseMaxIno atomic.Int64

	flusher      flusher
	handOver     flusher
	namesFlushed atomic.Bool
	onFlush      func() error
}

const schemaSQL = `
CREATE TABLE IF NOT EXISTS kv (
	key   TEXT PRIMARY KEY,
	value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS inodes (
	ino          INTEGER PRIMARY KEY AUTOINCREMENT,
	kind         INTEGER NOT NULL,
	mode         INTEGER NOT NULL,
	size         INTEGER NOT NULL DEFAULT 0,
	mtime_ns     INTEGER NOT NULL,
	ctime_ns     INTEGER NOT NULL,
	state        INTEGER NOT NULL DEFAULT 0,
	pinned        INTEGER NOT NULL DEFAULT 0,
	evict_on_sync INTEGER NOT NULL DEFAULT 0,
	target        TEXT NOT NULL DEFAULT '',
	local_path    TEXT NOT NULL DEFAULT '',
	dirty_gen     INTEGER NOT NULL DEFAULT 0,
	closed_at_ns  INTEGER NOT NULL DEFAULT 0,
	obj_id        TEXT NOT NULL DEFAULT '',
	merged_objs   TEXT NOT NULL DEFAULT '',
	head_rev      TEXT NOT NULL DEFAULT '',
	base_rev      TEXT NOT NULL DEFAULT '',
	conflict_rev  TEXT NOT NULL DEFAULT '',
	conflict_kind TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_inodes_obj ON inodes(obj_id, conflict_rev);
CREATE INDEX IF NOT EXISTS idx_inodes_dirty_ino ON inodes(kind, ino) WHERE state = 0;
CREATE INDEX IF NOT EXISTS idx_inodes_pinned ON inodes(ino) WHERE pinned <> 0;

CREATE TABLE IF NOT EXISTS sync_kv (
	key   TEXT PRIMARY KEY,
	value BLOB NOT NULL
);

CREATE TABLE IF NOT EXISTS dents (
	parent_ino INTEGER NOT NULL,
	name       TEXT NOT NULL,
	child_ino  INTEGER NOT NULL,
	PRIMARY KEY (parent_ino, name)
);
CREATE INDEX IF NOT EXISTS idx_dents_child ON dents(child_ino);

CREATE TABLE IF NOT EXISTS packs (
	pack_id    TEXT PRIMARY KEY,
	remote_id  TEXT NOT NULL,
	size       INTEGER NOT NULL,
	blob_count INTEGER NOT NULL,
	created_ns INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS blobs (
	hash        TEXT PRIMARY KEY,
	pack_id     TEXT NOT NULL REFERENCES packs(pack_id),
	pack_offset INTEGER NOT NULL,
	enc_len     INTEGER NOT NULL,
	raw_len     INTEGER NOT NULL,
	flags       INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_blobs_pack ON blobs(pack_id, pack_offset);

CREATE TABLE IF NOT EXISTS extents (
	ino         INTEGER NOT NULL REFERENCES inodes(ino) ON DELETE CASCADE,
	file_offset INTEGER NOT NULL,
	length      INTEGER NOT NULL,
	blob_hash   TEXT NOT NULL REFERENCES blobs(hash),
	blob_offset INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (ino, file_offset)
);
CREATE INDEX IF NOT EXISTS idx_extents_blob ON extents(blob_hash);

CREATE TABLE IF NOT EXISTS offloads (
	id            INTEGER PRIMARY KEY AUTOINCREMENT,
	orig_path     TEXT UNIQUE NOT NULL,
	vault_path    TEXT NOT NULL DEFAULT '',
	root_ino      INTEGER NOT NULL,
	policy        TEXT NOT NULL DEFAULT 'upload',
	evict_on_sync INTEGER NOT NULL DEFAULT 0,
	created_ns    INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS snapshots (
	snap_id    INTEGER PRIMARY KEY AUTOINCREMENT,
	name       TEXT UNIQUE NOT NULL,
	created_ns INTEGER NOT NULL,
	note       TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS snap_inodes (
	snap_id  INTEGER NOT NULL REFERENCES snapshots(snap_id) ON DELETE CASCADE,
	ino      INTEGER NOT NULL,
	kind     INTEGER NOT NULL,
	mode     INTEGER NOT NULL,
	size     INTEGER NOT NULL,
	mtime_ns INTEGER NOT NULL,
	ctime_ns INTEGER NOT NULL,
	target   TEXT NOT NULL DEFAULT '',
	PRIMARY KEY (snap_id, ino)
);

CREATE TABLE IF NOT EXISTS snap_dents (
	snap_id    INTEGER NOT NULL REFERENCES snapshots(snap_id) ON DELETE CASCADE,
	parent_ino INTEGER NOT NULL,
	name       TEXT NOT NULL,
	child_ino  INTEGER NOT NULL,
	PRIMARY KEY (snap_id, parent_ino, name)
);
CREATE INDEX IF NOT EXISTS idx_snap_dents_child ON snap_dents(snap_id, child_ino);

CREATE TABLE IF NOT EXISTS snap_extents (
	snap_id     INTEGER NOT NULL REFERENCES snapshots(snap_id) ON DELETE CASCADE,
	ino         INTEGER NOT NULL,
	file_offset INTEGER NOT NULL,
	length      INTEGER NOT NULL,
	blob_hash   TEXT NOT NULL REFERENCES blobs(hash),
	blob_offset INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (snap_id, ino, file_offset)
);
CREATE INDEX IF NOT EXISTS idx_snap_extents_blob ON snap_extents(blob_hash);

CREATE TABLE IF NOT EXISTS meta_oplog (
	seq     INTEGER PRIMARY KEY AUTOINCREMENT,
	op      TEXT NOT NULL,
	payload TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS meta_oplog_cloud_inos (
	ino INTEGER PRIMARY KEY
);
`

// addBlobOffsets adds the column blob_offset to databases made before it existed.
func addBlobOffsets(db *sql.DB) error {
	for _, table := range []string{"extents", "snap_extents"} {
		has := func() (n int, err error) {
			err = db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info(?) WHERE name = 'blob_offset'`, table).Scan(&n)
			return n, err
		}
		if n, err := has(); err != nil || n > 0 {
			if err != nil {
				return err
			}
			continue
		}
		if _, err := db.Exec(`ALTER TABLE ` + table + ` ADD COLUMN blob_offset INTEGER NOT NULL DEFAULT 0`); err != nil {
			if n, herr := has(); herr != nil || n == 0 { // else another process was faster
				return err
			}
		}
	}
	return nil
}

func Open(dbPath string) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
		return nil, err
	}
	// checkpoint_fullfsync matters on macOS, where a plain fsync leaves the data in the drive's cache:
	// the log must not be started over before the database file is safe.
	// auto_vacuum(INCREMENTAL) MUST precede journal_mode(WAL) so SQLite activates it on brand-new DBs
	// before page 1 is initialized (safe no-op on existing DBs).
	// _txlock=immediate because a transaction that has read something and then writes does not wait for the
	// lock (busy_timeout is not for that), but fails. Connections that only read take it for a moment, too,
	// when they find the index of the WAL half written.
	wdsn := fmt.Sprintf("file:%s?_txlock=immediate&_pragma=auto_vacuum(INCREMENTAL)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=checkpoint_fullfsync(ON)&_pragma=foreign_keys(ON)&_pragma=busy_timeout(10000)&_pragma=cache_size(-%d)", dbPath, writeCacheKiB)
	wdb, err := sql.Open("sqlite", wdsn)
	if err != nil {
		return nil, err
	}
	wdb.SetMaxOpenConns(1)
	if _, err := wdb.Exec(schemaSQL); err != nil {
		_ = wdb.Close()
		return nil, fmt.Errorf("init schema: %w", err)
	}
	if err := addBlobOffsets(wdb); err != nil {
		_ = wdb.Close()
		return nil, fmt.Errorf("init schema: %w", err)
	}
	now := time.Now().UnixNano()
	if _, err := wdb.Exec(`INSERT OR IGNORE INTO inodes (ino, kind, mode, size, mtime_ns, ctime_ns, state, obj_id) VALUES (1, ?, ?, 0, ?, ?, ?, ?)`,
		KindDir, 0o755, now, now, StateCachedClean, RootObjID); err != nil {
		_ = wdb.Close()
		return nil, err
	}

	rdsn := fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=checkpoint_fullfsync(ON)&_pragma=query_only(ON)&_pragma=busy_timeout(10000)&_pragma=cache_size(-32000)", dbPath)
	rdb, err := sql.Open("sqlite", rdsn)
	if err != nil {
		_ = wdb.Close()
		return nil, err
	}
	rdb.SetMaxOpenConns(16)
	st := &Store{path: dbPath, wdb: wdb, rdb: rdb}
	st.initOplogState()
	return st, nil
}

// PackIDs returns the IDs of all packs this drive uses, also those only its snapshots need.
func (s *Store) PackIDs() ([]string, error) {
	rows, err := s.rdb.Query(`SELECT pack_id FROM packs ORDER BY pack_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// CompactDB returns freed pages (when auto_vacuum=INCREMENTAL) and truncates the WAL file.
func (s *Store) CompactDB() {
	if s == nil || s.wdb == nil {
		return
	}
	_, _ = s.wdb.Exec(`PRAGMA incremental_vacuum`)
	_, _ = s.wdb.Exec(`PRAGMA wal_checkpoint(TRUNCATE)`)
}

// QueryRowForTest executes a single-column PRAGMA/query for unit tests.
func (s *Store) QueryRowForTest(query string, dest any) error {
	return s.wdb.QueryRow(query).Scan(dest)
}

func (s *Store) Close() error {
	e1 := s.rdb.Close()
	e2 := s.wdb.Close()
	if e1 != nil {
		return e1
	}
	return e2
}

func (s *Store) GetKV(key string) (string, error) {
	var v string
	err := s.rdb.QueryRow(`SELECT value FROM kv WHERE key = ?`, key).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrNotFound
	}
	return v, err
}

func (s *Store) SetKV(key, value string) error {
	if !s.oplogEnabled.Load() || isSnapInternalKV(key) {
		_, err := s.wdb.Exec(`INSERT INTO kv(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value`, key, value)
		return err
	}
	tx, err := s.wdb.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := setKVTx(tx, key, value); err != nil {
		return err
	}
	if err := s.appendOplogTx(tx, opSetKV, opSetKVPayload{Key: key, Value: value}); err != nil {
		return err
	}
	return tx.Commit()
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanInode(sc rowScanner) (Inode, error) {
	var ino Inode
	var pinned, evict int
	err := sc.Scan(&ino.Ino, &ino.Kind, &ino.Mode, &ino.Size, &ino.MtimeNS, &ino.CtimeNS,
		&ino.State, &pinned, &evict, &ino.Target, &ino.LocalPath, &ino.DirtyGen, &ino.ClosedAtNS,
		&ino.ObjID, &ino.MergedObjs, &ino.HeadRev, &ino.BaseRev, &ino.ConflictRev, &ino.ConflictKind)
	ino.Pinned = pinned != 0
	ino.EvictOnSync = evict != 0
	return ino, err
}

const (
	inodeCols  = `ino, kind, mode, size, mtime_ns, ctime_ns, state, pinned, evict_on_sync, target, local_path, dirty_gen, closed_at_ns, obj_id, merged_objs, head_rev, base_rev, conflict_rev, conflict_kind`
	inodeColsI = `i.ino, i.kind, i.mode, i.size, i.mtime_ns, i.ctime_ns, i.state, i.pinned, i.evict_on_sync, i.target, i.local_path, i.dirty_gen, i.closed_at_ns, i.obj_id, i.merged_objs, i.head_rev, i.base_rev, i.conflict_rev, i.conflict_kind`
)

func (s *Store) GetInode(ino int64) (*Inode, error) {
	row := s.rdb.QueryRow(`SELECT `+inodeCols+` FROM inodes WHERE ino = ?`, ino)
	n, err := scanInode(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &n, nil
}

func (s *Store) Lookup(parentIno int64, name string) (*Inode, error) {
	row := s.rdb.QueryRow(`
		SELECT `+inodeColsI+`
		FROM dents d JOIN inodes i ON d.child_ino = i.ino
		WHERE d.parent_ino = ? AND d.name = ?`, parentIno, name)
	n, err := scanInode(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &n, nil
}

func (s *Store) LookupPath(relPath string) (*Inode, error) {
	clean := path.Clean("/" + relPath)
	if clean == "/" {
		return s.GetInode(1)
	}
	parts := strings.Split(strings.TrimPrefix(clean, "/"), "/")
	cur := int64(1)
	var node *Inode
	var err error
	for _, p := range parts {
		if p == "" {
			continue
		}
		node, err = s.Lookup(cur, p)
		if err != nil {
			return nil, err
		}
		cur = node.Ino
	}
	return node, nil
}

func scanDirEntries(rows *sql.Rows) ([]DirEntry, error) {
	defer rows.Close()
	var out []DirEntry
	for rows.Next() {
		var name string
		var n Inode
		var pinned, evict int
		if err := rows.Scan(&name, &n.Ino, &n.Kind, &n.Mode, &n.Size, &n.MtimeNS, &n.CtimeNS,
			&n.State, &pinned, &evict, &n.Target, &n.LocalPath, &n.DirtyGen, &n.ClosedAtNS,
			&n.ObjID, &n.MergedObjs, &n.HeadRev, &n.BaseRev, &n.ConflictRev, &n.ConflictKind); err != nil {
			return nil, err
		}
		n.Pinned = pinned != 0
		n.EvictOnSync = evict != 0
		out = append(out, DirEntry{Name: name, Inode: n})
	}
	return out, rows.Err()
}

func (s *Store) ListDir(parentIno int64) ([]DirEntry, error) {
	rows, err := s.rdb.Query(`
		SELECT d.name, `+inodeColsI+`
		FROM dents d JOIN inodes i ON d.child_ino = i.ino
		WHERE d.parent_ino = ?
		ORDER BY d.name`, parentIno)
	if err != nil {
		return nil, err
	}
	return scanDirEntries(rows)
}

// ListDirPage returns up to limit directory entries in parentIno strictly after afterName,
// ordered by name via the dents(parent_ino, name) primary key index (O(limit) RAM & SQL work).
func (s *Store) ListDirPage(parentIno int64, afterName string, limit int) ([]DirEntry, error) {
	if limit <= 0 {
		limit = 2048
	}
	var (
		rows *sql.Rows
		err  error
	)
	if afterName == "" {
		rows, err = s.rdb.Query(`
			SELECT d.name, `+inodeColsI+`
			FROM dents d JOIN inodes i ON d.child_ino = i.ino
			WHERE d.parent_ino = ?
			ORDER BY d.name
			LIMIT ?`, parentIno, limit)
	} else {
		rows, err = s.rdb.Query(`
			SELECT d.name, `+inodeColsI+`
			FROM dents d JOIN inodes i ON d.child_ino = i.ino
			WHERE d.parent_ino = ? AND d.name > ?
			ORDER BY d.name
			LIMIT ?`, parentIno, afterName, limit)
	}
	if err != nil {
		return nil, err
	}
	return scanDirEntries(rows)
}

func (s *Store) CreateNode(parentIno int64, name string, kind InodeKind, mode uint32, state InodeState, size int64, mtimeNS int64, target string, localPath string) (*Inode, error) {
	return s.CreateNodeEx(parentIno, name, kind, mode, state, size, mtimeNS, target, localPath, false)
}

func (s *Store) CreateNodeEx(parentIno int64, name string, kind InodeKind, mode uint32, state InodeState, size int64, mtimeNS int64, target string, localPath string, evictOnSync bool) (*Inode, error) {
	if name == "" || name == "." || name == ".." || strings.ContainsRune(name, '/') {
		return nil, fmt.Errorf("invalid name %q", name)
	}
	now := time.Now().UnixNano()
	if mtimeNS == 0 {
		mtimeNS = now
	}
	tx, err := s.wdb.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	var pKind InodeKind
	if err := tx.QueryRow(`SELECT kind FROM inodes WHERE ino = ?`, parentIno).Scan(&pKind); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	if pKind != KindDir {
		return nil, ErrNotDir
	}
	var existing int64
	if err := tx.QueryRow(`SELECT child_ino FROM dents WHERE parent_ino = ? AND name = ?`, parentIno, name).Scan(&existing); err == nil {
		return nil, ErrExists
	}

	dirtyGen := int64(0)
	if state == StateLocalDirty {
		dirtyGen = 1
	}
	evictInt := 0
	if evictOnSync {
		evictInt = 1
	}
	objID := newObjID()
	res, err := tx.Exec(`INSERT INTO inodes (kind, mode, size, mtime_ns, ctime_ns, state, evict_on_sync, target, local_path, dirty_gen, closed_at_ns, obj_id)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		kind, mode, size, mtimeNS, now, state, evictInt, target, localPath, dirtyGen, now, objID)
	if err != nil {
		return nil, err
	}
	ino, err := res.LastInsertId()
	if err != nil {
		return nil, err
	}
	if _, err := tx.Exec(`INSERT INTO dents (parent_ino, name, child_ino) VALUES (?, ?, ?)`, parentIno, name, ino); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(`UPDATE inodes SET mtime_ns = ?, ctime_ns = ? WHERE ino = ?`, now, now, parentIno); err != nil {
		return nil, err
	}
	node := Inode{
		Ino:         ino,
		Kind:        kind,
		Mode:        mode,
		Size:        size,
		MtimeNS:     mtimeNS,
		CtimeNS:     now,
		State:       state,
		EvictOnSync: evictOnSync,
		Target:      target,
		LocalPath:   localPath,
		DirtyGen:    dirtyGen,
		ClosedAtNS:  now,
		ObjID:       objID,
	}
	if s.oplogEnabled.Load() && !(kind == KindFile && (state == StateLocalDirty || state == StateLocalOnly)) {
		if err := s.appendOplogTx(tx, opCreateNode, opCreateNodePayload{
			Inode:         toOplogInode(node),
			ParentIno:     parentIno,
			Name:          name,
			ParentMtimeNS: now,
			ParentCtimeNS: now,
		}); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &node, nil
}

// BatchCreateOffloadNodes inserts a batch of file/symlink nodes in a single SQLite write
// transaction using prepared statements. Dirty files are inserted contiguously first so their
// assigned autoincrement inodes coalesce into a single exclusive [Min, Max] range per batch.
func (s *Store) BatchCreateOffloadNodes(specs []OffloadNodeSpec) ([]OffloadCreatedNode, error) {
	if len(specs) == 0 {
		return nil, nil
	}
	now := time.Now().UnixNano()
	tx, err := s.wdb.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	// Partition dirty files first so dirty inodes within the transaction are strictly contiguous,
	// and sort each partition by (ParentIno, Name) for sequential B-tree inserts into dents.
	var dirtySpecs, otherSpecs []OffloadNodeSpec
	for _, sp := range specs {
		if sp.State == StateLocalDirty {
			dirtySpecs = append(dirtySpecs, sp)
		} else {
			otherSpecs = append(otherSpecs, sp)
		}
	}
	sortSpecs := func(s []OffloadNodeSpec) {
		sort.Slice(s, func(i, j int) bool {
			if s[i].ParentIno != s[j].ParentIno {
				return s[i].ParentIno < s[j].ParentIno
			}
			return s[i].Name < s[j].Name
		})
	}
	sortSpecs(dirtySpecs)
	sortSpecs(otherSpecs)
	ordered := make([]OffloadNodeSpec, 0, len(specs))
	ordered = append(ordered, dirtySpecs...)
	ordered = append(ordered, otherSpecs...)

	verifiedParents := make(map[int64]bool)
	for _, sp := range ordered {
		if sp.Name == "" || sp.Name == "." || sp.Name == ".." || strings.ContainsRune(sp.Name, '/') {
			return nil, fmt.Errorf("invalid name %q", sp.Name)
		}
		if verifiedParents[sp.ParentIno] {
			continue
		}
		var pKind InodeKind
		if err := tx.QueryRow(`SELECT kind FROM inodes WHERE ino = ?`, sp.ParentIno).Scan(&pKind); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return nil, ErrNotFound
			}
			return nil, err
		}
		if pKind != KindDir {
			return nil, ErrNotDir
		}
		verifiedParents[sp.ParentIno] = true
	}

	insIno, err := tx.Prepare(`INSERT INTO inodes (kind, mode, size, mtime_ns, ctime_ns, state, evict_on_sync, target, local_path, dirty_gen, closed_at_ns, obj_id)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return nil, err
	}
	defer insIno.Close()

	insDent, err := tx.Prepare(`INSERT INTO dents (parent_ino, name, child_ino) VALUES (?, ?, ?)`)
	if err != nil {
		return nil, err
	}
	defer insDent.Close()

	oplogOn := s.oplogEnabled.Load()
	var durableItems []opBatchNodeItem
	durableParents := make(map[int64]bool)

	out := make([]OffloadCreatedNode, 0, len(ordered))
	for _, sp := range ordered {
		mtimeNS := sp.MtimeNS
		if mtimeNS == 0 {
			mtimeNS = now
		}
		dirtyGen := int64(0)
		if sp.State == StateLocalDirty {
			dirtyGen = 1
		}
		evictInt := 0
		if sp.EvictOnSync {
			evictInt = 1
		}
		objID := newObjID()
		res, err := insIno.Exec(sp.Kind, sp.Mode, sp.Size, mtimeNS, now, sp.State, evictInt, sp.Target, sp.LocalPath, dirtyGen, now, objID)
		if err != nil {
			return nil, err
		}
		ino, err := res.LastInsertId()
		if err != nil {
			return nil, err
		}
		if _, err := insDent.Exec(sp.ParentIno, sp.Name, ino); err != nil {
			return nil, err
		}
		if oplogOn && !(sp.Kind == KindFile && (sp.State == StateLocalDirty || sp.State == StateLocalOnly)) {
			durableItems = append(durableItems, opBatchNodeItem{
				Inode: toOplogInode(Inode{
					Ino:         ino,
					Kind:        sp.Kind,
					Mode:        sp.Mode,
					Size:        sp.Size,
					MtimeNS:     mtimeNS,
					CtimeNS:     now,
					State:       sp.State,
					EvictOnSync: sp.EvictOnSync,
					Target:      sp.Target,
					LocalPath:   sp.LocalPath,
					DirtyGen:    dirtyGen,
					ClosedAtNS:  now,
					ObjID:       objID,
				}),
				ParentIno: sp.ParentIno,
				Name:      sp.Name,
			})
			durableParents[sp.ParentIno] = true
		}
		out = append(out, OffloadCreatedNode{Ino: ino, State: sp.State, Size: sp.Size})
	}

	updParent, err := tx.Prepare(`UPDATE inodes SET mtime_ns = ?, ctime_ns = ? WHERE ino = ?`)
	if err != nil {
		return nil, err
	}
	defer updParent.Close()
	for pIno := range verifiedParents {
		if _, err := updParent.Exec(now, now, pIno); err != nil {
			return nil, err
		}
	}

	if len(durableItems) > 0 {
		parentTimes := make([]opInodeTime, 0, len(durableParents))
		for pIno := range durableParents {
			parentTimes = append(parentTimes, opInodeTime{Ino: pIno, MtimeNS: now, CtimeNS: now})
		}
		sort.Slice(parentTimes, func(i, j int) bool { return parentTimes[i].Ino < parentTimes[j].Ino })
		if err := s.appendOplogTx(tx, opBatchCreateNodes, opBatchCreateNodesPayload{
			Nodes:       durableItems,
			ParentTimes: parentTimes,
		}); err != nil {
			return nil, err
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return out, nil
}

// BatchImportCloudNodes atomically imports a batch of packs, blobs, CLOUD_ONLY files/symlinks,
// and their extents in a single SQLite transaction (used by zero-reupload backup import).
func (s *Store) BatchImportCloudNodes(packs []Pack, blobs []Blob, nodes []ImportedNodeSpec, overwrite bool) (importedFiles, importedSymlinks int, err error) {
	if len(packs) == 0 && len(blobs) == 0 && len(nodes) == 0 {
		return 0, 0, nil
	}
	now := time.Now().UnixNano()
	tx, err := s.wdb.Begin()
	if err != nil {
		return 0, 0, err
	}
	defer tx.Rollback()

	if len(packs) > 0 {
		insPack, err := tx.Prepare(`INSERT OR IGNORE INTO packs (pack_id, remote_id, size, blob_count, created_ns) VALUES (?, ?, ?, ?, ?)`)
		if err != nil {
			return 0, 0, err
		}
		for _, p := range packs {
			created := p.CreatedNS
			if created == 0 {
				created = now
			}
			if _, err := insPack.Exec(p.PackID, p.RemoteID, p.Size, p.BlobCount, created); err != nil {
				_ = insPack.Close()
				return 0, 0, fmt.Errorf("import pack %s: %w", p.PackID, err)
			}
		}
		_ = insPack.Close()
	}

	if len(blobs) > 0 {
		insBlob, err := tx.Prepare(`INSERT OR IGNORE INTO blobs (hash, pack_id, pack_offset, enc_len, raw_len, flags) VALUES (?, ?, ?, ?, ?, ?)`)
		if err != nil {
			return 0, 0, err
		}
		for _, b := range blobs {
			if _, err := insBlob.Exec(b.Hash, b.PackID, b.PackOffset, b.EncLen, b.RawLen, b.Flags); err != nil {
				_ = insBlob.Close()
				return 0, 0, fmt.Errorf("import blob %s: %w", b.Hash, err)
			}
		}
		_ = insBlob.Close()
	}

	if len(nodes) > 0 {
		// Sort by (ParentIno, Name) for sequential B-tree inserts into dents.
		ordered := make([]ImportedNodeSpec, len(nodes))
		copy(ordered, nodes)
		sort.Slice(ordered, func(i, j int) bool {
			if ordered[i].ParentIno != ordered[j].ParentIno {
				return ordered[i].ParentIno < ordered[j].ParentIno
			}
			return ordered[i].Name < ordered[j].Name
		})

		lookupDent, err := tx.Prepare(`SELECT d.child_ino, i.kind FROM dents d JOIN inodes i ON d.child_ino = i.ino WHERE d.parent_ino = ? AND d.name = ?`)
		if err != nil {
			return 0, 0, err
		}
		defer lookupDent.Close()

		insIno, err := tx.Prepare(`INSERT INTO inodes (kind, mode, size, mtime_ns, ctime_ns, state, evict_on_sync, target, local_path, dirty_gen, closed_at_ns, obj_id)
			VALUES (?, ?, ?, ?, ?, ?, 0, ?, '', 0, ?, ?)`)
		if err != nil {
			return 0, 0, err
		}
		defer insIno.Close()

		updIno, err := tx.Prepare(`UPDATE inodes SET mode = ?, size = ?, mtime_ns = ?, ctime_ns = ?, state = ?, target = ?, local_path = '', dirty_gen = 0, closed_at_ns = ?, head_rev = '', base_rev = '' WHERE ino = ?`)
		if err != nil {
			return 0, 0, err
		}
		defer updIno.Close()

		insDent, err := tx.Prepare(`INSERT INTO dents (parent_ino, name, child_ino) VALUES (?, ?, ?)`)
		if err != nil {
			return 0, 0, err
		}
		defer insDent.Close()

		delExt, err := tx.Prepare(`DELETE FROM extents WHERE ino = ?`)
		if err != nil {
			return 0, 0, err
		}
		defer delExt.Close()

		insExtStmt, err := tx.Prepare(`INSERT INTO extents (ino, file_offset, length, blob_hash, blob_offset) VALUES (?, ?, ?, ?, ?)`)
		if err != nil {
			return 0, 0, err
		}
		defer insExtStmt.Close()
		markBlob, err := tx.Prepare(`UPDATE blobs SET flags = flags | ? WHERE hash = ? AND raw_len <> ?`)
		if err != nil {
			return 0, 0, err
		}
		defer markBlob.Close()
		marked := make(map[string]bool)
		insertExtent := func(ino int64, ex Extent) error {
			if _, err := insExtStmt.Exec(ino, ex.FileOffset, ex.Length, ex.BlobHash, ex.BlobOffset); err != nil || marked[ex.BlobHash] {
				return err
			}
			res, err := markBlob.Exec(blobPartlyUsed, ex.BlobHash, ex.Length)
			if err != nil {
				return err
			}
			if n, _ := res.RowsAffected(); n > 0 {
				marked[ex.BlobHash] = true
			}
			return nil
		}

		for _, sp := range ordered {
			if sp.Name == "" || sp.Name == "." || sp.Name == ".." || strings.ContainsRune(sp.Name, '/') {
				return 0, 0, fmt.Errorf("invalid imported name %q", sp.Name)
			}
			mtimeNS := sp.MtimeNS
			if mtimeNS == 0 {
				mtimeNS = now
			}
			state := StateCloudOnly
			mode := sp.Mode & 0o7777
			if sp.Kind == KindSymlink {
				state = StateCachedClean
				mode = 0o777
			} else if mode == 0 {
				mode = 0o644
			}

			var existingIno int64
			var existingKind InodeKind
			lerr := lookupDent.QueryRow(sp.ParentIno, sp.Name).Scan(&existingIno, &existingKind)
			if lerr == nil {
				if !overwrite {
					return 0, 0, fmt.Errorf("path %q already exists under parent %d (use --overwrite to update): %w", sp.Name, sp.ParentIno, ErrExists)
				}
				if existingKind != sp.Kind {
					return 0, 0, fmt.Errorf("cannot overwrite %q: existing kind %d != imported kind %d", sp.Name, existingKind, sp.Kind)
				}
				if _, err := updIno.Exec(mode, sp.Size, mtimeNS, now, state, sp.Target, now, existingIno); err != nil {
					return 0, 0, err
				}
				if _, err := delExt.Exec(existingIno); err != nil {
					return 0, 0, err
				}
				for _, ex := range sp.Extents {
					if err := insertExtent(existingIno, ex); err != nil {
						return 0, 0, fmt.Errorf("import extent for %s: %w", sp.Name, err)
					}
				}
			} else if errors.Is(lerr, sql.ErrNoRows) {
				res, err := insIno.Exec(sp.Kind, mode, sp.Size, mtimeNS, now, state, sp.Target, now, newObjID())
				if err != nil {
					return 0, 0, err
				}
				ino, err := res.LastInsertId()
				if err != nil {
					return 0, 0, err
				}
				if _, err := insDent.Exec(sp.ParentIno, sp.Name, ino); err != nil {
					return 0, 0, err
				}
				for _, ex := range sp.Extents {
					if err := insertExtent(ino, ex); err != nil {
						return 0, 0, fmt.Errorf("import extent for %s: %w", sp.Name, err)
					}
				}
			} else {
				return 0, 0, lerr
			}

			if sp.Kind == KindSymlink {
				importedSymlinks++
			} else {
				importedFiles++
			}
		}
	}

	if err := s.markForceBaseTx(tx); err != nil {
		return 0, 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, 0, err
	}
	return importedFiles, importedSymlinks, nil
}

// FinalizeImportedPacks reconciles pack blob_count and exact pack size across imported packs
// so GC LiveRatio analysis is accurate immediately after zero-reupload backup import.
func (s *Store) FinalizeImportedPacks(knownSizes map[string]int64) error {
	tx, err := s.wdb.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if _, err := tx.Exec(`
		UPDATE packs
		SET
			blob_count = COALESCE((SELECT COUNT(*) FROM blobs b WHERE b.pack_id = packs.pack_id), 0),
			size = MAX(size, COALESCE((SELECT MAX(b.pack_offset + b.enc_len) FROM blobs b WHERE b.pack_id = packs.pack_id), 0))`); err != nil {
		return err
	}
	if len(knownSizes) > 0 {
		upd, err := tx.Prepare(`UPDATE packs SET size = ? WHERE pack_id = ? AND ? > size`)
		if err != nil {
			return err
		}
		for pid, sz := range knownSizes {
			if sz > 0 {
				if _, err := upd.Exec(sz, pid, sz); err != nil {
					_ = upd.Close()
					return err
				}
			}
		}
		_ = upd.Close()
	}
	if err := s.markForceBaseTx(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) CreateFile(parentIno int64, name string, mode uint32) (*Inode, error) {
	return s.CreateNode(parentIno, name, KindFile, mode, StateLocalDirty, 0, 0, "", "")
}

func (s *Store) Mkdir(parentIno int64, name string, mode uint32) (*Inode, error) {
	return s.CreateNode(parentIno, name, KindDir, mode, StateCachedClean, 0, 0, "", "")
}

func (s *Store) MkdirAll(relPath string, mode uint32) (*Inode, error) {
	clean := path.Clean("/" + relPath)
	if clean == "/" {
		return s.GetInode(1)
	}
	parts := strings.Split(strings.TrimPrefix(clean, "/"), "/")
	cur := int64(1)
	var node *Inode
	for _, p := range parts {
		if p == "" {
			continue
		}
		n, err := s.Lookup(cur, p)
		if errors.Is(err, ErrNotFound) {
			n, err = s.Mkdir(cur, p, mode)
			if errors.Is(err, ErrExists) {
				n, err = s.Lookup(cur, p)
			}
		}
		if err != nil {
			return nil, err
		}
		if n.Kind != KindDir {
			return nil, ErrNotDir
		}
		cur = n.Ino
		node = n
	}
	return node, nil
}

func (s *Store) Symlink(parentIno int64, name string, target string) (*Inode, error) {
	return s.CreateNode(parentIno, name, KindSymlink, 0o777, StateCachedClean, int64(len(target)), 0, target, "")
}

func (s *Store) MarkDirty(ino int64, size int64, mtimeNS int64, localPath string) (int64, error) {
	now := time.Now().UnixNano()
	if mtimeNS == 0 {
		mtimeNS = now
	}
	tx, err := s.wdb.Begin()
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	if localPath != "" {
		_, err = tx.Exec(`UPDATE inodes SET size = ?, mtime_ns = ?, ctime_ns = ?, base_rev = CASE WHEN state != ? AND base_rev = '' THEN head_rev ELSE base_rev END, state = ?, local_path = ?, dirty_gen = dirty_gen + 1 WHERE ino = ?`,
			size, mtimeNS, now, StateLocalDirty, StateLocalDirty, localPath, ino)
	} else {
		_, err = tx.Exec(`UPDATE inodes SET size = ?, mtime_ns = ?, ctime_ns = ?, base_rev = CASE WHEN state != ? AND base_rev = '' THEN head_rev ELSE base_rev END, state = ?, dirty_gen = dirty_gen + 1 WHERE ino = ?`,
			size, mtimeNS, now, StateLocalDirty, StateLocalDirty, ino)
	}
	if err != nil {
		return 0, err
	}
	var gen int64
	if err := tx.QueryRow(`SELECT dirty_gen FROM inodes WHERE ino = ?`, ino).Scan(&gen); err != nil {
		return 0, err
	}
	return gen, tx.Commit()
}

// BumpDirtyGenIfDirty atomically increments dirty_gen iff the inode is currently StateLocalDirty.
// Returns true if bumped, guaranteeing any in-flight CommitPack with an older ExpectedGen will
// fail its CAS check and will not delete the staging file out from under a concurrent writer.
func (s *Store) BumpDirtyGenIfDirty(ino int64) (bool, error) {
	res, err := s.wdb.Exec(`UPDATE inodes SET dirty_gen = dirty_gen + 1 WHERE ino = ? AND state = ?`, ino, StateLocalDirty)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

func (s *Store) MarkClosed(ino int64) error {
	now := time.Now().UnixNano()
	_, err := s.wdb.Exec(`UPDATE inodes SET closed_at_ns = ? WHERE ino = ?`, now, ino)
	return err
}

func (s *Store) SetAttr(ino int64, mode *uint32, mtimeNS *int64) error {
	if mode == nil && mtimeNS == nil {
		return nil
	}
	now := time.Now().UnixNano()
	if !s.oplogEnabled.Load() {
		if mode != nil && mtimeNS != nil {
			_, err := s.wdb.Exec(`UPDATE inodes SET mode = ?, mtime_ns = ?, ctime_ns = ? WHERE ino = ?`, *mode, *mtimeNS, now, ino)
			return err
		}
		if mode != nil {
			_, err := s.wdb.Exec(`UPDATE inodes SET mode = ?, ctime_ns = ? WHERE ino = ?`, *mode, now, ino)
			return err
		}
		_, err := s.wdb.Exec(`UPDATE inodes SET mtime_ns = ?, ctime_ns = ? WHERE ino = ?`, *mtimeNS, now, ino)
		return err
	}
	tx, err := s.wdb.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	durable, err := s.isDurableInoTx(tx, ino)
	if err != nil {
		return err
	}
	if mode != nil && mtimeNS != nil {
		_, err = tx.Exec(`UPDATE inodes SET mode = ?, mtime_ns = ?, ctime_ns = ? WHERE ino = ?`, *mode, *mtimeNS, now, ino)
	} else if mode != nil {
		_, err = tx.Exec(`UPDATE inodes SET mode = ?, ctime_ns = ? WHERE ino = ?`, *mode, now, ino)
	} else {
		_, err = tx.Exec(`UPDATE inodes SET mtime_ns = ?, ctime_ns = ? WHERE ino = ?`, *mtimeNS, now, ino)
	}
	if err != nil {
		return err
	}
	if durable {
		if err := s.appendOplogTx(tx, opSetAttr, opSetAttrPayload{
			Ino:     ino,
			Mode:    mode,
			MtimeNS: mtimeNS,
			CtimeNS: now,
		}); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) SetState(ino int64, state InodeState) error {
	_, err := s.wdb.Exec(`UPDATE inodes SET state = ? WHERE ino = ?`, state, ino)
	return err
}

// CompareAndSetState atomically transitions an inode's state iff its current state equals expected.
// Prevents concurrent Evict (CachedClean -> CloudOnly) or Pin hydrate (CloudOnly -> CachedClean)
// from ever clobbering a concurrent writer's StateLocalDirty transition.
func (s *Store) CompareAndSetState(ino int64, expected InodeState, next InodeState) (bool, error) {
	res, err := s.wdb.Exec(`UPDATE inodes SET state = ? WHERE ino = ? AND state = ?`, next, ino, expected)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

func (s *Store) SetPinned(ino int64, pinned bool) error {
	p := 0
	if pinned {
		p = 1
	}
	if !s.oplogEnabled.Load() {
		_, err := s.wdb.Exec(`UPDATE inodes SET pinned = ? WHERE ino = ?`, p, ino)
		return err
	}
	tx, err := s.wdb.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	durable, err := s.isDurableInoTx(tx, ino)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(`UPDATE inodes SET pinned = ? WHERE ino = ?`, p, ino); err != nil {
		return err
	}
	if durable {
		if err := s.appendOplogTx(tx, opSetPinned, opSetPinnedPayload{Ino: ino, Pinned: pinned}); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) Unlink(parentIno int64, name string) (int64, error) {
	info, err := s.UnlinkWithInfo(parentIno, name)
	return info.Ino, err
}

// Link creates a POSIX hard link named (parentIno, name) pointing to existing non-directory targetIno.
// Returns ErrExists if (parentIno, name) already exists (atomic no-overwrite publish semantics).
func (s *Store) Link(parentIno int64, name string, targetIno int64) (*Inode, error) {
	if name == "" || name == "." || name == ".." || strings.ContainsRune(name, '/') {
		return nil, fmt.Errorf("invalid name %q", name)
	}
	tx, err := s.wdb.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	var pKind InodeKind
	if err := tx.QueryRow(`SELECT kind FROM inodes WHERE ino = ?`, parentIno).Scan(&pKind); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	if pKind != KindDir {
		return nil, ErrNotDir
	}

	node, err := scanInode(tx.QueryRow(`SELECT `+inodeCols+` FROM inodes WHERE ino = ?`, targetIno))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if node.Kind == KindDir {
		return nil, ErrIsDir
	}

	var existing int64
	if err := tx.QueryRow(`SELECT child_ino FROM dents WHERE parent_ino = ? AND name = ?`, parentIno, name).Scan(&existing); err == nil {
		return nil, ErrExists
	} else if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}

	if _, err := tx.Exec(`INSERT INTO dents (parent_ino, name, child_ino) VALUES (?, ?, ?)`, parentIno, name, targetIno); err != nil {
		return nil, err
	}
	now := time.Now().UnixNano()
	_, _ = tx.Exec(`UPDATE inodes SET ctime_ns = ? WHERE ino = ?`, now, targetIno)
	_, _ = tx.Exec(`UPDATE inodes SET mtime_ns = ?, ctime_ns = ? WHERE ino = ?`, now, now, parentIno)
	node.CtimeNS = now
	_ = tx.QueryRow(`SELECT COUNT(*) FROM dents WHERE child_ino = ?`, targetIno).Scan(&node.Nlink)
	if node.Nlink < 1 {
		node.Nlink = 1
	}
	if s.oplogEnabled.Load() && s.isDurableNodeTx(tx, node.Ino, node.Kind, node.State) {
		if err := s.appendOplogTx(tx, opLink, opLinkPayload{
			ParentIno:     parentIno,
			Name:          name,
			ChildIno:      targetIno,
			ChildCtimeNS:  now,
			ParentMtimeNS: now,
			ParentCtimeNS: now,
		}); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &node, nil
}

func (s *Store) UnlinkWithInfo(parentIno int64, name string) (RemovedInode, error) {
	tx, err := s.wdb.Begin()
	if err != nil {
		return RemovedInode{}, err
	}
	defer tx.Rollback()
	var rem RemovedInode
	var kind InodeKind
	err = tx.QueryRow(`SELECT d.child_ino, i.kind, i.state, i.local_path, i.obj_id, i.merged_objs, i.conflict_rev, i.conflict_kind FROM dents d JOIN inodes i ON d.child_ino=i.ino WHERE d.parent_ino=? AND d.name=?`,
		parentIno, name).Scan(&rem.Ino, &kind, &rem.State, &rem.LocalPath, &rem.ObjID, &rem.MergedObjs, &rem.ConflictRev, &rem.ConflictKind)
	if errors.Is(err, sql.ErrNoRows) {
		return RemovedInode{}, ErrNotFound
	}
	if err != nil {
		return RemovedInode{}, err
	}
	if kind == KindDir {
		return RemovedInode{}, ErrIsDir
	}
	// Check durability BEFORE deleting the inode (which cascades extents).
	durable := s.oplogEnabled.Load() && s.isDurableNodeTx(tx, rem.Ino, kind, rem.State)
	if _, err := tx.Exec(`DELETE FROM dents WHERE parent_ino = ? AND name = ?`, parentIno, name); err != nil {
		return RemovedInode{}, err
	}
	now := time.Now().UnixNano()
	var remLinks int
	if err := tx.QueryRow(`SELECT COUNT(*) FROM dents WHERE child_ino = ?`, rem.Ino).Scan(&remLinks); err != nil {
		return RemovedInode{}, err
	}
	if remLinks > 0 {
		rem.StillLinked = true
		_, _ = tx.Exec(`UPDATE inodes SET ctime_ns = ? WHERE ino = ?`, now, rem.Ino)
	} else {
		if _, err := tx.Exec(`DELETE FROM inodes WHERE ino = ?`, rem.Ino); err != nil {
			return RemovedInode{}, err
		}
		if durable {
			_, _ = tx.Exec(`DELETE FROM meta_oplog_cloud_inos WHERE ino = ?`, rem.Ino)
		}
	}
	_, _ = tx.Exec(`UPDATE inodes SET mtime_ns = ?, ctime_ns = ? WHERE ino = ?`, now, now, parentIno)
	if durable {
		if err := s.appendOplogTx(tx, opUnlink, opUnlinkPayload{
			ParentIno:     parentIno,
			Name:          name,
			ChildIno:      rem.Ino,
			DeleteInode:   !rem.StillLinked,
			ChildCtimeNS:  now,
			ParentMtimeNS: now,
			ParentCtimeNS: now,
		}); err != nil {
			return RemovedInode{}, err
		}
	}
	return rem, tx.Commit()
}

func (s *Store) Rmdir(parentIno int64, name string) error {
	tx, err := s.wdb.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var child int64
	var kind InodeKind
	err = tx.QueryRow(`SELECT d.child_ino, i.kind FROM dents d JOIN inodes i ON d.child_ino=i.ino WHERE d.parent_ino=? AND d.name=?`,
		parentIno, name).Scan(&child, &kind)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if kind != KindDir {
		return ErrNotDir
	}
	var cnt int
	if err := tx.QueryRow(`SELECT COUNT(*) FROM dents WHERE parent_ino = ?`, child).Scan(&cnt); err != nil {
		return err
	}
	if cnt > 0 {
		return ErrNotEmpty
	}
	if _, err := tx.Exec(`DELETE FROM dents WHERE parent_ino = ? AND name = ?`, parentIno, name); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM inodes WHERE ino = ?`, child); err != nil {
		return err
	}
	now := time.Now().UnixNano()
	_, _ = tx.Exec(`UPDATE inodes SET mtime_ns = ?, ctime_ns = ? WHERE ino = ?`, now, now, parentIno)
	if err := s.appendOplogTx(tx, opRmdir, opRmdirPayload{
		ParentIno:     parentIno,
		Name:          name,
		ChildIno:      child,
		ParentMtimeNS: now,
		ParentCtimeNS: now,
	}); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) Rename(oldParent int64, oldName string, newParent int64, newName string) (replacedIno int64, err error) {
	rem, err := s.RenameWithInfo(oldParent, oldName, newParent, newName)
	return rem.Ino, err
}

func (s *Store) RenameWithInfo(oldParent int64, oldName string, newParent int64, newName string) (replaced RemovedInode, err error) {
	return s.RenameWithOptions(oldParent, oldName, newParent, newName, false)
}

func (s *Store) RenameWithOptions(oldParent int64, oldName string, newParent int64, newName string, noReplace bool) (replaced RemovedInode, err error) {
	tx, err := s.wdb.Begin()
	if err != nil {
		return RemovedInode{}, err
	}
	defer tx.Rollback()
	var child int64
	var kind InodeKind
	var srcState InodeState
	err = tx.QueryRow(`SELECT d.child_ino, i.kind, i.state FROM dents d JOIN inodes i ON d.child_ino=i.ino WHERE d.parent_ino=? AND d.name=?`,
		oldParent, oldName).Scan(&child, &kind, &srcState)
	if errors.Is(err, sql.ErrNoRows) {
		return RemovedInode{}, ErrNotFound
	}
	if err != nil {
		return RemovedInode{}, err
	}
	oplogOn := s.oplogEnabled.Load()
	srcDurable := oplogOn && s.isDurableNodeTx(tx, child, kind, srcState)

	// Check destination
	var dst RemovedInode
	var dstKind InodeKind
	var dstDurable bool
	err = tx.QueryRow(`SELECT d.child_ino, i.kind, i.state, i.local_path, i.obj_id, i.merged_objs, i.conflict_rev, i.conflict_kind FROM dents d JOIN inodes i ON d.child_ino=i.ino WHERE d.parent_ino=? AND d.name=?`,
		newParent, newName).Scan(&dst.Ino, &dstKind, &dst.State, &dst.LocalPath, &dst.ObjID, &dst.MergedObjs, &dst.ConflictRev, &dst.ConflictKind)
	if err == nil {
		if noReplace {
			return RemovedInode{}, ErrExists
		}
		if dst.Ino == child {
			return RemovedInode{}, nil
		}
		if dstKind == KindDir {
			var cnt int
			_ = tx.QueryRow(`SELECT COUNT(*) FROM dents WHERE parent_ino = ?`, dst.Ino).Scan(&cnt)
			if cnt > 0 {
				return RemovedInode{}, ErrNotEmpty
			}
		}
		// Check destination durability BEFORE deleting dst.Ino (which cascades extents).
		dstDurable = oplogOn && s.isDurableNodeTx(tx, dst.Ino, dstKind, dst.State)
		if _, err := tx.Exec(`DELETE FROM dents WHERE parent_ino = ? AND name = ?`, newParent, newName); err != nil {
			return RemovedInode{}, err
		}
		var remLinks int
		if dstKind != KindDir {
			_ = tx.QueryRow(`SELECT COUNT(*) FROM dents WHERE child_ino = ?`, dst.Ino).Scan(&remLinks)
		}
		if remLinks > 0 {
			dst.StillLinked = true
		} else {
			if _, err := tx.Exec(`DELETE FROM inodes WHERE ino = ?`, dst.Ino); err != nil {
				return RemovedInode{}, err
			}
			if dstDurable {
				_, _ = tx.Exec(`DELETE FROM meta_oplog_cloud_inos WHERE ino = ?`, dst.Ino)
			}
		}
		replaced = dst
	} else if !errors.Is(err, sql.ErrNoRows) {
		return RemovedInode{}, err
	}

	if _, err := tx.Exec(`UPDATE dents SET parent_ino = ?, name = ? WHERE parent_ino = ? AND name = ?`,
		newParent, newName, oldParent, oldName); err != nil {
		return RemovedInode{}, err
	}
	now := time.Now().UnixNano()
	_, _ = tx.Exec(`UPDATE inodes SET mtime_ns = ?, ctime_ns = ? WHERE ino IN (?, ?)`, now, now, oldParent, newParent)
	if srcDurable {
		repIno := int64(0)
		delRep := false
		if dstDurable {
			repIno = dst.Ino
			delRep = !dst.StillLinked
		}
		if err := s.appendOplogTx(tx, opRename, opRenamePayload{
			OldParent:      oldParent,
			OldName:        oldName,
			NewParent:      newParent,
			NewName:        newName,
			ChildIno:       child,
			ReplacedIno:    repIno,
			DeleteReplaced: delRep,
			NowNS:          now,
		}); err != nil {
			return RemovedInode{}, err
		}
	} else if dstDurable {
		if err := s.appendOplogTx(tx, opUnlink, opUnlinkPayload{
			ParentIno:     newParent,
			Name:          newName,
			ChildIno:      dst.Ino,
			DeleteInode:   !dst.StillLinked,
			ParentMtimeNS: now,
			ParentCtimeNS: now,
		}); err != nil {
			return RemovedInode{}, err
		}
	}
	return replaced, tx.Commit()
}

func (s *Store) GetBlob(hash string) (*Blob, error) {
	var b Blob
	err := s.rdb.QueryRow(`
		SELECT b.hash, b.pack_id, p.remote_id, b.pack_offset, b.enc_len, b.raw_len, b.flags & 0x7f, b.flags & 0x80 <> 0
		FROM blobs b JOIN packs p ON b.pack_id = p.pack_id
		WHERE b.hash = ?`, hash).Scan(&b.Hash, &b.PackID, &b.RemoteID, &b.PackOffset, &b.EncLen, &b.RawLen, &b.Flags, &b.PartlyUsed)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &b, nil
}

func (s *Store) GetPackBlobs(packID string) ([]Blob, string, error) {
	var remoteID string
	err := s.rdb.QueryRow(`SELECT remote_id FROM packs WHERE pack_id = ?`, packID).Scan(&remoteID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, "", ErrNotFound
	}
	if err != nil {
		return nil, "", err
	}
	rows, err := s.rdb.Query(`
		SELECT hash, pack_id, pack_offset, enc_len, raw_len, flags & 0x7f, flags & 0x80 <> 0
		FROM blobs WHERE pack_id = ? ORDER BY pack_offset`, packID)
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()
	var out []Blob
	for rows.Next() {
		var b Blob
		if err := rows.Scan(&b.Hash, &b.PackID, &b.PackOffset, &b.EncLen, &b.RawLen, &b.Flags, &b.PartlyUsed); err != nil {
			return nil, "", err
		}
		b.RemoteID = remoteID
		out = append(out, b)
	}
	return out, remoteID, rows.Err()
}

// SmallFileBlobs returns the blobs of the files in a directory, or in the tree below it, that have at most
// maxSize bytes, in the order in which they were uploaded. If there are more than maxEntries, it returns none:
// it would take too long.
func (s *Store) SmallFileBlobs(dirIno int64, tree bool, maxSize int64, maxEntries int) ([]Blob, error) {
	from := `WITH entries(ino) AS (SELECT child_ino FROM dents WHERE parent_ino = ?) `
	if tree {
		from = `
			WITH RECURSIVE entries(ino) AS (
				SELECT child_ino FROM dents WHERE parent_ino = ?
				UNION
				SELECT d.child_ino FROM dents d JOIN entries t ON d.parent_ino = t.ino
			) `
	}
	var n int
	if err := s.rdb.QueryRow(from+`SELECT COUNT(*) FROM (SELECT 1 FROM entries LIMIT ?)`, dirIno, maxEntries+1).Scan(&n); err != nil || n > maxEntries {
		return nil, err
	}
	rows, err := s.rdb.Query(from+`
		SELECT DISTINCT b.hash, b.pack_id, p.remote_id, b.pack_offset, b.enc_len, b.raw_len, b.flags & 0x7f, b.flags & 0x80 <> 0
		FROM entries d
		JOIN inodes i ON i.ino = d.ino
		JOIN extents e ON e.ino = i.ino
		JOIN blobs b ON b.hash = e.blob_hash
		JOIN packs p ON p.pack_id = b.pack_id
		WHERE i.kind = ? AND i.size <= ?
		ORDER BY p.created_ns, b.pack_id, b.pack_offset`, dirIno, int(KindFile), maxSize)
	return scanBlobs(rows, err)
}

// SubtreeBlobs returns the blobs of all files that are in the vault, in a directory and below it, or of one
// file, and how many files that are.
func (s *Store) SubtreeBlobs(rootIno int64) (blobs []Blob, files int, err error) {
	const tree = `
		WITH RECURSIVE tree(ino) AS (
			SELECT ?
			UNION
			SELECT d.child_ino FROM dents d JOIN tree t ON d.parent_ino = t.ino
		) `
	clean := []any{rootIno, int(KindFile), int(StateCachedClean), int(StateCloudOnly)}
	if err := s.rdb.QueryRow(tree+`SELECT COUNT(*) FROM tree t JOIN inodes i ON i.ino = t.ino WHERE i.kind = ? AND i.state IN (?, ?)`, clean...).Scan(&files); err != nil {
		return nil, 0, err
	}
	rows, err := s.rdb.Query(tree+`
		SELECT DISTINCT b.hash, b.pack_id, p.remote_id, b.pack_offset, b.enc_len, b.raw_len, b.flags & 0x7f, b.flags & 0x80 <> 0
		FROM tree t
		JOIN inodes i ON i.ino = t.ino
		JOIN extents e ON e.ino = i.ino
		JOIN blobs b ON b.hash = e.blob_hash
		JOIN packs p ON p.pack_id = b.pack_id
		WHERE i.kind = ? AND i.state IN (?, ?)`, clean...)
	blobs, err = scanBlobs(rows, err)
	return blobs, files, err
}

func scanBlobs(rows *sql.Rows, err error) ([]Blob, error) {
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Blob
	packs := make(map[string][2]string) // so that their names are in memory once
	for rows.Next() {
		var b Blob
		if err := rows.Scan(&b.Hash, &b.PackID, &b.RemoteID, &b.PackOffset, &b.EncLen, &b.RawLen, &b.Flags, &b.PartlyUsed); err != nil {
			return nil, err
		}
		if ids, ok := packs[b.PackID]; ok {
			b.PackID, b.RemoteID = ids[0], ids[1]
		} else {
			packs[b.PackID] = [2]string{b.PackID, b.RemoteID}
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

func (s *Store) GetExtents(ino int64) ([]ExtentWithBlob, error) {
	rows, err := s.rdb.Query(`
		SELECT e.file_offset, e.length, e.blob_offset, b.hash, b.pack_id, p.remote_id, b.pack_offset, b.enc_len, b.raw_len, b.flags & 0x7f, b.flags & 0x80 <> 0
		FROM extents e
		JOIN blobs b ON e.blob_hash = b.hash
		JOIN packs p ON b.pack_id = p.pack_id
		WHERE e.ino = ?
		ORDER BY e.file_offset`, ino)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ExtentWithBlob
	for rows.Next() {
		var e ExtentWithBlob
		if err := rows.Scan(&e.FileOffset, &e.Length, &e.BlobOffset,
			&e.Blob.Hash, &e.Blob.PackID, &e.Blob.RemoteID,
			&e.Blob.PackOffset, &e.Blob.EncLen, &e.Blob.RawLen, &e.Blob.Flags, &e.Blob.PartlyUsed); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func scanDirtyFiles(rows *sql.Rows) ([]DirtyFile, error) {
	defer rows.Close()
	var out []DirtyFile
	seen := make(map[int64]struct{})
	for rows.Next() {
		var df DirtyFile
		var pinned, evict int
		if err := rows.Scan(&df.ParentIno, &df.ParentMtimeNS, &df.Name, &df.Inode.Ino, &df.Inode.Kind, &df.Inode.Mode,
			&df.Inode.Size, &df.Inode.MtimeNS, &df.Inode.CtimeNS, &df.Inode.State, &pinned, &evict,
			&df.Inode.Target, &df.Inode.LocalPath, &df.Inode.DirtyGen, &df.Inode.ClosedAtNS,
			&df.Inode.ObjID, &df.Inode.MergedObjs, &df.Inode.HeadRev, &df.Inode.BaseRev, &df.Inode.ConflictRev, &df.Inode.ConflictKind); err != nil {
			return nil, err
		}
		if _, dup := seen[df.Inode.Ino]; dup {
			// Hard-linked dirty inode appears once per dent; only schedule it once for packing.
			continue
		}
		seen[df.Inode.Ino] = struct{}{}
		df.Inode.Pinned = pinned != 0
		df.Inode.EvictOnSync = evict != 0
		out = append(out, df)
	}
	return out, rows.Err()
}

// LastDirtyClose returns when the last of the files to upload was closed: all that wait now were
// closed until then, also if the clock has been set back since. It is never 0.
func (s *Store) LastDirtyClose() (int64, error) {
	var ns int64
	err := s.rdb.QueryRow(`SELECT COALESCE(MAX(closed_at_ns), 0) FROM inodes WHERE kind = ? AND state = 0`, KindFile).Scan(&ns)
	return max(ns, 1), err
}

func (s *Store) ListDirtyReady(closedBeforeNS int64, limit int) ([]DirtyFile, error) {
	if limit <= 0 {
		limit = 4000
	}
	// Literal state = 0 allows SQLite's query planner to use partial index idx_inodes_dirty_ino;
	// bounding candidates by ORDER BY ino LIMIT ? before joining dents/parent avoids 1M-row temp B-tree sorts.
	rows, err := s.rdb.Query(`
		SELECT d.parent_ino, p.mtime_ns, d.name, `+inodeColsI+`
		FROM (
			SELECT `+inodeCols+`
			FROM inodes
			WHERE kind = ? AND state = 0 AND closed_at_ns <= ?
			ORDER BY ino
			LIMIT ?
		) i
		JOIN dents d ON d.child_ino = i.ino
		JOIN inodes p ON p.ino = d.parent_ino
		ORDER BY d.parent_ino, d.name`, KindFile, closedBeforeNS, limit)
	if err != nil {
		return nil, err
	}
	return scanDirtyFiles(rows)
}

// ListDirtySmallReady returns dirty files with size <= maxSize ordered by directory locality,
// preventing large-file directories from starving small-file batching into 1-blob tiny packs.
func (s *Store) ListDirtySmallReady(closedBeforeNS int64, maxSize int64, limit int) ([]DirtyFile, error) {
	if limit <= 0 {
		limit = 4000
	}
	rows, err := s.rdb.Query(`
		SELECT d.parent_ino, p.mtime_ns, d.name, `+inodeColsI+`
		FROM (
			SELECT `+inodeCols+`
			FROM inodes
			WHERE kind = ? AND state = 0 AND closed_at_ns <= ? AND size <= ?
			ORDER BY ino
			LIMIT ?
		) i
		JOIN dents d ON d.child_ino = i.ino
		JOIN inodes p ON p.ino = d.parent_ino
		ORDER BY d.parent_ino, d.name`, KindFile, closedBeforeNS, maxSize, limit)
	if err != nil {
		return nil, err
	}
	return scanDirtyFiles(rows)
}

// ListDirtyLargeReady returns dirty files with size > minSize ordered by directory locality.
func (s *Store) ListDirtyLargeReady(closedBeforeNS int64, minSize int64, limit int) ([]DirtyFile, error) {
	if limit <= 0 {
		limit = 256
	}
	rows, err := s.rdb.Query(`
		SELECT d.parent_ino, p.mtime_ns, d.name, `+inodeColsI+`
		FROM (
			SELECT `+inodeCols+`
			FROM inodes
			WHERE kind = ? AND state = 0 AND closed_at_ns <= ? AND size > ?
			ORDER BY ino
			LIMIT ?
		) i
		JOIN dents d ON d.child_ino = i.ino
		JOIN inodes p ON p.ino = d.parent_ino
		ORDER BY d.parent_ino, d.name`, KindFile, closedBeforeNS, minSize, limit)
	if err != nil {
		return nil, err
	}
	return scanDirtyFiles(rows)
}

// CommitPack atomically records an uploaded pack (if pack.PackID != ""), its blobs,
// and updates extents/state for files whose dirty_gen still matches ExpectedGen.
// Returns the list of inode numbers that were successfully committed.
func (s *Store) CommitPack(pack *Pack, blobs []Blob, files []FileExtentCommit) ([]int64, error) {
	tx, err := s.wdb.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	if pack != nil && pack.PackID != "" {
		if _, err := tx.Exec(`INSERT OR IGNORE INTO packs (pack_id, remote_id, size, blob_count, created_ns) VALUES (?, ?, ?, ?, ?)`,
			pack.PackID, pack.RemoteID, pack.Size, pack.BlobCount, pack.CreatedNS); err != nil {
			return nil, err
		}
	}
	for _, b := range blobs {
		if _, err := tx.Exec(`INSERT OR IGNORE INTO blobs (hash, pack_id, pack_offset, enc_len, raw_len, flags) VALUES (?, ?, ?, ?, ?, ?)`,
			b.Hash, b.PackID, b.PackOffset, b.EncLen, b.RawLen, b.Flags); err != nil {
			return nil, err
		}
	}

	oplogOn := s.oplogEnabled.Load()
	var committed []int64
	var committedOplog []opCommittedFile
	parentInos := make(map[int64]bool)

	for _, f := range files {
		var curGen int64
		err := tx.QueryRow(`SELECT dirty_gen FROM inodes WHERE ino = ?`, f.Ino).Scan(&curGen)
		if errors.Is(err, sql.ErrNoRows) {
			continue // file was deleted while uploading
		}
		if err != nil {
			return nil, err
		}
		if curGen != f.ExpectedGen {
			continue // file was modified again while uploading; skip and let next pass pick it up
		}
		if _, err := tx.Exec(`DELETE FROM extents WHERE ino = ?`, f.Ino); err != nil {
			return nil, err
		}
		for _, ex := range f.Extents {
			if _, err := tx.Exec(`INSERT INTO extents (ino, file_offset, length, blob_hash) VALUES (?, ?, ?, ?)`,
				f.Ino, ex.FileOffset, ex.Length, ex.BlobHash); err != nil {
				return nil, err
			}
		}
		if _, err := tx.Exec(`UPDATE inodes SET state = ?, size = ?, local_path = '' WHERE ino = ?`,
			f.NewState, f.Size, f.Ino); err != nil {
			return nil, err
		}
		committed = append(committed, f.Ino)
		if oplogOn {
			if len(f.Extents) == 0 {
				_, _ = tx.Exec(`INSERT OR IGNORE INTO meta_oplog_cloud_inos (ino) VALUES (?)`, f.Ino)
			} else {
				_, _ = tx.Exec(`DELETE FROM meta_oplog_cloud_inos WHERE ino = ?`, f.Ino)
			}
			node, serr := scanInode(tx.QueryRow(`SELECT `+inodeCols+` FROM inodes WHERE ino = ?`, f.Ino))
			if serr != nil {
				return nil, serr
			}
			drows, derr := tx.Query(`SELECT parent_ino, name FROM dents WHERE child_ino = ? ORDER BY parent_ino, name`, f.Ino)
			if derr != nil {
				return nil, derr
			}
			var dents []opDentRef
			for drows.Next() {
				var dr opDentRef
				if err := drows.Scan(&dr.ParentIno, &dr.Name); err != nil {
					drows.Close()
					return nil, err
				}
				dents = append(dents, dr)
				parentInos[dr.ParentIno] = true
			}
			drows.Close()
			committedOplog = append(committedOplog, opCommittedFile{
				Inode:   toOplogInode(node),
				Dents:   dents,
				Extents: f.Extents,
			})
		}
	}
	if oplogOn && ((pack != nil && pack.PackID != "") || len(blobs) > 0 || len(committedOplog) > 0) {
		var parentTimes []opInodeTime
		if len(parentInos) > 0 {
			pList := make([]int64, 0, len(parentInos))
			for p := range parentInos {
				pList = append(pList, p)
			}
			sort.Slice(pList, func(i, j int) bool { return pList[i] < pList[j] })
			for _, p := range pList {
				var mt, ct int64
				if err := tx.QueryRow(`SELECT mtime_ns, ctime_ns FROM inodes WHERE ino = ?`, p).Scan(&mt, &ct); err == nil {
					parentTimes = append(parentTimes, opInodeTime{Ino: p, MtimeNS: mt, CtimeNS: ct})
				}
			}
		}
		if err := s.appendOplogTx(tx, opCommitPack, opCommitPackPayload{
			Pack:        pack,
			Blobs:       blobs,
			Files:       committedOplog,
			ParentTimes: parentTimes,
		}); err != nil {
			return nil, err
		}
	}
	return committed, tx.Commit()
}

func (s *Store) ListSubtreeInodes(rootIno int64) ([]Inode, error) {
	rows, err := s.rdb.Query(`
		WITH RECURSIVE tree(ino) AS (
			SELECT ?
			UNION ALL
			SELECT d.child_ino FROM dents d JOIN tree t ON d.parent_ino = t.ino
		)
		SELECT `+inodeColsI+`
		FROM inodes i JOIN tree t ON i.ino = t.ino`, rootIno)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Inode
	for rows.Next() {
		n, err := scanInode(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

func (s *Store) AddOffload(origPath string, rootIno int64) error {
	return s.AddOffloadEx(origPath, "", rootIno, "upload", false)
}

func (s *Store) AddOffloadEx(origPath, vaultPath string, rootIno int64, policy string, evictOnSync bool) error {
	ev := 0
	if evictOnSync {
		ev = 1
	}
	if policy == "" {
		policy = "upload"
	}
	now := time.Now().UnixNano()
	if !s.oplogEnabled.Load() {
		_, err := s.wdb.Exec(`INSERT INTO offloads (orig_path, vault_path, root_ino, policy, evict_on_sync, created_ns) VALUES (?, ?, ?, ?, ?, ?)`,
			origPath, vaultPath, rootIno, policy, ev, now)
		return err
	}
	tx, err := s.wdb.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.Exec(`INSERT INTO offloads (orig_path, vault_path, root_ino, policy, evict_on_sync, created_ns) VALUES (?, ?, ?, ?, ?, ?)`,
		origPath, vaultPath, rootIno, policy, ev, now)
	if err != nil {
		return err
	}
	id, _ := res.LastInsertId()
	if err := s.appendOplogTx(tx, opAddOffload, opAddOffloadPayload{
		ID:          id,
		OrigPath:    origPath,
		VaultPath:   vaultPath,
		RootIno:     rootIno,
		Policy:      policy,
		EvictOnSync: evictOnSync,
		CreatedNS:   now,
	}); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) RemoveOffload(origPath string) error {
	if !s.oplogEnabled.Load() {
		_, err := s.wdb.Exec(`DELETE FROM offloads WHERE orig_path = ?`, origPath)
		return err
	}
	tx, err := s.wdb.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`DELETE FROM offloads WHERE orig_path = ?`, origPath); err != nil {
		return err
	}
	if err := s.appendOplogTx(tx, opRemoveOffload, opRemoveOffloadPayload{OrigPath: origPath}); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) ListOffloads() ([]OffloadRecord, error) {
	rows, err := s.rdb.Query(`SELECT id, orig_path, vault_path, root_ino, policy, evict_on_sync, created_ns FROM offloads ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []OffloadRecord
	for rows.Next() {
		var r OffloadRecord
		var ev int
		if err := rows.Scan(&r.ID, &r.OrigPath, &r.VaultPath, &r.RootIno, &r.Policy, &ev, &r.CreatedNS); err != nil {
			return nil, err
		}
		r.EvictOnSync = ev != 0
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Store) ListOffloadSummaries() ([]OffloadSummary, error) {
	recs, err := s.ListOffloads()
	if err != nil {
		return nil, err
	}
	out := make([]OffloadSummary, 0, len(recs))
	for _, r := range recs {
		sum := OffloadSummary{OffloadRecord: r}
		rows, err := s.rdb.Query(`
			WITH RECURSIVE tree(ino) AS (
				SELECT ?
				UNION ALL
				SELECT d.child_ino FROM dents d JOIN tree t ON d.parent_ino = t.ino
			)
			SELECT i.state, COUNT(*), COALESCE(SUM(i.size), 0), COALESCE(MAX(i.mtime_ns), 0)
			FROM inodes i JOIN tree t ON i.ino = t.ino
			WHERE i.kind = ?
			GROUP BY i.state`, r.RootIno, KindFile)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var st InodeState
			var cnt, sz, maxMT int64
			if err := rows.Scan(&st, &cnt, &sz, &maxMT); err != nil {
				rows.Close()
				return nil, err
			}
			sum.TotalFiles += cnt
			sum.TotalBytes += sz
			if maxMT > sum.LastModifiedNS {
				sum.LastModifiedNS = maxMT
			}
			switch st {
			case StateLocalDirty:
				sum.DirtyFiles += cnt
				sum.DirtyBytes += sz
			case StateCachedClean:
				sum.CachedFiles += cnt
				sum.CachedBytes += sz
			case StateCloudOnly:
				sum.CloudFiles += cnt
				sum.CloudBytes += sz
			case StateLocalOnly:
				sum.LocalOnlyFiles += cnt
				sum.LocalOnlyBytes += sz
			}
		}
		rows.Close()
		switch {
		case sum.DirtyFiles > 0:
			sum.Status = "uploading"
		case sum.TotalFiles == 0:
			sum.Status = "empty"
		case sum.CloudFiles == sum.TotalFiles:
			sum.Status = "cloud_only"
		case sum.CachedFiles == sum.TotalFiles:
			sum.Status = "cached"
		case sum.LocalOnlyFiles == sum.TotalFiles:
			sum.Status = "local_only"
		default:
			sum.Status = "mixed"
		}
		out = append(out, sum)
	}
	return out, nil
}

// CountSubtreeDirty returns the number and bytes of currently LOCAL_DIRTY files under rootIno.
func (s *Store) CountSubtreeDirty(rootIno int64) (files int64, totalBytes int64, err error) {
	err = s.rdb.QueryRow(`
		WITH RECURSIVE tree(ino) AS (
			SELECT ?
			UNION ALL
			SELECT d.child_ino FROM dents d JOIN tree t ON d.parent_ino = t.ino
		)
		SELECT COUNT(*), COALESCE(SUM(i.size), 0)
		FROM inodes i JOIN tree t ON i.ino = t.ino
		WHERE i.kind = ? AND i.state = ?`, rootIno, KindFile, StateLocalDirty).Scan(&files, &totalBytes)
	return
}

// GetInodeStates returns current (state, size) for each existing inode in the given slice.
// Missing inodes (unlinked/deleted) are simply absent from the returned map.
func (s *Store) GetInodeStates(inos []int64) (map[int64]Inode, error) {
	out := make(map[int64]Inode, len(inos))
	if len(inos) == 0 {
		return out, nil
	}
	const chunk = 500
	for start := 0; start < len(inos); start += chunk {
		end := start + chunk
		if end > len(inos) {
			end = len(inos)
		}
		batch := inos[start:end]
		placeholders := make([]string, len(batch))
		args := make([]any, len(batch))
		for i, id := range batch {
			placeholders[i] = "?"
			args[i] = id
		}
		q := `SELECT ` + inodeCols + ` FROM inodes WHERE ino IN (` + strings.Join(placeholders, ",") + `)`
		rows, err := s.rdb.Query(q, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			n, err := scanInode(rows)
			if err != nil {
				rows.Close()
				return nil, err
			}
			out[n.Ino] = n
		}
		rows.Close()
	}
	return out, nil
}

// CountInodeRangesStates aggregates live file counts and bytes grouped by state across
// inclusive inode ranges using direct INTEGER PRIMARY KEY range scans (O(1) RAM).
func (s *Store) CountInodeRangesStates(ranges []InoRange) (InoRangeStateCounts, error) {
	var out InoRangeStateCounts
	if len(ranges) == 0 {
		return out, nil
	}
	stmt, err := s.rdb.Prepare(`SELECT state, COUNT(*), COALESCE(SUM(size), 0) FROM inodes WHERE ino >= ? AND ino <= ? AND kind = ? GROUP BY state`)
	if err != nil {
		return out, err
	}
	defer stmt.Close()

	for _, rg := range ranges {
		rows, err := stmt.Query(rg.Min, rg.Max, KindFile)
		if err != nil {
			return out, err
		}
		for rows.Next() {
			var state InodeState
			var cnt int
			var sumSz int64
			if err := rows.Scan(&state, &cnt, &sumSz); err != nil {
				rows.Close()
				return out, err
			}
			switch state {
			case StateCachedClean, StateCloudOnly:
				out.SyncedFiles += cnt
				out.SyncedBytes += sumSz
			case StateLocalDirty:
				out.DirtyFiles += cnt
				out.DirtyBytes += sumSz
			default:
				out.OtherFiles += cnt
				out.OtherBytes += sumSz
			}
		}
		rerr := rows.Err()
		rows.Close()
		if rerr != nil {
			return out, rerr
		}
	}
	return out, nil
}

func (s *Store) Stats() (*VaultStats, error) {
	var st VaultStats
	if rows, err := s.rdb.Query(`SELECT kind, state, COUNT(*), COALESCE(SUM(size), 0) FROM inodes GROUP BY kind, state`); err == nil {
		for rows.Next() {
			var kind InodeKind
			var state InodeState
			var cnt, sz int64
			if err := rows.Scan(&kind, &state, &cnt, &sz); err == nil {
				switch kind {
				case KindFile:
					st.TotalFiles += cnt
					switch state {
					case StateLocalDirty:
						st.DirtyFiles += cnt
						st.DirtyBytes += sz
					case StateCachedClean:
						st.CachedFiles += cnt
						st.CachedBytes += sz
					case StateCloudOnly:
						st.CloudFiles += cnt
						st.CloudBytes += sz
					}
				case KindDir:
					st.TotalDirs += cnt
				}
			}
		}
		rows.Close()
	}
	_ = s.rdb.QueryRow(`SELECT COUNT(*), COALESCE(SUM(size),0) FROM packs`).Scan(&st.PackCount, &st.PackBytes)
	_ = s.rdb.QueryRow(`SELECT COUNT(*), COALESCE(SUM(raw_len),0) FROM blobs`).Scan(&st.BlobCount, &st.BlobRawBytes)
	return &st, nil
}

// BackupTo writes a consistent standalone SQLite snapshot using VACUUM INTO (safe during live WAL traffic).
func (s *Store) BackupTo(destPath string) error {
	_ = os.Remove(destPath)
	_, err := s.wdb.Exec(`VACUUM INTO ?`, destPath)
	return err
}

// IntegrityCheck verifies the SQLite database structure with PRAGMA quick_check.
func (s *Store) IntegrityCheck() error {
	var res string
	if err := s.rdb.QueryRow(`PRAGMA quick_check`).Scan(&res); err != nil {
		return err
	}
	if res != "ok" {
		return fmt.Errorf("sqlite quick_check failed: %s", res)
	}
	return nil
}

// ResetAllCachedToCloud marks all CACHED_CLEAN files as CLOUD_ONLY (used after recovering on a fresh machine).
func (s *Store) ResetAllCachedToCloud() (int64, error) {
	res, err := s.wdb.Exec(`UPDATE inodes SET state = ?, local_path = '' WHERE kind = ? AND state = ?`,
		StateCloudOnly, KindFile, StateCachedClean)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// ListPinnedBlobHashes returns every blob hash referenced by any pinned file inode.
func (s *Store) ListPinnedBlobHashes() (map[string]bool, error) {
	rows, err := s.rdb.Query(`
		SELECT DISTINCT e.blob_hash
		FROM inodes i CROSS JOIN extents e ON e.ino = i.ino
		WHERE i.pinned <> 0`) // as in idx_inodes_pinned
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]bool)
	for rows.Next() {
		var h string
		if err := rows.Scan(&h); err != nil {
			return nil, err
		}
		out[h] = true
	}
	return out, rows.Err()
}

// ListAllDirtyInodes returns all file inodes currently marked LOCAL_DIRTY (for startup crash recovery).
func (s *Store) ListAllDirtyInodes() ([]Inode, error) {
	// Literal state = 0 allows SQLite to use partial index idx_inodes_dirty_ino.
	rows, err := s.rdb.Query(`SELECT `+inodeCols+` FROM inodes WHERE kind = ? AND state = 0`, KindFile)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Inode
	for rows.Next() {
		n, err := scanInode(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

// CreateSnapshot captures an atomic point-in-time read-only copy of all clean/cloud inodes, dents, and extents.
func (s *Store) CreateSnapshot(name, note string) (*SnapshotRecord, error) {
	now := time.Now().UTC()
	if name == "" {
		name = now.Format("2006-01-02_150405")
	}
	tx, err := s.wdb.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	res, err := tx.Exec(`INSERT INTO snapshots (name, created_ns, note) VALUES (?, ?, ?)`, name, now.UnixNano(), note)
	if err != nil {
		return nil, err
	}
	snapID, err := res.LastInsertId()
	if err != nil {
		return nil, err
	}
	if _, err := tx.Exec(`
		INSERT INTO snap_inodes (snap_id, ino, kind, mode, size, mtime_ns, ctime_ns, target)
		SELECT ?, ino, kind, mode, size, mtime_ns, ctime_ns, target
		FROM inodes
		WHERE kind != ? OR state IN (?, ?)`, snapID, KindFile, StateCachedClean, StateCloudOnly); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(`
		INSERT INTO snap_dents (snap_id, parent_ino, name, child_ino)
		SELECT ?, d.parent_ino, d.name, d.child_ino
		FROM dents d
		JOIN snap_inodes si ON si.snap_id = ? AND si.ino = d.child_ino`, snapID, snapID); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(`
		INSERT INTO snap_extents (snap_id, ino, file_offset, length, blob_hash, blob_offset)
		SELECT ?, e.ino, e.file_offset, e.length, e.blob_hash, e.blob_offset
		FROM extents e
		JOIN snap_inodes si ON si.snap_id = ? AND si.ino = e.ino`, snapID, snapID); err != nil {
		return nil, err
	}
	if s.oplogEnabled.Load() {
		var excludeInos []int64
		erows, eerr := tx.Query(`
			SELECT i.ino FROM inodes i
			WHERE i.kind = ? AND i.state = ?
			  AND (i.ino <= ? OR EXISTS (SELECT 1 FROM extents e WHERE e.ino = i.ino) OR EXISTS (SELECT 1 FROM meta_oplog_cloud_inos c WHERE c.ino = i.ino))`,
			KindFile, StateLocalDirty, s.effectiveBaseMaxIno())
		if eerr != nil {
			return nil, eerr
		}
		for erows.Next() {
			var id int64
			if err := erows.Scan(&id); err != nil {
				erows.Close()
				return nil, err
			}
			excludeInos = append(excludeInos, id)
		}
		erows.Close()
		if err := s.appendOplogTx(tx, opCreateSnapshot, opCreateSnapshotPayload{
			SnapID:      snapID,
			Name:        name,
			CreatedNS:   now.UnixNano(),
			Note:        note,
			ExcludeInos: excludeInos,
		}); err != nil {
			return nil, err
		}
	}
	var fileCnt, totalSz int64
	_ = tx.QueryRow(`SELECT COUNT(*), COALESCE(SUM(size),0) FROM snap_inodes WHERE snap_id = ? AND kind = ?`, snapID, KindFile).Scan(&fileCnt, &totalSz)
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &SnapshotRecord{
		SnapID:    snapID,
		Name:      name,
		CreatedNS: now.UnixNano(),
		Note:      note,
		FileCount: fileCnt,
		TotalSize: totalSz,
	}, nil
}

func (s *Store) ListSnapshots() ([]SnapshotRecord, error) {
	rows, err := s.rdb.Query(`
		SELECT s.snap_id, s.name, s.created_ns, s.note,
		       COALESCE((SELECT COUNT(*) FROM snap_inodes si WHERE si.snap_id = s.snap_id AND si.kind = ?), 0),
		       COALESCE((SELECT SUM(size) FROM snap_inodes si WHERE si.snap_id = s.snap_id AND si.kind = ?), 0)
		FROM snapshots s
		ORDER BY s.created_ns DESC, s.snap_id DESC`, KindFile, KindFile)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SnapshotRecord
	for rows.Next() {
		var r SnapshotRecord
		if err := rows.Scan(&r.SnapID, &r.Name, &r.CreatedNS, &r.Note, &r.FileCount, &r.TotalSize); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Store) GetSnapshotByName(name string) (*SnapshotRecord, error) {
	var r SnapshotRecord
	err := s.rdb.QueryRow(`SELECT snap_id, name, created_ns, note FROM snapshots WHERE name = ?`, name).
		Scan(&r.SnapID, &r.Name, &r.CreatedNS, &r.Note)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &r, nil
}

func (s *Store) DeleteSnapshot(name string) error {
	if !s.oplogEnabled.Load() {
		res, err := s.wdb.Exec(`DELETE FROM snapshots WHERE name = ?`, name)
		if err != nil {
			return err
		}
		n, _ := res.RowsAffected()
		if n == 0 {
			return ErrNotFound
		}
		return nil
	}
	tx, err := s.wdb.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.Exec(`DELETE FROM snapshots WHERE name = ?`, name)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	if err := s.appendOplogTx(tx, opDeleteSnapshot, opDeleteSnapshotPayload{Name: name}); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) SnapGetInode(snapID, origIno int64) (*Inode, error) {
	var n Inode
	err := s.rdb.QueryRow(`SELECT ino, kind, mode, size, mtime_ns, ctime_ns, target FROM snap_inodes WHERE snap_id = ? AND ino = ?`,
		snapID, origIno).Scan(&n.Ino, &n.Kind, &n.Mode, &n.Size, &n.MtimeNS, &n.CtimeNS, &n.Target)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	n.Mode &= 0o555
	n.State = StateCloudOnly
	return &n, nil
}

func (s *Store) SnapLookup(snapID, parentIno int64, name string) (*Inode, error) {
	var n Inode
	err := s.rdb.QueryRow(`
		SELECT i.ino, i.kind, i.mode, i.size, i.mtime_ns, i.ctime_ns, i.target
		FROM snap_dents d JOIN snap_inodes i ON i.snap_id = d.snap_id AND i.ino = d.child_ino
		WHERE d.snap_id = ? AND d.parent_ino = ? AND d.name = ?`, snapID, parentIno, name).
		Scan(&n.Ino, &n.Kind, &n.Mode, &n.Size, &n.MtimeNS, &n.CtimeNS, &n.Target)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	n.Mode &= 0o555
	n.State = StateCloudOnly
	return &n, nil
}

func (s *Store) SnapListDir(snapID, parentIno int64) ([]DirEntry, error) {
	rows, err := s.rdb.Query(`
		SELECT d.name, i.ino, i.kind, i.mode, i.size, i.mtime_ns, i.ctime_ns, i.target
		FROM snap_dents d JOIN snap_inodes i ON i.snap_id = d.snap_id AND i.ino = d.child_ino
		WHERE d.snap_id = ? AND d.parent_ino = ?
		ORDER BY d.name`, snapID, parentIno)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []DirEntry
	for rows.Next() {
		var name string
		var n Inode
		if err := rows.Scan(&name, &n.Ino, &n.Kind, &n.Mode, &n.Size, &n.MtimeNS, &n.CtimeNS, &n.Target); err != nil {
			return nil, err
		}
		n.Mode &= 0o555
		n.State = StateCloudOnly
		out = append(out, DirEntry{Name: name, Inode: n})
	}
	return out, rows.Err()
}

func (s *Store) SnapGetExtents(snapID, origIno int64) ([]ExtentWithBlob, error) {
	rows, err := s.rdb.Query(`
		SELECT e.file_offset, e.length, e.blob_offset, b.hash, b.pack_id, p.remote_id, b.pack_offset, b.enc_len, b.raw_len, b.flags & 0x7f, b.flags & 0x80 <> 0
		FROM snap_extents e
		JOIN blobs b ON e.blob_hash = b.hash
		JOIN packs p ON b.pack_id = p.pack_id
		WHERE e.snap_id = ? AND e.ino = ?
		ORDER BY e.file_offset`, snapID, origIno)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ExtentWithBlob
	for rows.Next() {
		var e ExtentWithBlob
		if err := rows.Scan(&e.FileOffset, &e.Length, &e.BlobOffset,
			&e.Blob.Hash, &e.Blob.PackID, &e.Blob.RemoteID,
			&e.Blob.PackOffset, &e.Blob.EncLen, &e.Blob.RawLen, &e.Blob.Flags, &e.Blob.PartlyUsed); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// PurgePath removes a file or subtree from BOTH the active tree AND every historical snapshot,
// returning affected pack IDs for immediate targeted GC.
func (s *Store) PurgePath(relPath string) (removedNodes int, affectedPacks map[string]bool, err error) {
	clean := path.Clean("/" + relPath)
	if clean == "/" {
		return 0, nil, errors.New("refusing to purge root /")
	}
	parts := strings.Split(strings.TrimPrefix(clean, "/"), "/")
	affectedPacks = make(map[string]bool)

	tx, err := s.wdb.Begin()
	if err != nil {
		return 0, nil, err
	}
	defer tx.Rollback()

	cur := int64(1)
	parentIno := int64(1)
	foundCur := true
	for i, p := range parts {
		var child int64
		qerr := tx.QueryRow(`SELECT child_ino FROM dents WHERE parent_ino = ? AND name = ?`, cur, p).Scan(&child)
		if errors.Is(qerr, sql.ErrNoRows) {
			foundCur = false
			break
		}
		if qerr != nil {
			return 0, nil, qerr
		}
		if i == len(parts)-1 {
			parentIno = cur
		}
		cur = child
	}
	if foundCur {
		rows, err := tx.Query(`
			WITH RECURSIVE tree(ino) AS (
				SELECT ?
				UNION ALL
				SELECT d.child_ino FROM dents d JOIN tree t ON d.parent_ino = t.ino
			)
			SELECT ino FROM tree`, cur)
		if err != nil {
			return 0, nil, err
		}
		var inos []int64
		for rows.Next() {
			var id int64
			_ = rows.Scan(&id)
			inos = append(inos, id)
		}
		rows.Close()

		for _, id := range inos {
			prows, err := tx.Query(`SELECT DISTINCT b.pack_id FROM extents e JOIN blobs b ON e.blob_hash = b.hash WHERE e.ino = ?`, id)
			if err == nil {
				for prows.Next() {
					var pid string
					_ = prows.Scan(&pid)
					affectedPacks[pid] = true
				}
				prows.Close()
			}
		}
		_, _ = tx.Exec(`DELETE FROM dents WHERE parent_ino = ? AND name = ?`, parentIno, parts[len(parts)-1])
		for _, id := range inos {
			_, _ = tx.Exec(`DELETE FROM dents WHERE parent_ino = ?`, id)
			_, _ = tx.Exec(`DELETE FROM inodes WHERE ino = ?`, id)
		}
		removedNodes += len(inos)
	}

	snapRows, err := tx.Query(`SELECT snap_id FROM snapshots`)
	if err != nil {
		return 0, nil, err
	}
	var snapIDs []int64
	for snapRows.Next() {
		var sid int64
		_ = snapRows.Scan(&sid)
		snapIDs = append(snapIDs, sid)
	}
	snapRows.Close()

	for _, sid := range snapIDs {
		scur := int64(1)
		sparent := int64(1)
		sfound := true
		for i, p := range parts {
			var child int64
			qerr := tx.QueryRow(`SELECT child_ino FROM snap_dents WHERE snap_id = ? AND parent_ino = ? AND name = ?`, sid, scur, p).Scan(&child)
			if errors.Is(qerr, sql.ErrNoRows) {
				sfound = false
				break
			}
			if qerr != nil {
				return 0, nil, qerr
			}
			if i == len(parts)-1 {
				sparent = scur
			}
			scur = child
		}
		if !sfound {
			continue
		}
		rows, err := tx.Query(`
			WITH RECURSIVE tree(ino) AS (
				SELECT ?
				UNION ALL
				SELECT d.child_ino FROM snap_dents d JOIN tree t ON d.parent_ino = t.ino WHERE d.snap_id = ?
			)
			SELECT ino FROM tree`, scur, sid)
		if err != nil {
			return 0, nil, err
		}
		var sinos []int64
		for rows.Next() {
			var id int64
			_ = rows.Scan(&id)
			sinos = append(sinos, id)
		}
		rows.Close()
		for _, id := range sinos {
			prows, err := tx.Query(`SELECT DISTINCT b.pack_id FROM snap_extents e JOIN blobs b ON e.blob_hash = b.hash WHERE e.snap_id = ? AND e.ino = ?`, sid, id)
			if err == nil {
				for prows.Next() {
					var pid string
					_ = prows.Scan(&pid)
					affectedPacks[pid] = true
				}
				prows.Close()
			}
			_, _ = tx.Exec(`DELETE FROM snap_extents WHERE snap_id = ? AND ino = ?`, sid, id)
			_, _ = tx.Exec(`DELETE FROM snap_dents WHERE snap_id = ? AND parent_ino = ?`, sid, id)
			_, _ = tx.Exec(`DELETE FROM snap_inodes WHERE snap_id = ? AND ino = ?`, sid, id)
		}
		_, _ = tx.Exec(`DELETE FROM snap_dents WHERE snap_id = ? AND parent_ino = ? AND name = ?`, sid, sparent, parts[len(parts)-1])
		removedNodes += len(sinos)
	}

	if err := s.markForceBaseTx(tx); err != nil {
		return 0, nil, err
	}
	if err := tx.Commit(); err != nil {
		return 0, nil, err
	}
	return removedNodes, affectedPacks, nil
}

// AnalyzeGC computes every pack's live/dead blobs purely from local SQLite (0 network requests).
func (s *Store) AnalyzeGC() ([]PackGCInfo, error) {
	liveSet := make(map[string]bool)
	rows, err := s.rdb.Query(`SELECT blob_hash FROM extents UNION SELECT blob_hash FROM snap_extents`)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var h string
		_ = rows.Scan(&h)
		liveSet[h] = true
	}
	rows.Close()

	packRows, err := s.rdb.Query(`SELECT pack_id, remote_id, size, blob_count, created_ns FROM packs ORDER BY created_ns`)
	if err != nil {
		return nil, err
	}
	var packs []Pack
	for packRows.Next() {
		var p Pack
		if err := packRows.Scan(&p.PackID, &p.RemoteID, &p.Size, &p.BlobCount, &p.CreatedNS); err != nil {
			packRows.Close()
			return nil, err
		}
		packs = append(packs, p)
	}
	packRows.Close()

	// Single bulk query across all blobs (eliminates N+1 SQL round-trips on vaults with thousands of packs).
	packByID := make(map[string]Pack, len(packs))
	infoByID := make(map[string]*PackGCInfo, len(packs))
	out := make([]PackGCInfo, len(packs))
	for i, p := range packs {
		out[i] = PackGCInfo{Pack: p}
		packByID[p.PackID] = p
		infoByID[p.PackID] = &out[i]
	}

	brows, err := s.rdb.Query(`SELECT hash, pack_id, pack_offset, enc_len, raw_len, flags & 0x7f, flags & 0x80 <> 0 FROM blobs ORDER BY pack_id, pack_offset`)
	if err != nil {
		return nil, err
	}
	for brows.Next() {
		var b Blob
		if err := brows.Scan(&b.Hash, &b.PackID, &b.PackOffset, &b.EncLen, &b.RawLen, &b.Flags, &b.PartlyUsed); err != nil {
			brows.Close()
			return nil, err
		}
		info, ok := infoByID[b.PackID]
		if !ok {
			continue
		}
		b.RemoteID = packByID[b.PackID].RemoteID
		if liveSet[b.Hash] {
			info.LiveBlobs = append(info.LiveBlobs, b)
			info.LiveBytes += b.EncLen
		} else {
			info.DeadBlobs = append(info.DeadBlobs, b)
			info.DeadBytes += b.EncLen
		}
	}
	brows.Close()

	for i := range out {
		p := out[i].Pack
		if p.Size > 0 {
			out[i].LiveRatio = float64(out[i].LiveBytes) / float64(p.Size)
		}
		if p.Size > out[i].LiveBytes {
			out[i].DeadBytes = p.Size - out[i].LiveBytes
		}
	}
	return out, nil
}

// AnalyzeGCSummary computes per-pack live/dead counts and bytes directly in SQLite
// in O(packs) RAM without loading all blob rows or live hash sets into Go memory.
func (s *Store) AnalyzeGCSummary() ([]PackGCSummary, error) {
	rows, err := s.rdb.Query(`
		WITH blob_stats AS (
			SELECT
				b.pack_id,
				SUM(b.is_live) AS live_cnt,
				COUNT(*) - SUM(b.is_live) AS dead_cnt,
				COALESCE(SUM(CASE WHEN b.is_live = 1 THEN b.enc_len ELSE 0 END), 0) AS live_bytes,
				COALESCE(SUM(CASE WHEN b.is_live = 0 THEN b.enc_len ELSE 0 END), 0) AS dead_enc_bytes
			FROM (
				SELECT
					pack_id,
					enc_len,
					(EXISTS (SELECT 1 FROM extents e WHERE e.blob_hash = blobs.hash)
					 OR EXISTS (SELECT 1 FROM snap_extents se WHERE se.blob_hash = blobs.hash)) AS is_live
				FROM blobs
			) b
			GROUP BY b.pack_id
		)
		SELECT
			p.pack_id, p.remote_id, p.size, p.blob_count, p.created_ns,
			COALESCE(bs.live_cnt, 0),
			COALESCE(bs.dead_cnt, 0),
			COALESCE(bs.live_bytes, 0),
			COALESCE(bs.dead_enc_bytes, 0)
		FROM packs p
		LEFT JOIN blob_stats bs ON bs.pack_id = p.pack_id
		ORDER BY p.created_ns`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []PackGCSummary
	for rows.Next() {
		var s PackGCSummary
		var deadEncBytes int64
		if err := rows.Scan(
			&s.Pack.PackID, &s.Pack.RemoteID, &s.Pack.Size, &s.Pack.BlobCount, &s.Pack.CreatedNS,
			&s.LiveBlobCount, &s.DeadBlobCount, &s.LiveBytes, &deadEncBytes,
		); err != nil {
			return nil, err
		}
		if s.Pack.Size > 0 {
			s.LiveRatio = float64(s.LiveBytes) / float64(s.Pack.Size)
		}
		s.DeadBytes = deadEncBytes
		if s.Pack.Size > s.LiveBytes {
			s.DeadBytes = s.Pack.Size - s.LiveBytes
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// GetPackGCInfo lazily loads live and dead blob descriptors for a single pack.
func (s *Store) GetPackGCInfo(packID string) (PackGCInfo, error) {
	var info PackGCInfo
	err := s.rdb.QueryRow(`SELECT pack_id, remote_id, size, blob_count, created_ns FROM packs WHERE pack_id = ?`, packID).
		Scan(&info.Pack.PackID, &info.Pack.RemoteID, &info.Pack.Size, &info.Pack.BlobCount, &info.Pack.CreatedNS)
	if errors.Is(err, sql.ErrNoRows) {
		return info, ErrNotFound
	}
	if err != nil {
		return info, err
	}

	rows, err := s.rdb.Query(`
		SELECT
			hash, pack_id, pack_offset, enc_len, raw_len, flags & 0x7f, flags & 0x80 <> 0,
			(EXISTS (SELECT 1 FROM extents e WHERE e.blob_hash = blobs.hash)
			 OR EXISTS (SELECT 1 FROM snap_extents se WHERE se.blob_hash = blobs.hash)) AS is_live
		FROM blobs
		WHERE pack_id = ?
		ORDER BY pack_offset`, packID)
	if err != nil {
		return info, err
	}
	defer rows.Close()

	for rows.Next() {
		var b Blob
		var isLive int
		if err := rows.Scan(&b.Hash, &b.PackID, &b.PackOffset, &b.EncLen, &b.RawLen, &b.Flags, &b.PartlyUsed, &isLive); err != nil {
			return info, err
		}
		b.RemoteID = info.Pack.RemoteID
		if isLive != 0 {
			info.LiveBlobs = append(info.LiveBlobs, b)
			info.LiveBytes += b.EncLen
		} else {
			info.DeadBlobs = append(info.DeadBlobs, b)
			info.DeadBytes += b.EncLen
		}
	}
	if err := rows.Err(); err != nil {
		return info, err
	}
	if info.Pack.Size > 0 {
		info.LiveRatio = float64(info.LiveBytes) / float64(info.Pack.Size)
	}
	if info.Pack.Size > info.LiveBytes {
		info.DeadBytes = info.Pack.Size - info.LiveBytes
	}
	return info, nil
}

const sqlBatchSize = 400

func placeholders(n int) string {
	if n <= 0 {
		return ""
	}
	return strings.Repeat("?,", n-1) + "?"
}

// BlobLocalityKeys returns a (parent_ino, name, offset) sort key for live blobs so GC repacking
// re-clusters sibling directory files into contiguous packs.
func (s *Store) BlobLocalityKeys(hashes []string) (map[string]string, error) {
	out := make(map[string]string, len(hashes))
	if len(hashes) == 0 {
		return out, nil
	}
	// Deduplicate target hashes.
	want := make(map[string]bool, len(hashes))
	uniq := make([]string, 0, len(hashes))
	for _, h := range hashes {
		if !want[h] {
			want[h] = true
			uniq = append(uniq, h)
		}
	}
	// For targeted repacks (<=2000 blobs), hit idx_extents_blob directly in batches instead of scanning the entire vault!
	if len(uniq) <= 2000 {
		for start := 0; start < len(uniq); start += sqlBatchSize {
			end := min(start+sqlBatchSize, len(uniq))
			chunk := uniq[start:end]
			args := make([]any, len(chunk))
			for i, h := range chunk {
				args[i] = h
			}
			q := `SELECT e.blob_hash, d.parent_ino, d.name, e.file_offset
				FROM extents e JOIN dents d ON d.child_ino = e.ino
				WHERE e.blob_hash IN (` + placeholders(len(chunk)) + `)`
			rows, err := s.rdb.Query(q, args...)
			if err != nil {
				return nil, err
			}
			for rows.Next() {
				var h, name string
				var pIno, off int64
				if err := rows.Scan(&h, &pIno, &name, &off); err == nil {
					if _, exists := out[h]; !exists {
						out[h] = fmt.Sprintf("%012d/%s/%016d", pIno, name, off)
					}
				}
			}
			rerr := rows.Err()
			rows.Close()
			if rerr != nil {
				return nil, rerr
			}
		}
		return out, nil
	}

	rows, err := s.rdb.Query(`
		SELECT e.blob_hash, d.parent_ino, d.name, e.file_offset
		FROM extents e JOIN dents d ON d.child_ino = e.ino`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var h, name string
		var pIno, off int64
		if err := rows.Scan(&h, &pIno, &name, &off); err == nil && want[h] {
			if _, exists := out[h]; !exists {
				out[h] = fmt.Sprintf("%012d/%s/%016d", pIno, name, off)
			}
		}
	}
	return out, rows.Err()
}

// CommitGC atomically inserts newly repacked packs, redirects live blobs, deletes dead blobs,
// and deletes obsolete pack records. Foreign keys enforce that no referenced blob/pack can be removed.
// Returns the subset of oldPackIDs actually removed from DB (skips any pack re-referenced concurrently).
func (s *Store) CommitGC(newPacks []Pack, moves []BlobMove, deadBlobHashes []string, oldPackIDs []string) (removedPackIDs []string, err error) {
	removedPackIDs, _, err = s.CommitGCProtected(newPacks, moves, deadBlobHashes, oldPackIDs, nil)
	return removedPackIDs, err
}

func (s *Store) CommitGCProtected(newPacks []Pack, moves []BlobMove, deadBlobHashes []string, oldPackIDs []string, isPinned func(hash string) bool) (removedPackIDs []string, deletedBlobs []string, err error) {
	tx, err := s.wdb.Begin()
	if err != nil {
		return nil, nil, err
	}
	defer tx.Rollback()

	if len(newPacks) > 0 {
		insPack, err := tx.Prepare(`INSERT INTO packs (pack_id, remote_id, size, blob_count, created_ns) VALUES (?, ?, ?, ?, ?)`)
		if err != nil {
			return nil, nil, err
		}
		for _, p := range newPacks {
			if _, err := insPack.Exec(p.PackID, p.RemoteID, p.Size, p.BlobCount, p.CreatedNS); err != nil {
				_ = insPack.Close()
				return nil, nil, fmt.Errorf("insert new pack %s: %w", p.PackID, err)
			}
		}
		_ = insPack.Close()
	}

	if len(moves) > 0 {
		updBlob, err := tx.Prepare(`UPDATE blobs SET pack_id = ?, pack_offset = ? WHERE hash = ?`)
		if err != nil {
			return nil, nil, err
		}
		for _, m := range moves {
			if _, err := updBlob.Exec(m.NewPackID, m.NewOffset, m.Hash); err != nil {
				_ = updBlob.Close()
				return nil, nil, fmt.Errorf("move blob %s: %w", m.Hash, err)
			}
		}
		_ = updBlob.Close()
	}

	// Filter pinned hashes in Go, then batch-delete unreferenced dead blobs via SQLite RETURNING
	// (reduces 300k individual queries -> ~250 batched statements on 100k-file vaults!).
	unpinnedDead := make([]string, 0, len(deadBlobHashes))
	seenDead := make(map[string]bool, len(deadBlobHashes))
	for _, h := range deadBlobHashes {
		if seenDead[h] || (isPinned != nil && isPinned(h)) {
			continue
		}
		seenDead[h] = true
		unpinnedDead = append(unpinnedDead, h)
	}
	for start := 0; start < len(unpinnedDead); start += sqlBatchSize {
		end := min(start+sqlBatchSize, len(unpinnedDead))
		chunk := unpinnedDead[start:end]
		args := make([]any, len(chunk))
		for i, h := range chunk {
			args[i] = h
		}
		q := `DELETE FROM blobs
			WHERE hash IN (` + placeholders(len(chunk)) + `)
			  AND NOT EXISTS (SELECT 1 FROM extents e WHERE e.blob_hash = blobs.hash)
			  AND NOT EXISTS (SELECT 1 FROM snap_extents se WHERE se.blob_hash = blobs.hash)
			RETURNING hash`
		rows, err := tx.Query(q, args...)
		if err != nil {
			return nil, nil, fmt.Errorf("batch delete dead blobs: %w", err)
		}
		for rows.Next() {
			var h string
			if err := rows.Scan(&h); err == nil {
				deletedBlobs = append(deletedBlobs, h)
			}
		}
		rerr := rows.Err()
		rows.Close()
		if rerr != nil {
			return nil, nil, rerr
		}
	}

	// Batch-delete obsolete packs that have zero remaining blobs.
	uniqPacks := make([]string, 0, len(oldPackIDs))
	seenPacks := make(map[string]bool, len(oldPackIDs))
	for _, pid := range oldPackIDs {
		if !seenPacks[pid] {
			seenPacks[pid] = true
			uniqPacks = append(uniqPacks, pid)
		}
	}
	for start := 0; start < len(uniqPacks); start += sqlBatchSize {
		end := min(start+sqlBatchSize, len(uniqPacks))
		chunk := uniqPacks[start:end]
		args := make([]any, len(chunk))
		for i, pid := range chunk {
			args[i] = pid
		}
		q := `DELETE FROM packs
			WHERE pack_id IN (` + placeholders(len(chunk)) + `)
			  AND NOT EXISTS (SELECT 1 FROM blobs b WHERE b.pack_id = packs.pack_id)
			RETURNING pack_id`
		rows, err := tx.Query(q, args...)
		if err != nil {
			return nil, nil, fmt.Errorf("batch delete old packs: %w", err)
		}
		for rows.Next() {
			var pid string
			if err := rows.Scan(&pid); err == nil {
				removedPackIDs = append(removedPackIDs, pid)
			}
		}
		rerr := rows.Err()
		rows.Close()
		if rerr != nil {
			return nil, nil, rerr
		}
	}
	if s.oplogEnabled.Load() && (len(newPacks) > 0 || len(moves) > 0 || len(deletedBlobs) > 0 || len(removedPackIDs) > 0) {
		if err := s.appendOplogTx(tx, opCommitGC, opCommitGCPayload{
			NewPacks:     newPacks,
			Moves:        moves,
			DeletedBlobs: deletedBlobs,
			RemovedPacks: removedPackIDs,
		}); err != nil {
			return nil, nil, err
		}
	}
	return removedPackIDs, deletedBlobs, tx.Commit()
}

func (s *Store) GetOffload(origPath string) (*OffloadRecord, error) {
	var r OffloadRecord
	var ev int
	err := s.rdb.QueryRow(`SELECT id, orig_path, vault_path, root_ino, policy, evict_on_sync, created_ns FROM offloads WHERE orig_path = ?`, origPath).
		Scan(&r.ID, &r.OrigPath, &r.VaultPath, &r.RootIno, &r.Policy, &ev, &r.CreatedNS)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	r.EvictOnSync = ev != 0
	return &r, err
}

func (s *Store) DeleteSubtree(rootIno int64) error {
	_, err := s.DeleteSubtreeWithRefs(rootIno)
	return err
}

// HasOffloadInSubtree checks whether rootIno or any descendant directory is an active offload root.
func (s *Store) HasOffloadInSubtree(rootIno int64) (string, bool, error) {
	var origPath string
	err := s.rdb.QueryRow(`
		WITH RECURSIVE tree(ino) AS (
			SELECT ?
			UNION ALL
			SELECT d.child_ino FROM dents d JOIN tree t ON d.parent_ino = t.ino
		)
		SELECT o.orig_path FROM offloads o JOIN tree t ON o.root_ino = t.ino LIMIT 1`, rootIno).Scan(&origPath)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return origPath, true, nil
}

// DeleteSubtreeWithRefs removes rootIno and all descendants from SQLite and returns
// every removed file's (ino, state, local_path) so callers can clean up staging files without leaking disk space.
func (s *Store) DeleteSubtreeWithRefs(rootIno int64) ([]StagedRef, error) {
	refs, _, err := s.DeleteSubtreeWithStats(rootIno)
	return refs, err
}

// DeleteSubtreeWithStats atomically deletes rootIno and all descendants in batched SQL statements,
// updates the parent directory's mtime/ctime, and returns removed file refs plus deleted directory count.
func (s *Store) DeleteSubtreeWithStats(rootIno int64) (refs []StagedRef, dirCount int, err error) {
	if rootIno == 1 {
		return nil, 0, errors.New("cannot delete root")
	}
	tx, err := s.wdb.Begin()
	if err != nil {
		return nil, 0, err
	}
	defer tx.Rollback()

	var parentIno int64
	_ = tx.QueryRow(`SELECT parent_ino FROM dents WHERE child_ino = ? LIMIT 1`, rootIno).Scan(&parentIno)

	rows, err := tx.Query(`
		WITH RECURSIVE tree(ino) AS (
			SELECT ?
			UNION
			SELECT d.child_ino FROM dents d JOIN tree t ON d.parent_ino = t.ino
		)
		SELECT i.ino, i.kind, i.state, i.local_path FROM inodes i JOIN tree t ON i.ino = t.ino`, rootIno)
	if err != nil {
		return nil, 0, err
	}
	var inos []int64
	var candRefs []StagedRef
	for rows.Next() {
		var id int64
		var kind InodeKind
		var st InodeState
		var lp string
		_ = rows.Scan(&id, &kind, &st, &lp)
		inos = append(inos, id)
		if kind == KindDir {
			dirCount++
		} else {
			candRefs = append(candRefs, StagedRef{Ino: id, State: st, LocalPath: lp})
		}
	}
	rows.Close()
	if len(inos) == 0 {
		return nil, 0, ErrNotFound
	}
	if _, err := tx.Exec(`DELETE FROM dents WHERE child_ino = ?`, rootIno); err != nil {
		return nil, 0, err
	}
	// First delete all directory entries inside the subtree across all batches.
	for start := 0; start < len(inos); start += sqlBatchSize {
		end := min(start+sqlBatchSize, len(inos))
		chunk := inos[start:end]
		args := make([]any, len(chunk))
		for i, id := range chunk {
			args[i] = id
		}
		ph := placeholders(len(chunk))
		if _, err := tx.Exec(`DELETE FROM dents WHERE parent_ino IN (`+ph+`)`, args...); err != nil {
			return nil, 0, err
		}
	}
	// Preserve any inode that still has an external hard link outside the deleted subtree.
	stillLinked := make(map[int64]bool)
	for start := 0; start < len(inos); start += sqlBatchSize {
		end := min(start+sqlBatchSize, len(inos))
		chunk := inos[start:end]
		args := make([]any, len(chunk))
		for i, id := range chunk {
			args[i] = id
		}
		ph := placeholders(len(chunk))
		lrows, lerr := tx.Query(`SELECT DISTINCT child_ino FROM dents WHERE child_ino IN (`+ph+`)`, args...)
		if lerr == nil {
			for lrows.Next() {
				var live int64
				if lrows.Scan(&live) == nil {
					stillLinked[live] = true
				}
			}
			lrows.Close()
		}
		if _, err := tx.Exec(`DELETE FROM inodes WHERE ino IN (`+ph+`) AND NOT EXISTS (SELECT 1 FROM dents WHERE child_ino = inodes.ino)`, args...); err != nil {
			return nil, 0, err
		}
	}
	for _, r := range candRefs {
		if !stillLinked[r.Ino] {
			refs = append(refs, r)
		}
	}
	now := time.Now().UnixNano()
	if parentIno > 0 {
		_, _ = tx.Exec(`UPDATE inodes SET mtime_ns = ?, ctime_ns = ? WHERE ino = ?`, now, now, parentIno)
	}
	if s.oplogEnabled.Load() {
		for start := 0; start < len(inos); start += sqlBatchSize {
			end := min(start+sqlBatchSize, len(inos))
			var removed []any
			for _, id := range inos[start:end] {
				if !stillLinked[id] {
					removed = append(removed, id)
				}
			}
			if len(removed) > 0 {
				_, _ = tx.Exec(`DELETE FROM meta_oplog_cloud_inos WHERE ino IN (`+placeholders(len(removed))+`)`, removed...)
			}
		}
		if err := s.appendOplogTx(tx, opDeleteSubtree, opDeleteSubtreePayload{
			RootIno:   rootIno,
			ParentIno: parentIno,
			NowNS:     now,
		}); err != nil {
			return nil, 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, 0, err
	}
	return refs, dirCount, nil
}
