package dirsync

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/klauspost/compress/zstd"
	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/names"
	hsync "github.com/wspl/hollow/internal/sync"
	_ "modernc.org/sqlite"
)

var (
	stateZstdMagic  = []byte{0x28, 0xb5, 0x2f, 0xfd}
	stateZstdEnc, _ = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest))
	stateZstdDec, _ = zstd.NewReader(nil)
)

func compressEngineState(raw []byte) []byte {
	if len(raw) < 256 || stateZstdEnc == nil {
		return raw
	}
	return stateZstdEnc.EncodeAll(raw, make([]byte, 0, len(raw)/4))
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

// compressedSnapshot returns the state of an engine as it is in kvEngineState, and how large it is
// uncompressed. last is the length of the previous one.
func compressedSnapshot(eng *hsync.Engine, last int) (comp []byte, size int, err error) {
	var buf bytes.Buffer
	buf.Grow(last + last/16 + 1<<10)
	err = crypto.CompressTo(&buf, func(w io.Writer) error {
		c := countedBytes{W: w}
		defer func() { size = c.n }()
		return eng.WriteSnapshot(&c)
	})
	return buf.Bytes(), size, err
}

func decompressEngineState(raw []byte) ([]byte, error) {
	if len(raw) >= 4 && bytes.Equal(raw[:4], stateZstdMagic) && stateZstdDec != nil {
		return stateZstdDec.DecodeAll(raw, nil)
	}
	return raw, nil
}

const (
	kvDeviceID        = "device_id"
	kvEngineState     = "sync_engine_state"
	kvEngineDeltaPfx  = "sync_engine_state/" // what has changed since then, in this order
	kvEngineDeltaEnd  = "sync_engine_state0"
	kvEngineOutbox    = "sync_engine_outbox" // changes since then that the vault lacks
	kvLastScanPfx     = "last_scan_ns:"
	kvReflectsPfx     = "reflects:"
	kvJoinedPfx       = "joined:"
	kvApplyingPfx     = "applying:"
	kvRepacking       = "repacking" // snapshots may name packs that the books do not have yet
	kvRootPfx         = "root:"
	kvMissedPfx       = "missed:"
	kvPausedPfx       = "paused:"
	kvLastTreePfx     = "last_backup_tree:"
	kvSQLiteStampsPfx = "sqlite_stamps:"
	kvSnapGenPfx        = "snap_only_gen:"
	kvSnapFanoutPfx     = "snap_only_fanout:"
	kvSnapInProgressPfx = "snap_only_inprog:"
	kvWaitedPacks       = "waited_packs"        // see Manager.push
	kvSnapUnchecked     = "snap_only_unchecked" // map[string]uncheckedSnapshot by ID, as JSON
)

type stateDB struct {
	db *sql.DB
}

func openStateDB(dbPath string) (*stateDB, error) {
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	pragmas := []string{
		"PRAGMA busy_timeout=10000", // first: another command may have it open right now
		"PRAGMA auto_vacuum=INCREMENTAL",
		"PRAGMA journal_mode=WAL",
		"PRAGMA synchronous=NORMAL",
	}
	for _, p := range pragmas {
		if _, err := db.Exec(p); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("pragma %s: %w", p, err)
		}
	}
	schema := `
CREATE TABLE IF NOT EXISTS sync_kv (
	k TEXT PRIMARY KEY,
	v BLOB NOT NULL
);
CREATE TABLE IF NOT EXISTS baseline (
	folder_id     TEXT    NOT NULL,
	rel_path      TEXT    NOT NULL,
	kind          INTEGER NOT NULL,
	obj_id        TEXT    NOT NULL,
	merged_objs   TEXT    NOT NULL DEFAULT '',
	head_rev      TEXT    NOT NULL DEFAULT '',
	is_conflict   INTEGER NOT NULL DEFAULT 0,
	conflict_kind TEXT    NOT NULL DEFAULT '',
	conflict_rev  TEXT    NOT NULL DEFAULT '',
	size          INTEGER NOT NULL DEFAULT 0,
	mtime_ns      INTEGER NOT NULL DEFAULT 0,
	mode          INTEGER NOT NULL DEFAULT 0,
	dev_id        INTEGER NOT NULL DEFAULT 0,
	ino_id        INTEGER NOT NULL DEFAULT 0,
	content_hash  TEXT    NOT NULL DEFAULT '',
	target        TEXT    NOT NULL DEFAULT '',
	extents_json  TEXT    NOT NULL DEFAULT '',
	PRIMARY KEY (folder_id, rel_path)
);
CREATE INDEX IF NOT EXISTS idx_baseline_folder ON baseline(folder_id);

CREATE TABLE IF NOT EXISTS snapshot_entries (
	folder_id    TEXT    NOT NULL,
	rel_path     TEXT    NOT NULL,
	bucket512    INTEGER NOT NULL,
	gen          INTEGER NOT NULL DEFAULT 0,
	kind         INTEGER NOT NULL,
	mode         INTEGER NOT NULL DEFAULT 0,
	size         INTEGER NOT NULL DEFAULT 0,
	mtime_ns     INTEGER NOT NULL DEFAULT 0,
	dev_id       INTEGER NOT NULL DEFAULT 0,
	ino_id       INTEGER NOT NULL DEFAULT 0,
	content_hash TEXT    NOT NULL DEFAULT '',
	target       TEXT    NOT NULL DEFAULT '',
	extents_json TEXT    NOT NULL DEFAULT '',
	sqlite_stamp TEXT    NOT NULL DEFAULT '',
	PRIMARY KEY (folder_id, rel_path)
);
CREATE INDEX IF NOT EXISTS idx_snap_ent_b512 ON snapshot_entries(folder_id, bucket512);
CREATE INDEX IF NOT EXISTS idx_snap_ent_gen  ON snapshot_entries(folder_id, gen);
CREATE INDEX IF NOT EXISTS idx_snap_ent_paged ON snapshot_entries(folder_id, ino_id) WHERE substr(content_hash, 1, 3) = 'p1:';

-- Hashes of the pages of entries with a pageSum. Segments that are zero have no row.
CREATE TABLE IF NOT EXISTS snapshot_pages (
	folder_id TEXT    NOT NULL,
	rel_path  TEXT    NOT NULL,
	seg       INTEGER NOT NULL,
	hashes    BLOB    NOT NULL,
	PRIMARY KEY (folder_id, rel_path, seg)
);
-- What will change in snapshot_pages when the entry is committed. Without hashes: the row goes away.
CREATE TABLE IF NOT EXISTS snapshot_pages_new (
	folder_id TEXT    NOT NULL,
	rel_path  TEXT    NOT NULL,
	seg       INTEGER NOT NULL,
	hashes    BLOB    NOT NULL,
	PRIMARY KEY (folder_id, rel_path, seg)
);

CREATE TABLE IF NOT EXISTS snapshot_blobs (
	hash        TEXT    PRIMARY KEY,
	pack_id     TEXT    NOT NULL,
	remote_id   TEXT    NOT NULL,
	pack_offset INTEGER NOT NULL,
	enc_len     INTEGER NOT NULL,
	raw_len     INTEGER NOT NULL,
	flags       INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_snap_blobs_pack ON snapshot_blobs(pack_id);

CREATE TABLE IF NOT EXISTS snapshot_packs (
	pack_id    TEXT    PRIMARY KEY,
	remote_id  TEXT    NOT NULL,
	size       INTEGER NOT NULL,
	created_ns INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS snapshot_shards (
	folder_id   TEXT    NOT NULL,
	fanout      INTEGER NOT NULL,
	shard_idx   INTEGER NOT NULL,
	shard_hash  TEXT    NOT NULL DEFAULT '',
	file_count  INTEGER NOT NULL DEFAULT 0,
	dir_count   INTEGER NOT NULL DEFAULT 0,
	total_bytes INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (folder_id, fanout, shard_idx)
);
`
	if _, err := db.Exec(schema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("init dirsync schema: %w", err)
	}
	return &stateDB{db: db}, nil
}

// CompactDB reclaims incremental freelist pages and truncates the SQLite WAL file.
func (s *stateDB) CompactDB() {
	if s == nil || s.db == nil {
		return
	}
	_, _ = s.db.Exec(`PRAGMA incremental_vacuum`)
	_, _ = s.db.Exec(`PRAGMA wal_checkpoint(TRUNCATE)`)
}

func (s *stateDB) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *stateDB) LoadKV(k string) ([]byte, error) {
	var v []byte
	err := s.db.QueryRow(`SELECT v FROM sync_kv WHERE k = ?`, k).Scan(&v)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	return v, err
}

func (s *stateDB) SaveKV(k string, v []byte) error {
	_, err := s.db.Exec(`INSERT OR REPLACE INTO sync_kv(k, v) VALUES(?, ?)`, k, v)
	return err
}

// LoadEngineDeltas loads what was saved after kvEngineState.
func (s *stateDB) LoadEngineDeltas() (out [][]byte, err error) {
	rows, err := s.db.Query(`SELECT k FROM sync_kv WHERE k >= ? AND k < ? ORDER BY k`, kvEngineDeltaPfx, kvEngineDeltaEnd)
	if err != nil {
		return nil, err
	}
	var keys []string
	for rows.Next() {
		var k string
		if err := rows.Scan(&k); err != nil {
			_ = rows.Close()
			return nil, err
		}
		keys = append(keys, k)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, err
	}
	for _, k := range keys {
		raw, err := s.LoadEngineState(k)
		if err != nil {
			return nil, err
		}
		out = append(out, raw)
	}
	return out, nil
}

// ReadEngineState loads kvEngineState into eng, and returns how large it is compressed and uncompressed, 0
// if there is none.
func (s *stateDB) ReadEngineState(eng *hsync.Engine) (comp, size int, err error) {
	rows, err := s.db.Query(`SELECT v FROM sync_kv WHERE k = ?`, kvEngineState)
	if err != nil {
		return 0, 0, err
	}
	defer rows.Close()
	if !rows.Next() {
		return 0, 0, rows.Err()
	}
	var raw sql.RawBytes // not another copy of it
	if err := rows.Scan(&raw); err != nil || len(raw) == 0 {
		return 0, 0, err
	}
	c := countedBytes{R: bytes.NewReader(raw)}
	if bytes.HasPrefix(raw, stateZstdMagic) {
		z, err := crypto.Decompress(c.R)
		if err != nil {
			return 0, 0, err
		}
		defer z.Close()
		c.R = z
	}
	err = eng.ReadSnapshot(&c)
	return len(raw), c.n, err
}

// LoadEngineState loads kvEngineState or kvEngineOutbox.
func (s *stateDB) LoadEngineState(k string) ([]byte, error) {
	raw, err := s.LoadKV(k)
	if err != nil || len(raw) == 0 {
		return raw, err
	}
	return decompressEngineState(raw)
}

func (s *stateDB) LoadBaseline(folderID string) (map[string]*BaselineEntry, error) {
	rows, err := s.db.Query(`
		SELECT rel_path, kind, obj_id, merged_objs, head_rev, is_conflict, conflict_kind, conflict_rev,
		       size, mtime_ns, mode, dev_id, ino_id, content_hash, target, extents_json
		FROM baseline WHERE folder_id = ?`, folderID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[string]*BaselineEntry)
	for rows.Next() {
		var e BaselineEntry
		var kindInt int
		var isConf int
		var modeInt int64
		var devInt, inoInt int64
		var extJSON string
		if err := rows.Scan(
			&e.RelPath, &kindInt, &e.ObjID, &e.MergedObjs, &e.HeadRev,
			&isConf, &e.ConflictKind, &e.ConflictRev,
			&e.Size, &e.MtimeNS, &modeInt, &devInt, &inoInt,
			&e.ContentHash, &e.Target, &extJSON,
		); err != nil {
			return nil, err
		}
		e.Kind = meta.InodeKind(kindInt)
		e.IsConflict = isConf != 0
		e.Mode = uint32(modeInt)
		e.DevID = uint64(devInt)
		e.InoID = uint64(inoInt)
		if extJSON != "" {
			_ = json.Unmarshal([]byte(extJSON), &e.Extents)
		}
		cp := e
		out[e.RelPath] = &cp
	}
	return out, rows.Err()
}

// stateCommit is one atomic change of the state database.
type stateCommit struct {
	engine  []byte // a compressedSnapshot, which takes the place of the outbox and the deltas; nil: unchanged
	delta   []byte // what has changed in the engine, and takes the place of the outbox; nil: nothing
	nDelta  int    // how many deltas there are already
	outbox  []byte // nil: unchanged
	kv      map[string][]byte
	upserts map[string][]*BaselineEntry // folder ID -> rows
	deletes map[string][]string         // folder ID -> relative paths
}

func (c *stateCommit) empty() bool {
	return c.engine == nil && c.delta == nil && c.outbox == nil && len(c.kv) == 0 && len(c.upserts) == 0 && len(c.deletes) == 0
}

// Commit writes c, and touches the disk only if there is something to write.
//
// In WAL mode with synchronous=NORMAL a commit is atomic, but a power cut can undo the last ones.
// The first pass after a start recovers from that, see syncPassLocked.
func (s *stateDB) Commit(c *stateCommit) error {
	if c.empty() {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if c.engine != nil || c.delta != nil {
		key, val := kvEngineState, c.engine
		if c.engine == nil {
			key, val = fmt.Sprintf("%s%016x", kvEngineDeltaPfx, c.nDelta), compressEngineState(c.delta)
		} else if _, err := tx.Exec(`DELETE FROM sync_kv WHERE k >= ? AND k < ?`, kvEngineDeltaPfx, kvEngineDeltaEnd); err != nil {
			return err
		}
		if _, err := tx.Exec(`INSERT OR REPLACE INTO sync_kv(k, v) VALUES(?, ?)`, key, val); err != nil {
			return err
		}
		if _, err := tx.Exec(`DELETE FROM sync_kv WHERE k = ?`, kvEngineOutbox); err != nil {
			return err
		}
	} else if c.outbox != nil {
		if _, err := tx.Exec(`INSERT OR REPLACE INTO sync_kv(k, v) VALUES(?, ?)`, kvEngineOutbox, compressEngineState(c.outbox)); err != nil {
			return err
		}
	}
	for k, v := range c.kv {
		if _, err := tx.Exec(`INSERT OR REPLACE INTO sync_kv(k, v) VALUES(?, ?)`, k, v); err != nil {
			return err
		}
	}
	if len(c.deletes) > 0 {
		st, err := tx.Prepare(`DELETE FROM baseline WHERE folder_id = ? AND rel_path = ?`)
		if err != nil {
			return err
		}
		defer st.Close()
		for fid, rels := range c.deletes {
			for _, rel := range rels {
				if _, err := st.Exec(fid, rel); err != nil {
					return err
				}
			}
		}
	}
	if len(c.upserts) > 0 {
		st, err := tx.Prepare(`
			INSERT OR REPLACE INTO baseline(
				folder_id, rel_path, kind, obj_id, merged_objs, head_rev,
				is_conflict, conflict_kind, conflict_rev,
				size, mtime_ns, mode, dev_id, ino_id, content_hash, target, extents_json
			) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`)
		if err != nil {
			return err
		}
		defer st.Close()
		for fid, rows := range c.upserts {
			for _, e := range rows {
				var extJSON string
				if len(e.Extents) > 0 {
					b, err := json.Marshal(e.Extents)
					if err != nil {
						return err
					}
					extJSON = string(b)
				}
				isConf := 0
				if e.IsConflict {
					isConf = 1
				}
				if _, err := st.Exec(
					fid, e.RelPath, int(e.Kind), e.ObjID, e.MergedObjs, e.HeadRev,
					isConf, e.ConflictKind, e.ConflictRev,
					e.Size, e.MtimeNS, int64(e.Mode), int64(e.DevID), int64(e.InoID),
					e.ContentHash, e.Target, extJSON,
				); err != nil {
					return err
				}
			}
		}
	}
	return tx.Commit()
}

// DeleteFolderBaseline clears all baseline & snapshot-only rows for an unregistered folder.
func (s *stateDB) DeleteFolderBaseline(folderID string) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	for _, q := range []string{
		`DELETE FROM baseline WHERE folder_id = ?`,
		`DELETE FROM snapshot_entries WHERE folder_id = ?`,
		`DELETE FROM snapshot_pages WHERE folder_id = ?`,
		`DELETE FROM snapshot_pages_new WHERE folder_id = ?`,
		`DELETE FROM snapshot_shards WHERE folder_id = ?`,
	} {
		if _, err := tx.Exec(q, folderID); err != nil {
			return err
		}
	}
	for _, pfx := range []string{kvReflectsPfx, kvJoinedPfx, kvLastScanPfx, kvRootPfx, kvApplyingPfx, kvMissedPfx, kvPausedPfx} {
		if _, err := tx.Exec(`DELETE FROM sync_kv WHERE k = ?`, pfx+folderID); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// eachSnapshotFile yields the paths of a snapshot-only folder's files and links until yield returns
// false.
func (s *stateDB) eachSnapshotFile(folderID string, yield func(rel string) bool) error {
	rows, err := s.db.Query(`SELECT rel_path FROM snapshot_entries WHERE folder_id = ? AND kind <> ?`, folderID, int(meta.KindDir))
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var rel string
		if err := rows.Scan(&rel); err != nil {
			return err
		}
		if !yield(rel) {
			return nil
		}
	}
	return rows.Err()
}

type snapshotPackRow struct {
	PackID    string
	RemoteID  string
	Size      int64
	CreatedNS int64
}

func (s *stateDB) ListSnapshotPacks() ([]snapshotPackRow, error) {
	rows, err := s.db.Query(`SELECT pack_id, remote_id, size, created_ns FROM snapshot_packs`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []snapshotPackRow
	for rows.Next() {
		var r snapshotPackRow
		if err := rows.Scan(&r.PackID, &r.RemoteID, &r.Size, &r.CreatedNS); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *stateDB) waitedPacks() (map[string]bool, error) {
	packs := make(map[string]bool)
	raw, err := s.LoadKV(kvWaitedPacks)
	if err != nil || len(raw) == 0 {
		return packs, err
	}
	if err := json.Unmarshal(raw, &packs); err != nil {
		return nil, fmt.Errorf("read the list of packs to check: %w", err)
	}
	return packs, nil
}

func (s *stateDB) saveWaitedPacks(packs map[string]bool) error {
	raw, err := json.Marshal(packs)
	if err != nil {
		return err
	}
	return s.SaveKV(kvWaitedPacks, raw)
}

func (s *stateDB) unchecked() (map[string]uncheckedSnapshot, error) {
	all := make(map[string]uncheckedSnapshot)
	raw, err := s.LoadKV(kvSnapUnchecked)
	if err != nil || len(raw) == 0 {
		return all, err
	}
	if err := json.Unmarshal(raw, &all); err != nil {
		return nil, fmt.Errorf("read the list of unchecked snapshots: %w", err)
	}
	return all, nil
}

func (s *stateDB) editUnchecked(edit func(all map[string]uncheckedSnapshot)) error {
	all, err := s.unchecked()
	if err != nil {
		return err
	}
	edit(all)
	raw, err := json.Marshal(all)
	if err != nil {
		return err
	}
	return s.SaveKV(kvSnapUnchecked, raw)
}

// putBlobs adds blobs that are in one of packs. It keeps those that are there.
func (s *stateDB) putBlobs(blobs map[string]hsync.BlobRecord, packs map[string]bool, replace bool) error {
	stmt := `INSERT OR IGNORE INTO snapshot_blobs(hash, pack_id, remote_id, pack_offset, enc_len, raw_len, flags) VALUES(?,?,?,?,?,?,?)`
	if replace {
		stmt = replaceBlob
	}
	return s.inTx(func(tx *sql.Tx) error {
		st, err := tx.Prepare(stmt)
		if err != nil {
			return err
		}
		defer st.Close()
		for hash, b := range blobs {
			if !packs[b.PackID] {
				continue
			}
			if _, err := st.Exec(hash, b.PackID, b.RemoteID, b.PackOffset, b.EncLen, b.RawLen, int(b.Flags)); err != nil {
				return err
			}
		}
		return nil
	})
}

// packsInBooks returns the packs that the books name, except those uploaded here after a time.
func (s *stateDB) packsInBooks(uploadedBefore int64) (map[string]bool, error) {
	// From one pack to the next in the index: there are hundreds of blobs in each.
	return s.set(`WITH RECURSIVE named(pack_id) AS (
			SELECT min(pack_id) FROM snapshot_blobs
			UNION ALL
			SELECT (SELECT min(b.pack_id) FROM snapshot_blobs b WHERE b.pack_id > named.pack_id) FROM named WHERE named.pack_id IS NOT NULL
		)
		SELECT pack_id FROM named WHERE pack_id IS NOT NULL UNION SELECT pack_id FROM snapshot_packs
		EXCEPT SELECT pack_id FROM snapshot_packs WHERE created_ns > ?`, uploadedBefore)
}

// set returns the values of a query with one column of text.
func (s *stateDB) set(query string, args ...any) (map[string]bool, error) {
	out := make(map[string]bool)
	return out, s.eachString(query, func(v string) { out[v] = true }, args...)
}

func (s *stateDB) eachString(query string, fn func(string), args ...any) error {
	rows, err := s.db.Query(query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return err
		}
		fn(v)
	}
	return rows.Err()
}

// blobsIn returns the hashes of the blobs in packs.
func (s *stateDB) blobsIn(packs map[string]bool) (map[string]bool, error) {
	out := make(map[string]bool)
	for id := range packs {
		if err := s.eachString(`SELECT hash FROM snapshot_blobs WHERE pack_id = ?`, func(h string) { out[h] = true }, id); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// hashSet holds many hashes in little memory.
type hashSet map[[32]byte]struct{}

func (s hashSet) has(hash string) bool {
	h, err := crypto.ParseHashHex(hash)
	if err != nil {
		return false
	}
	_, ok := s[h]
	return ok
}

func (s *stateDB) blobSet() (hashSet, error) {
	out := make(hashSet)
	return out, s.eachString(`SELECT hash FROM snapshot_blobs`, func(v string) {
		if h, err := crypto.ParseHashHex(v); err == nil {
			out[h] = struct{}{}
		}
	})
}

// eachEntryWithBlobs yields the entries of all snapshot-only folders that have content. fn must not
// use the database.
func (s *stateDB) eachEntryWithBlobs(fn func(folder, rel string, hashes []string) error) error {
	rows, err := s.db.Query(`SELECT folder_id, rel_path, extents_json FROM snapshot_entries WHERE extents_json <> ''`)
	if err != nil {
		return err
	}
	defer rows.Close()
	var hashes []string
	for rows.Next() {
		var folder, rel, ext string
		if err := rows.Scan(&folder, &rel, &ext); err != nil {
			return err
		}
		exts, err := decodeExtents(ext)
		if err != nil {
			return fmt.Errorf("extents of %s: %w", rel, err)
		}
		hashes = hashes[:0]
		for _, ex := range exts {
			if ex.BlobHash != "" {
				hashes = append(hashes, ex.BlobHash)
			}
		}
		if err := fn(folder, rel, hashes); err != nil {
			return err
		}
	}
	return rows.Err()
}

func (s *stateDB) hasEntry(folderID, rel string) (bool, error) {
	var one int
	err := s.db.QueryRow(`SELECT 1 FROM snapshot_entries WHERE folder_id = ? AND rel_path = ?`, folderID, rel).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

func (s *stateDB) dropEntries(folderID string, rels []string) error {
	return s.inTx(func(tx *sql.Tx) error {
		for _, rel := range rels {
			for _, table := range []string{"snapshot_pages", "snapshot_entries"} {
				if _, err := tx.Exec(`DELETE FROM `+table+` WHERE folder_id = ? AND rel_path = ?`, folderID, rel); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

// requireRebuild makes the next backup of a folder build all of its snapshot again.
func (s *stateDB) requireRebuild(folderID string) error {
	return s.inTx(func(tx *sql.Tx) error {
		if _, err := tx.Exec(`INSERT OR REPLACE INTO sync_kv(k, v) VALUES(?, ?)`, kvSnapInProgressPfx+folderID, []byte("1")); err != nil {
			return err
		}
		_, err := tx.Exec(`DELETE FROM sync_kv WHERE k = ?`, kvLastTreePfx+folderID)
		return err
	})
}

func (s *stateDB) deletePacks(packs map[string]bool) error {
	return s.inTx(func(tx *sql.Tx) error {
		for id := range packs {
			for _, table := range []string{"snapshot_blobs", "snapshot_packs"} {
				if _, err := tx.Exec(`DELETE FROM `+table+` WHERE pack_id = ?`, id); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func (s *stateDB) inTx(fn func(*sql.Tx) error) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// addPack notes a pack that this machine has uploaded.
func (s *stateDB) addPack(p hsync.PackRef, createdNS int64) error {
	_, err := s.db.Exec(`INSERT OR REPLACE INTO snapshot_packs(pack_id, remote_id, size, created_ns) VALUES(?,?,?,?)`,
		p.PackID, p.RemoteID, p.Size, createdNS)
	return err
}

const replaceBlob = `INSERT INTO snapshot_blobs(hash, pack_id, remote_id, pack_offset, enc_len, raw_len, flags) VALUES(?,?,?,?,?,?,?)
	ON CONFLICT(hash) DO UPDATE SET pack_id = excluded.pack_id, remote_id = excluded.remote_id,
		pack_offset = excluded.pack_offset, enc_len = excluded.enc_len, raw_len = excluded.raw_len, flags = excluded.flags`

// moveBlobs notes where n blobs are now. It is much faster if they come in the order of their hashes.
func (s *stateDB) moveBlobs(n int, at func(i int) hsync.BlobRecord) error {
	return s.inTx(func(tx *sql.Tx) error {
		st, err := tx.Prepare(replaceBlob)
		if err != nil {
			return err
		}
		defer st.Close()
		for i := range n {
			br := at(i)
			if _, err := st.Exec(br.Hash, br.PackID, br.RemoteID, br.PackOffset, br.EncLen, br.RawLen, int(br.Flags)); err != nil {
				return err
			}
		}
		return nil
	})
}

// UpdateSnapshotShardsAfterDefrag updates cached shard hashes in snapshot_shards (and kvLastTreePfx)
// when Gear-2 defrag rewrites a snapshot-only folder's V2 shards, keeping subsequent incremental runs O(changed shards).
func (s *stateDB) UpdateSnapshotShardsAfterDefrag(folderID string, oldToNewShard map[string]string) error {
	if len(oldToNewShard) == 0 {
		return nil
	}
	rows, err := s.db.Query(`SELECT fanout, shard_idx, shard_hash FROM snapshot_shards WHERE folder_id = ? ORDER BY shard_idx`, folderID)
	if err != nil {
		return err
	}
	type rowItem struct {
		fanout int
		idx    int
		hash   string
	}
	var items []rowItem
	for rows.Next() {
		var it rowItem
		if err := rows.Scan(&it.fanout, &it.idx, &it.hash); err == nil {
			items = append(items, it)
		}
	}
	_ = rows.Close()
	if len(items) == 0 {
		return nil
	}

	changed := false
	for i := range items {
		if nh, ok := oldToNewShard[items[i].hash]; ok && nh != items[i].hash {
			items[i].hash = nh
			changed = true
		}
	}
	if !changed {
		return nil
	}

	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	st, err := tx.Prepare(`UPDATE snapshot_shards SET shard_hash = ? WHERE folder_id = ? AND fanout = ? AND shard_idx = ?`)
	if err != nil {
		return err
	}
	for _, it := range items {
		if _, err := st.Exec(it.hash, folderID, it.fanout, it.idx); err != nil {
			_ = st.Close()
			return err
		}
	}
	_ = st.Close()
	return tx.Commit()
}

// FindLocalBlobSource searches all persisted baselines for any local file containing blobHash,
// enabling zero-bandwidth local copy & Pre-Push Audit blob recovery straight from disk.
func (s *stateDB) FindLocalBlobSources(folderDirs map[string]string, wanted map[string]bool) map[string]localBlobLoc {
	out := make(map[string]localBlobLoc)
	if len(wanted) == 0 {
		return out
	}
	rows, err := s.db.Query(`SELECT folder_id, rel_path, extents_json FROM baseline WHERE kind = ? AND extents_json != ''`, int(meta.KindFile))
	if err != nil {
		return out
	}
	defer rows.Close()
	for rows.Next() {
		var fid, rel, extJSON string
		if err := rows.Scan(&fid, &rel, &extJSON); err != nil {
			continue
		}
		dir, ok := folderDirs[fid]
		if !ok {
			continue
		}
		var exts []hsync.ExtentRef
		if err := json.Unmarshal([]byte(extJSON), &exts); err != nil {
			continue
		}
		for _, ex := range exts {
			if wanted[ex.BlobHash] {
				if _, exists := out[ex.BlobHash]; !exists {
					out[ex.BlobHash] = localBlobLoc{
						AbsPath: names.Join(dir, rel),
						Offset:  ex.FileOffset,
						Length:  ex.Length,
					}
				}
			}
		}
		if len(out) == len(wanted) {
			break
		}
	}
	return out
}

type localBlobLoc struct {
	AbsPath string
	Offset  int64
	Length  int64
}
