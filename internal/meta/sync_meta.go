package meta

import (
	"cmp"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"path"
	"slices"
	"sort"
	"strings"
	"time"
)

// SyncPackSpec describes an immutable cloud pack and its blobs to upsert during remote sync.
type SyncPackSpec struct {
	Pack  Pack
	Blobs []Blob
}

// SyncNodeSpec describes one projected POSIX entry to materialize into SQLite during remote sync.
type SyncNodeSpec struct {
	Path         string
	Name         string
	Kind         InodeKind
	ObjID        string
	MergedObjs   string
	Mode         uint32
	Size         int64
	MtimeNS      int64
	Target       string
	HeadRev      string
	ConflictRev  string
	ConflictKind string
	Extents      []Extent
}

// SaveSyncKV atomically persists an opaque sync state blob inside meta.db.
func (s *Store) SaveSyncKV(key string, val []byte) error {
	return s.saveSyncKV(opSaveSyncKVPayload{Key: key, Value: val})
}

func (s *Store) saveSyncKV(p opSaveSyncKVPayload) error {
	tx, err := s.wdb.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := p.apply(tx); err != nil {
		return err
	}
	if err := s.appendOplogTx(tx, opSaveSyncKV, p); err != nil {
		return err
	}
	return tx.Commit()
}

// LoadSyncKV reads a persisted sync state blob from meta.db (returns ErrNotFound if absent).
func (s *Store) LoadSyncKV(key string) ([]byte, error) {
	var val []byte
	err := s.rdb.QueryRow(`SELECT value FROM sync_kv WHERE key = ?`, key).Scan(&val)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return val, err
}

// SetHeadRev records the newly published CRDT revision OpID for ino and clears base_rev.
func (s *Store) SetHeadRev(ino int64, headRev string) error {
	if !s.oplogEnabled.Load() {
		_, err := s.wdb.Exec(`UPDATE inodes SET head_rev = ?, base_rev = '' WHERE ino = ?`, headRev, ino)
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
	if _, err := tx.Exec(`UPDATE inodes SET head_rev = ?, base_rev = '' WHERE ino = ?`, headRev, ino); err != nil {
		return err
	}
	if durable {
		if err := s.appendOplogTx(tx, opSetHeadRev, opSetHeadRevPayload{Ino: ino, HeadRev: headRev}); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// ConflictCopies returns the conflict copies in a directory whose names begin with prefix.
func (s *Store) ConflictCopies(parentIno int64, prefix string) (out []DirEntry, err error) {
	rows, err := s.rdb.Query(`SELECT d.name, i.ino, i.obj_id, i.merged_objs, i.head_rev, i.conflict_rev, i.conflict_kind FROM dents d JOIN inodes i ON d.child_ino = i.ino
		WHERE d.parent_ino = ? AND d.name >= ? AND d.name < ? AND i.conflict_kind IN ('content', 'name')`, parentIno, prefix, prefix+"\U0010FFFF")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var e DirEntry
		n := &e.Inode
		if err := rows.Scan(&e.Name, &n.Ino, &n.ObjID, &n.MergedObjs, &n.HeadRev, &n.ConflictRev, &n.ConflictKind); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// EndConflict makes a conflict copy an ordinary file, which is version headRev of objID.
func (s *Store) EndConflict(ino int64, objID, headRev string) error {
	tx, err := s.wdb.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	durable := false
	if s.oplogEnabled.Load() {
		if durable, err = s.isDurableInoTx(tx, ino); err != nil {
			return err
		}
	}
	p := opSetHeadRevPayload{Ino: ino, HeadRev: headRev, ObjID: objID}
	if err := p.apply(tx); err != nil {
		return err
	}
	if durable {
		if err := s.appendOplogTx(tx, opSetHeadRev, p); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// RmdirWithInfo removes an empty directory and returns its RemovedInode sync metadata.
func (s *Store) RmdirWithInfo(parentIno int64, name string) (RemovedInode, error) {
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
	if kind != KindDir {
		return RemovedInode{}, ErrNotDir
	}
	var cnt int
	if err := tx.QueryRow(`SELECT COUNT(*) FROM dents WHERE parent_ino = ?`, rem.Ino).Scan(&cnt); err != nil {
		return RemovedInode{}, err
	}
	if cnt > 0 {
		return RemovedInode{}, ErrNotEmpty
	}
	if _, err := tx.Exec(`DELETE FROM dents WHERE parent_ino = ? AND name = ?`, parentIno, name); err != nil {
		return RemovedInode{}, err
	}
	if _, err := tx.Exec(`DELETE FROM inodes WHERE ino = ?`, rem.Ino); err != nil {
		return RemovedInode{}, err
	}
	now := time.Now().UnixNano()
	_, _ = tx.Exec(`UPDATE inodes SET mtime_ns = ?, ctime_ns = ? WHERE ino = ?`, now, now, parentIno)
	if err := s.appendOplogTx(tx, opRmdir, opRmdirPayload{
		ParentIno:     parentIno,
		Name:          name,
		ChildIno:      rem.Ino,
		ParentMtimeNS: now,
		ParentCtimeNS: now,
	}); err != nil {
		return RemovedInode{}, err
	}
	return rem, tx.Commit()
}

// LookupParentOf returns the current (parentIno, name) dirent pointing to childIno.
func (s *Store) LookupParentOf(childIno int64) (parentIno int64, name string, err error) {
	err = s.rdb.QueryRow(`SELECT parent_ino, name FROM dents WHERE child_ino = ? LIMIT 1`, childIno).Scan(&parentIno, &name)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, "", ErrNotFound
	}
	return parentIno, name, err
}

// SyncApplied tells what ApplySyncProjection has done.
type SyncApplied struct {
	Changed bool // anything at all
	// Something was left as it is because it holds local changes or is open for writing. Try again later.
	Incomplete bool
	// Files among those that another device has changed, and the version that is not here yet, by object ID.
	Held map[string]string
	// There are entries that known does not know. They are left alone.
	Unknown bool
}

// ApplySyncProjection makes the file tree what nodes describe, and writes only what differs. packs are
// packs that are new, or whose blobs may be elsewhere now. known tells whether an object that is not among
// nodes was deleted; all others have not been told to the sync engine yet.
func (s *Store) ApplySyncProjection(packs []SyncPackSpec, nodes []SyncNodeSpec, openWriteInos map[int64]bool, known func(objID string) bool) (SyncApplied, error) {
	var out SyncApplied
	err := s.applySyncProjection(packs, nodes, openWriteInos, known, &out)
	return out, err
}

func (s *Store) applySyncProjection(packs []SyncPackSpec, nodes []SyncNodeSpec, openWriteInos map[int64]bool, known func(objID string) bool, out *SyncApplied) error {
	count := 0
	for i := range packs {
		count += len(packs[i].Blobs)
	}
	if count >= bulkBlobs {
		// Every extent looks for its blob, in random order. Without temp_store, every statement writes the
		// pages that it changes to a temporary file first, in case it fails.
		if _, err := s.wdb.Exec(fmt.Sprintf(`PRAGMA cache_size(-%d); PRAGMA temp_store(MEMORY)`, bulkCacheKiB)); err != nil {
			return err
		}
		defer s.wdb.Exec(fmt.Sprintf(`PRAGMA cache_size(-%d); PRAGMA temp_store(DEFAULT); PRAGMA shrink_memory`, writeCacheKiB))
	}
	tx, err := s.wdb.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	blobs, bulk, err := insertPacks(tx, packs, out)
	if err != nil {
		return err
	}
	ins, err := newExtentInserter(tx, bulk, blobs)
	if err != nil {
		return err
	}
	insNode, err := tx.Prepare(`
		INSERT INTO inodes (kind, mode, size, mtime_ns, ctime_ns, state, target, closed_at_ns, obj_id, merged_objs, head_rev, conflict_rev, conflict_kind)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return err
	}

	type objKey struct {
		objID       string
		conflictRev string
	}
	existingByIno := make(map[int64]Inode)
	existingByObj := make(map[objKey]int64)
	rows, err := tx.Query(`SELECT ` + inodeCols + ` FROM inodes`)
	if err != nil {
		return err
	}
	for rows.Next() {
		n, serr := scanInode(rows)
		if serr != nil {
			rows.Close()
			return serr
		}
		existingByIno[n.Ino] = n
		if n.ObjID != "" {
			existingByObj[objKey{objID: n.ObjID, conflictRev: n.ConflictRev}] = n.Ino
		}
	}
	rows.Close()

	type dentKey struct {
		parent int64
		name   string
	}
	parentOf := make(map[int64]int64)
	dents := make(map[dentKey]int64)
	dRows, err := tx.Query(`SELECT parent_ino, name, child_ino FROM dents`)
	if err != nil {
		return err
	}
	for dRows.Next() {
		var k dentKey
		var c int64
		if err := dRows.Scan(&k.parent, &k.name, &c); err != nil {
			dRows.Close()
			return err
		}
		parentOf[c] = k.parent
		dents[k] = c
	}
	if err := errors.Join(dRows.Err(), dRows.Close()); err != nil {
		return err
	}

	// What stays as it is, with the directories it is in.
	protected := map[int64]bool{1: true}
	protect := func(ino int64) {
		for steps := 0; ino > 0 && !protected[ino] && steps <= len(existingByIno); steps++ {
			protected[ino] = true
			ino = parentOf[ino]
		}
	}
	wanted := make(map[string]bool, len(nodes))
	for _, sn := range nodes {
		wanted[sn.ObjID] = true
	}
	for ino, n := range existingByIno {
		if n.State == StateLocalDirty || n.State == StateLocalOnly || openWriteInos[ino] {
			protect(ino)
		} else if ino != 1 && (n.Untold() || !wanted[n.ObjID] && !known(n.ObjID)) {
			out.Unknown = true
			protect(ino)
		}
	}
	protectedDent := make(map[dentKey]int64)
	for k, ino := range dents {
		if protected[ino] {
			protectedDent[k] = ino
		}
	}

	sorted := make([]SyncNodeSpec, 0, len(nodes))
	for _, sn := range nodes {
		if sn.Path == "/" || sn.Path == "" {
			continue
		}
		sorted = append(sorted, sn)
	}
	sort.Slice(sorted, func(i, j int) bool {
		di := strings.Count(sorted[i].Path, "/")
		dj := strings.Count(sorted[j].Path, "/")
		if di != dj {
			return di < dj
		}
		return sorted[i].Path < sorted[j].Path
	})

	now := time.Now().UnixNano()
	pathToIno := map[string]int64{"/": 1}
	liveInos := map[int64]bool{1: true}
	place := make(map[dentKey]int64) // names of all that is not protected

	for _, sn := range sorted {
		parPath := path.Dir(sn.Path)
		parIno, ok := pathToIno[parPath]
		if !ok {
			parIno = 1
		}
		key := objKey{objID: sn.ObjID, conflictRev: sn.ConflictRev}
		ino, exists := existingByObj[key]
		if sn.Kind == KindFile && sn.MergedObjs != "" && sn.ConflictRev == "" {
			// Another object can stand for the file now. For users it is still the one that is there.
			for _, id := range strings.Split(sn.MergedObjs, ",") {
				if i, ok := existingByObj[objKey{objID: id}]; ok && (!exists || dents[dentKey{parIno, sn.Name}] == i) {
					ino, exists = i, true
				}
			}
		}
		old := existingByIno[ino]
		mt := sn.MtimeNS
		if exists && liveInos[ino] { // two objects stand for one file
			if err := ins.rows.flush(); err != nil {
				return err
			}
		}

		if exists && protected[ino] {
			if sn.Kind != KindSymlink && sn.MergedObjs != "" && sn.MergedObjs != old.MergedObjs {
				out.Changed = true
				if _, err := tx.Exec(`UPDATE inodes SET merged_objs = ? WHERE ino = ?`, sn.MergedObjs, ino); err != nil {
					return err
				}
			}
			if sn.Kind == KindFile && old.HeadRev != sn.HeadRev {
				same := false
				if old.ObjID != sn.ObjID {
					if same, err = hasExtents(tx, ino, sn.Extents); err != nil {
						return err
					}
				}
				if !same {
					if out.Held == nil {
						out.Held = make(map[string]string)
					}
					out.Held[sn.ObjID] = sn.HeadRev
				}
				out.Incomplete = true
			}
			if dents[dentKey{parIno, sn.Name}] != ino || old.Mode != sn.Mode {
				out.Incomplete = true
			}
			pathToIno[sn.Path] = ino
			liveInos[ino] = true
			continue
		}

		if exists {
			newContent := sn.Kind == KindFile && (old.HeadRev != sn.HeadRev || old.Size != sn.Size)
			if newContent && old.ObjID != sn.ObjID && old.Kind == sn.Kind && old.Size == sn.Size {
				same, err := hasExtents(tx, ino, sn.Extents)
				if err != nil {
					return err
				}
				newContent = !same
			}
			newState := old.State
			if sn.Kind == KindDir {
				newState = StateCachedClean
			} else if newContent {
				newState = StateCloudOnly
			}
			if mt == 0 {
				mt = old.MtimeNS
			}
			if newContent || old.Kind != sn.Kind || old.Mode != sn.Mode || old.Size != sn.Size || old.MtimeNS != mt || old.State != newState ||
				old.Target != sn.Target || old.ObjID != sn.ObjID || old.MergedObjs != sn.MergedObjs || old.HeadRev != sn.HeadRev || old.ConflictKind != sn.ConflictKind {
				out.Changed = true
				if _, err := tx.Exec(`
					UPDATE inodes
					SET kind = ?, mode = ?, size = ?, mtime_ns = ?, ctime_ns = ?, state = ?,
					    target = ?, obj_id = ?, merged_objs = ?, head_rev = ?, conflict_kind = ?
					WHERE ino = ?`,
					sn.Kind, sn.Mode, sn.Size, mt, now, newState,
					sn.Target, sn.ObjID, sn.MergedObjs, sn.HeadRev, sn.ConflictKind, ino); err != nil {
					return err
				}
			}
			if newContent {
				if _, err := tx.Exec(`DELETE FROM extents WHERE ino = ?`, ino); err != nil {
					return err
				}
				if err := ins.insert(ino, sn.Extents); err != nil {
					return err
				}
			}
		} else {
			out.Changed = true
			newState := StateCloudOnly
			if sn.Kind == KindDir {
				newState = StateCachedClean
			}
			if mt == 0 {
				mt = now
			}
			res, err := insNode.Exec(
				sn.Kind, sn.Mode, sn.Size, mt, now, newState, sn.Target, now,
				sn.ObjID, sn.MergedObjs, sn.HeadRev, sn.ConflictRev, sn.ConflictKind)
			if err != nil {
				return err
			}
			ino, err = res.LastInsertId()
			if err != nil {
				return err
			}
			existingByObj[key] = ino
			if err := ins.insert(ino, sn.Extents); err != nil {
				return err
			}
		}

		k := dentKey{parIno, sn.Name}
		if occIno, clash := protectedDent[k]; clash && occIno != ino {
			k.name += " (remote-" + sn.ObjID[max(0, len(sn.ObjID)-6):] + ")"
			out.Incomplete = true
		}
		place[k] = ino
		pathToIno[sn.Path] = ino
		liveInos[ino] = true
	}

	for k, ino := range dents {
		if protected[ino] {
			continue
		}
		if place[k] == ino {
			delete(place, k)
			continue
		}
		out.Changed = true
		if _, err := tx.Exec(`DELETE FROM dents WHERE parent_ino = ? AND name = ?`, k.parent, k.name); err != nil {
			return err
		}
	}
	insDent, err := tx.Prepare(`INSERT OR REPLACE INTO dents (parent_ino, name, child_ino) VALUES (?, ?, ?)`)
	if err != nil {
		return err
	}
	placed := slices.SortedFunc(maps.Keys(place), func(a, b dentKey) int { // in the order of the table
		return cmp.Or(cmp.Compare(a.parent, b.parent), cmp.Compare(a.name, b.name))
	})
	for _, k := range placed {
		out.Changed = true
		if _, err := insDent.Exec(k.parent, k.name, place[k]); err != nil {
			return err
		}
	}
	if err := ins.finish(); err != nil {
		return err
	}

	for ino, n := range existingByIno {
		if liveInos[ino] {
			continue
		}
		if protected[ino] {
			if known(n.ObjID) && (n.Kind == KindDir || n.HeadRev != "") {
				out.Incomplete = true // deleted by somebody else
			}
			continue
		}
		out.Changed = true
		if _, err := tx.Exec(`DELETE FROM inodes WHERE ino = ?`, ino); err != nil {
			return err
		}
	}
	if !out.Changed {
		return nil
	}
	if err := s.markForceBaseTx(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// hasExtents reports whether a file is made of these extents.
func hasExtents(tx *sql.Tx, ino int64, exts []Extent) (bool, error) {
	want := make(map[Extent]bool, len(exts))
	for _, e := range exts {
		want[Extent{FileOffset: e.FileOffset, Length: e.Length, BlobHash: e.BlobHash, BlobOffset: e.BlobOffset}] = true
	}
	rows, err := tx.Query(`SELECT file_offset, length, blob_hash, blob_offset FROM extents WHERE ino = ?`, ino)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var e Extent
		if err := rows.Scan(&e.FileOffset, &e.Length, &e.BlobHash, &e.BlobOffset); err != nil {
			return false, err
		}
		if !want[e] {
			return false, nil
		}
		n++
	}
	return n == len(want), rows.Err()
}

// bulkBlobs is how many new blobs make it worth to build the indexes anew, if that is most of them.
var bulkBlobs = 20_000

// bulkCacheKiB of pages are kept in memory while many blobs are written.
const bulkCacheKiB = 192 << 10

// bulkIndexes are those that are filled in random order by a sync. One row at a time, that takes most of the
// time when the index of a large vault arrives.
var bulkIndexes = map[string]string{
	"idx_blobs_pack":   `CREATE INDEX idx_blobs_pack ON blobs(pack_id, pack_offset)`,
	"idx_extents_blob": `CREATE INDEX idx_extents_blob ON extents(blob_hash)`,
}

// insertPacks returns the blobs in these packs by hash, and whether there are so many that
// extentInserter.finish has to build the indexes anew.
func insertPacks(tx *sql.Tx, packs []SyncPackSpec, out *SyncApplied) (blobs []*Blob, bulk bool, err error) {
	if len(packs) == 0 {
		return nil, false, nil
	}
	insPack, err := tx.Prepare(`
		INSERT INTO packs (pack_id, remote_id, size, blob_count, created_ns)
		VALUES (?, ?, ?, ?, ?)
		ON CONFLICT(pack_id) DO UPDATE SET
			remote_id = excluded.remote_id,
			size = excluded.size,
			blob_count = excluded.blob_count,
			created_ns = excluded.created_ns`)
	if err != nil {
		return nil, false, err
	}
	n := 0
	for _, ps := range packs {
		n += len(ps.Blobs)
	}
	blobs = make([]*Blob, 0, n)
	for i := range packs {
		p := &packs[i].Pack
		if p.PackID == "" {
			continue
		}
		out.Changed = true
		if _, err := insPack.Exec(p.PackID, p.RemoteID, p.Size, p.BlobCount, p.CreatedNS); err != nil {
			return nil, false, err
		}
		for j := range packs[i].Blobs {
			blobs = append(blobs, &packs[i].Blobs[j])
		}
	}
	if len(blobs) >= bulkBlobs {
		var known int
		if err := tx.QueryRow(`SELECT COUNT(*) FROM (SELECT 1 FROM blobs LIMIT ?)`, len(blobs)).Scan(&known); err != nil {
			return nil, false, err
		}
		if bulk = known < len(blobs)/2; bulk {
			for name := range bulkIndexes {
				if _, err := tx.Exec(`DROP INDEX IF EXISTS ` + name); err != nil {
					return nil, bulk, err
				}
			}
		}
	}
	// In the order of the table. Of a blob that is in several packs, the last one counts.
	slices.SortStableFunc(blobs, func(a, b *Blob) int { return cmp.Compare(a.Hash, b.Hash) })
	insBlob := rowInserter{tx: tx, into: `INSERT INTO blobs (hash, pack_id, pack_offset, enc_len, raw_len, flags) VALUES `, columns: 6, then: `
		ON CONFLICT(hash) DO UPDATE SET
			pack_id = excluded.pack_id,
			pack_offset = excluded.pack_offset,
			enc_len = excluded.enc_len,
			raw_len = excluded.raw_len,
			flags = excluded.flags | (flags & 0x80)`}
	for i, b := range blobs {
		if i+1 < len(blobs) && blobs[i+1].Hash == b.Hash {
			continue
		}
		if err := insBlob.add(b.Hash, b.PackID, b.PackOffset, b.EncLen, b.RawLen, b.Flags); err != nil {
			return nil, bulk, err
		}
	}
	return blobs, bulk, insBlob.flush()
}

// rowInserter inserts many rows with one statement, because each statement takes longer than a row.
type rowInserter struct {
	tx         *sql.Tx
	into, then string // around the values
	columns    int
	args       []any
	full       *sql.Stmt // for insertRows rows
}

var insertRows = 64

func (r *rowInserter) add(row ...any) error {
	r.args = append(r.args, row...)
	if len(r.args) < insertRows*r.columns {
		return nil
	}
	if r.full == nil {
		var err error
		if r.full, err = r.tx.Prepare(r.sql(insertRows)); err != nil {
			return err
		}
	}
	_, err := r.full.Exec(r.args...)
	r.args = r.args[:0]
	return err
}

func (r *rowInserter) sql(rows int) string {
	row := "(?" + strings.Repeat(", ?", r.columns-1) + ")"
	return r.into + row + strings.Repeat(", "+row, rows-1) + r.then
}

// flush inserts what is left.
func (r *rowInserter) flush() error {
	if len(r.args) == 0 {
		return nil
	}
	_, err := r.tx.Exec(r.sql(len(r.args)/r.columns), r.args...)
	r.args = r.args[:0]
	return err
}

type extentInserter struct {
	tx     *sql.Tx
	bulk   bool
	blobs  []*Blob // that are new, by hash, if bulk is set
	partly []bool  // these are used in part
	rows   rowInserter
	use    *sql.Stmt
}

func newExtentInserter(tx *sql.Tx, bulk bool, blobs []*Blob) (x *extentInserter, err error) {
	x = &extentInserter{tx: tx, bulk: bulk, rows: rowInserter{tx: tx, into: `INSERT INTO extents (ino, file_offset, length, blob_hash, blob_offset) VALUES `, columns: 5}}
	if bulk {
		x.blobs, x.partly = blobs, make([]bool, len(blobs))
	}
	x.use, err = tx.Prepare(`UPDATE blobs SET flags = flags | ? WHERE hash = ? AND raw_len <> ?`)
	return x, err
}

// insert adds the extents of a file that has none. They are there after finish.
func (x *extentInserter) insert(ino int64, exts []Extent) error {
	for _, e := range exts {
		if err := x.rows.add(ino, e.FileOffset, e.Length, e.BlobHash, e.BlobOffset); err != nil {
			return err
		}
		if i, ok := slices.BinarySearchFunc(x.blobs, e.BlobHash, func(b *Blob, hash string) int { return cmp.Compare(b.Hash, hash) }); ok {
			x.partly[i] = x.partly[i] || x.blobs[i].RawLen != e.Length // that is quicker than asking the table
			continue
		}
		if _, err := x.use.Exec(blobPartlyUsed, e.BlobHash, e.Length); err != nil {
			return err
		}
	}
	return nil
}

func (x *extentInserter) finish() error {
	if err := x.rows.flush(); err != nil || !x.bulk {
		return err
	}
	if _, err := x.tx.Exec(`PRAGMA temp_store(DEFAULT)`); err != nil { // sorting can take more memory than there is
		return err
	}
	for _, create := range bulkIndexes {
		if _, err := x.tx.Exec(create); err != nil {
			return err
		}
	}
	for i, b := range x.blobs {
		if x.partly[i] {
			if _, err := x.use.Exec(blobPartlyUsed, b.Hash, -1); err != nil {
				return err
			}
		}
	}
	return nil
}

// SyncEntry is an entry with its place, for the sync engine.
type SyncEntry struct {
	Inode
	Parent int64
	Name   string
}

// Untold reports whether the sync engine has not heard of the content of a file that is in the cloud.
func (n *Inode) Untold() bool {
	return n.Kind == KindFile && n.HeadRev == "" && n.State != StateLocalDirty && n.State != StateLocalOnly
}

// SyncEntries returns all entries, a directory before what is in it.
func (s *Store) SyncEntries() ([]SyncEntry, error) {
	rows, err := s.rdb.Query(`SELECT d.parent_ino, d.name, ` + inodeColsI + ` FROM dents d JOIN inodes i ON d.child_ino = i.ino`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	children := make(map[int64][]SyncEntry)
	for rows.Next() {
		var e SyncEntry
		n, err := scanInode(prefixScanner{rows, []any{&e.Parent, &e.Name}})
		if err != nil {
			return nil, err
		}
		e.Inode = n
		children[e.Parent] = append(children[e.Parent], e)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := children[1]
	for i := 0; i < len(out); i++ {
		if out[i].Kind == KindDir {
			out = append(out, children[out[i].Ino]...)
			delete(children, out[i].Ino)
		}
	}
	return out, nil
}

type prefixScanner struct {
	rows   rowScanner
	prefix []any
}

func (p prefixScanner) Scan(dest ...any) error { return p.rows.Scan(append(p.prefix, dest...)...) }

// SaveSyncState replaces the saved state of the sync engine, and what was appended to it.
func (s *Store) SaveSyncState(key string, val []byte) error {
	return s.saveSyncKV(opSaveSyncKVPayload{Key: key, Value: val, Drop: key + "/"})
}

// AppendSyncState saves a change of that state. The changes are numbered.
func (s *Store) AppendSyncState(key string, n uint64, val []byte) error {
	return s.saveSyncKV(opSaveSyncKVPayload{Key: fmt.Sprintf("%s/%016x", key, n), Value: val})
}

// LoadSyncState returns the saved state, and the changes since then in their order. next is the number of
// the next one.
func (s *Store) LoadSyncState(key string) (val []byte, changes [][]byte, next uint64, err error) {
	if val, err = s.LoadSyncKV(key); err != nil {
		return nil, nil, 0, err
	}
	rows, err := s.rdb.Query(`SELECT key, value FROM sync_kv WHERE key > ? AND key < ? ORDER BY key`, key+"/", key+"0")
	if err != nil {
		return nil, nil, 0, err
	}
	defer rows.Close()
	for rows.Next() {
		var k string
		var v []byte
		if err := rows.Scan(&k, &v); err != nil {
			return nil, nil, 0, err
		}
		if _, err := fmt.Sscanf(k[len(key)+1:], "%x", &next); err != nil {
			return nil, nil, 0, err
		}
		next++
		changes = append(changes, v)
	}
	return val, changes, next, rows.Err()
}
