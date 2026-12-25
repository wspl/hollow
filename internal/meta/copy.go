package meta

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

// CopyFile makes parentIno/name a file or symbolic link of its own that is like ino. If the content of ino
// is not in the cloud, staged is the name of a copy in the staging directory, which has size bytes. With
// instead, parentIno/name may be there as another name of ino, and the copy takes its place.
func (s *Store) CopyFile(ino, parentIno int64, name, staged string, size int64, instead bool) (*Inode, error) {
	if name == "" || name == "." || name == ".." || strings.ContainsRune(name, '/') {
		return nil, fmt.Errorf("invalid name %q", name)
	}
	tx, err := s.wdb.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	var parentKind InodeKind
	if err := tx.QueryRow(`SELECT kind FROM inodes WHERE ino = ?`, parentIno).Scan(&parentKind); errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	} else if err != nil {
		return nil, err
	} else if parentKind != KindDir {
		return nil, ErrNotDir
	}
	var existing int64
	err = tx.QueryRow(`SELECT child_ino FROM dents WHERE parent_ino = ? AND name = ?`, parentIno, name).Scan(&existing)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	if instead && existing != ino {
		return nil, ErrNotFound
	}
	if !instead && existing != 0 {
		return nil, ErrExists
	}

	n, err := scanInode(tx.QueryRow(`SELECT `+inodeCols+` FROM inodes WHERE ino = ?`, ino))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	local := n.State == StateLocalDirty || n.State == StateLocalOnly
	switch {
	case n.Kind == KindDir:
		return nil, ErrIsDir
	case n.Kind != KindFile:
	case staged != "":
		if !local {
			n.State = StateLocalDirty
		}
		n.Size, n.LocalPath, n.DirtyGen = size, staged, 1
	case local:
		return nil, fmt.Errorf("the content of inode %d is not in the cloud", ino)
	}
	now := time.Now().UnixNano()
	n.CtimeNS, n.ClosedAtNS, n.Nlink = now, now, 1
	n.ObjID, n.MergedObjs, n.HeadRev, n.BaseRev, n.ConflictRev, n.ConflictKind = newObjID(), "", "", "", "", ""
	res, err := tx.Exec(`INSERT INTO inodes (kind, mode, size, mtime_ns, ctime_ns, state, pinned, evict_on_sync, target, local_path, dirty_gen, closed_at_ns, obj_id)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		n.Kind, n.Mode, n.Size, n.MtimeNS, n.CtimeNS, n.State, n.Pinned, n.EvictOnSync, n.Target, n.LocalPath, n.DirtyGen, n.ClosedAtNS, n.ObjID)
	if err != nil {
		return nil, err
	}
	if n.Ino, err = res.LastInsertId(); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(`INSERT OR REPLACE INTO dents (parent_ino, name, child_ino) VALUES (?, ?, ?)`, parentIno, name, n.Ino); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(`UPDATE inodes SET mtime_ns = ?, ctime_ns = ? WHERE ino = ?`, now, now, parentIno); err != nil {
		return nil, err
	}
	var extents []Extent
	if n.Kind == KindFile && staged == "" {
		if _, err := tx.Exec(`INSERT INTO extents (ino, file_offset, length, blob_hash, blob_offset)
			SELECT ?, file_offset, length, blob_hash, blob_offset FROM extents WHERE ino = ?`, n.Ino, ino); err != nil {
			return nil, err
		}
		if s.oplogEnabled.Load() && !instead {
			if extents, err = extentsOfTx(tx, n.Ino); err != nil {
				return nil, err
			}
		}
	}
	if instead {
		err = s.markForceBaseTx(tx)
	} else if staged == "" {
		err = s.appendOplogTx(tx, opCommitPack, opCommitPackPayload{
			Files:       []opCommittedFile{{Inode: toOplogInode(n), Dents: []opDentRef{{ParentIno: parentIno, Name: name}}, Extents: extents}},
			ParentTimes: []opInodeTime{{Ino: parentIno, MtimeNS: now, CtimeNS: now}},
		})
	}
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &n, nil
}

func extentsOfTx(tx *sql.Tx, ino int64) ([]Extent, error) {
	rows, err := tx.Query(`SELECT file_offset, length, blob_hash, blob_offset FROM extents WHERE ino = ? ORDER BY file_offset`, ino)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Extent
	for rows.Next() {
		var e Extent
		if err := rows.Scan(&e.FileOffset, &e.Length, &e.BlobHash, &e.BlobOffset); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// StagedNames returns the names of the staged files of all inodes that begin with prefix.
func (s *Store) StagedNames(prefix string) (map[string]bool, error) {
	rows, err := s.rdb.Query(`SELECT local_path FROM inodes WHERE state IN (?, ?) AND substr(local_path, 1, ?) = ?`,
		StateLocalDirty, StateLocalOnly, len(prefix), prefix)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]bool)
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		out[name] = true
	}
	return out, rows.Err()
}

// SecondNames returns the entries whose file or symbolic link has another name before them.
func (s *Store) SecondNames() ([]SyncEntry, error) {
	rows, err := s.rdb.Query(`SELECT d.parent_ino, d.name, ` + inodeColsI + `
		FROM (SELECT child_ino FROM dents GROUP BY child_ino HAVING COUNT(*) > 1) m
		JOIN dents d ON d.child_ino = m.child_ino JOIN inodes i ON i.ino = m.child_ino
		ORDER BY d.child_ino, d.parent_ino, d.name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SyncEntry
	last := int64(0)
	for rows.Next() {
		var e SyncEntry
		if e.Inode, err = scanInode(prefixScanner{rows, []any{&e.Parent, &e.Name}}); err != nil {
			return nil, err
		}
		if e.Ino == last {
			out = append(out, e)
		}
		last = e.Ino
	}
	return out, rows.Err()
}
