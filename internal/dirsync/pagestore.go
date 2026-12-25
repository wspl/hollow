package dirsync

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/wspl/hollow/internal/meta"
	hsync "github.com/wspl/hollow/internal/sync"
)

// How many rows are read and written at once: 1024 for 256 MiB of a file. Tests change them.
var pageRowsRead, pageRowsWrite = 1024, 1024

// pageUpdate tells what committing an entry does to the stored page hashes of its file.
type pageUpdate uint8

const (
	pagesKeep  pageUpdate = iota // there are none
	pagesDrop                    // the file has none anymore
	pagesPatch                   // snapshot_pages_new has the segments that differ
	pagesAll                     // snapshot_pages_new has all segments
)

// pageStore keeps the page hashes of the files of a folder for the time of a scan. New hashes wait
// in snapshot_pages_new until the entry with the extents they belong to is committed.
type pageStore struct {
	st       *stateDB
	folderID string
	aside    map[string]bool // paths whose old pages are in asideFolder
	reading  string          // another path, whose pages are the base of the file that is being staged
	limits   repackLimits
	budget   int64
}

func newPageStore(st *stateDB, folderID string, limits repackLimits) (*pageStore, error) {
	p := &pageStore{st: st, folderID: folderID, aside: make(map[string]bool), limits: limits, budget: repackBudget}
	_, err := st.db.Exec(`DELETE FROM snapshot_pages_new WHERE folder_id = ?`, folderID)
	return p, errors.Join(err, p.dropAside())
}

// asideFolder and the ID of a folder are the folder where the pages of paths that now have another file
// stay until the scan ends. The scan may find the old file elsewhere: a log that was rotated, say.
const asideFolder = "//aside/"

// isBookkeeping reports whether a folder is not one of the user's.
func isBookkeeping(folderID string) bool {
	return folderID == restoredFolder || strings.HasPrefix(folderID, asideFolder)
}

// setAside keeps the pages of the entry that r is about to replace if another path may need them.
func (p *pageStore) setAside(tx *sql.Tx, r snapEntryRow) error {
	if r.Pages == pagesKeep || p.aside[r.RelPath] {
		return nil
	}
	res, err := tx.Exec(`
		INSERT OR REPLACE INTO snapshot_entries(folder_id, rel_path, bucket512, kind, size, dev_id, ino_id, content_hash, extents_json)
		SELECT ?1, rel_path, 0, kind, size, dev_id, ino_id, content_hash, extents_json FROM snapshot_entries
		WHERE folder_id = ?2 AND rel_path = ?3 AND substr(content_hash, 1, 3) = 'p1:' AND ino_id <> 0 AND (?4 OR ino_id <> ?5 OR dev_id <> ?6)`,
		asideFolder+p.folderID, p.folderID, r.RelPath, r.RelPath == p.reading, int64(r.InoID), int64(r.DevID))
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n == 0 {
		return err
	}
	p.aside[r.RelPath] = true
	_, err = tx.Exec(`INSERT OR REPLACE INTO snapshot_pages SELECT ?1, rel_path, seg, hashes FROM snapshot_pages WHERE folder_id = ?2 AND rel_path = ?3`,
		asideFolder+p.folderID, p.folderID, r.RelPath)
	return err
}

// dropAside is for the end of the scan, and for what one that was cut off has left.
func (p *pageStore) dropAside() error {
	return p.st.inTx(func(tx *sql.Tx) error {
		for _, table := range []string{"snapshot_pages", "snapshot_entries"} {
			if _, err := tx.Exec(`DELETE FROM `+table+` WHERE folder_id = ?`, asideFolder+p.folderID); err != nil {
				return err
			}
		}
		return nil
	})
}

func (p *pageStore) locate(hash string) (at blobPlace, ok bool) {
	var length int64
	err := p.st.db.QueryRow(`SELECT pack_id, pack_offset, enc_len FROM snapshot_blobs WHERE hash = ?`, hash).Scan(&at.pack, &at.start, &length)
	at.end = at.start + length
	return at, err == nil
}

func isPaged(contentHash string) bool { return strings.HasPrefix(contentHash, pageSumPrefix) }

// open prepares staging rel with pages. prev is its last version, if any. finish is called when it
// has been staged and returns what the entry has to be committed with.
func (p *pageStore) open(rel string, dev, ino uint64, prev snapEntryRow) (pages *filePages, finish func() (pageUpdate, error), err error) {
	from, folder := prev, p.folderID
	from.RelPath = rel
	p.reading = ""
	if !isPaged(prev.ContentHash) || prev.InoID != ino || prev.DevID != dev {
		row, in, err := p.elsewhere(rel, dev, ino)
		if err != nil {
			return nil, nil, err
		}
		if row != nil && (in != restoredFolder || !isPaged(prev.ContentHash)) {
			from, folder = *row, in
			if in == p.folderID {
				p.reading = from.RelPath
			}
		}
	}

	w := &pageWriter{store: p, rel: rel}
	pages = &filePages{all: folder != p.folderID || from.RelPath != rel, reset: w.reset, put: w.put, repackLimits: p.limits, locate: p.locate, budget: &p.budget}
	if isPaged(from.ContentHash) {
		if exts, rawLen, err := hsync.DecodeExtents([]byte(from.ExtentsJSON)); err == nil {
			pages.base = newPageBase(exts, rawLen, from.Size, from.ContentHash, func(seg int64) ([]pageRow, error) {
				if folder == p.folderID && from.RelPath != rel && p.aside[from.RelPath] {
					folder = asideFolder + p.folderID // its entry was replaced since
				}
				return p.rows(folder, from.RelPath, seg)
			})
		}
	}
	finish = func() (pageUpdate, error) {
		p.reading = ""
		if pages.base != nil && !pages.all {
			return pagesPatch, w.flush()
		}
		return pagesAll, w.flush()
	}
	return pages, finish, nil
}

// elsewhere returns the entry with pages of a file that had another path than rel, or was restored, and
// the folder it is in. Without one, it returns nil.
func (p *pageStore) elsewhere(rel string, dev, ino uint64) (row *snapEntryRow, folder string, err error) {
	if ino == 0 {
		return nil, "", nil
	}
	for _, folder := range []string{p.folderID, asideFolder + p.folderID, restoredFolder} {
		not := rel
		if folder != p.folderID {
			not = ""
		}
		if row, err := p.sameFile(folder, not, dev, ino); row != nil || err != nil {
			return row, folder, err
		}
	}
	return nil, "", nil
}

// sameFile returns the entry with pages of a file that has another path than rel, or nil.
func (p *pageStore) sameFile(folderID, rel string, dev, ino uint64) (*snapEntryRow, error) {
	row := &snapEntryRow{}
	err := p.st.db.QueryRow(`
		SELECT rel_path, size, content_hash, extents_json FROM snapshot_entries
		WHERE folder_id = ? AND ino_id = ? AND substr(content_hash, 1, 3) = 'p1:' AND dev_id = ? AND rel_path <> ? LIMIT 1`,
		folderID, int64(ino), int64(dev), rel).Scan(&row.RelPath, &row.Size, &row.ContentHash, &row.ExtentsJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return row, err
}

// restoredFolder is the folder of the entries that restores leave behind: files with pages, by their
// absolute path. The first backup of a restored database is then as small as any other.
const restoredFolder = "//restored"

// rememberRestored stores the pages of a file that has just been restored.
func (m *Manager) rememberRestored(ctx context.Context, path string, ent hsync.BackupEntry, blobs map[string]hsync.BlobRecord) error {
	f, err := openShared(path)
	if err != nil {
		return err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return err
	}
	dev, ino := getFileIdentity(path, fi)
	if ino == 0 {
		return nil
	}
	rawLen := make(map[string]int64)
	for _, ex := range ent.Extents {
		rawLen[ex.BlobHash] = blobs[ex.BlobHash].RawLen
	}
	extents, err := encodeExtents(ent.Extents, rawLen)
	if err != nil {
		return err
	}
	p := &pageStore{st: m.state, folderID: restoredFolder}
	w := &pageWriter{store: p, rel: path, dirty: true}
	if err := w.reset(); err != nil {
		return err
	}
	sum := newPageSum(ent.Size)
	var hashes []byte
	if err := eachSegment(ctx, f, ent.Size, func(seg int64, data []byte) error {
		hashes = hashPages(hashes, data)
		sum.add(seg, hashes)
		return w.put(seg, hashes)
	}); err != nil {
		return err
	}
	if err := w.flush(); err != nil {
		return err
	}
	if sum.String() != ent.ContentHash {
		return nil // something is writing to it already
	}
	return m.state.inTx(func(tx *sql.Tx) error {
		if _, err := tx.Exec(`
			INSERT OR REPLACE INTO snapshot_entries(folder_id, rel_path, bucket512, kind, size, dev_id, ino_id, content_hash, extents_json)
			VALUES(?,?,0,?,?,?,?,?,?)`,
			restoredFolder, path, int(meta.KindFile), ent.Size, int64(dev), int64(ino), ent.ContentHash, extents); err != nil {
			return err
		}
		return p.commit(tx, path, pagesAll)
	})
}

// forgetRestored drops what restores have left for files that are gone, and for those below a
// folder, once it is backed up.
func (s *stateDB) forgetRestored(dir string) error {
	var paths []string
	if err := s.eachString(`SELECT rel_path FROM snapshot_entries WHERE folder_id = ?`, func(p string) {
		if rel, err := filepath.Rel(dir, p); err == nil && filepath.IsLocal(rel) {
			paths = append(paths, p)
		} else if _, err := os.Lstat(p); os.IsNotExist(err) {
			paths = append(paths, p)
		}
	}, restoredFolder); err != nil || len(paths) == 0 {
		return err
	}
	return s.dropEntries(restoredFolder, paths)
}

func (p *pageStore) rows(folderID, rel string, from int64) ([]pageRow, error) {
	rows, err := p.st.db.Query(`
		SELECT seg, hashes FROM snapshot_pages
		WHERE folder_id = ? AND rel_path = ? AND seg >= ? ORDER BY seg LIMIT ?`, folderID, rel, from, pageRowsRead)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []pageRow
	for rows.Next() {
		var r pageRow
		if err := rows.Scan(&r.seg, &r.hashes); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// commit applies the update of a file together with its entry.
func (p *pageStore) commit(tx *sql.Tx, rel string, u pageUpdate) error {
	var steps []string
	if u == pagesDrop || u == pagesAll {
		steps = append(steps, `DELETE FROM snapshot_pages WHERE folder_id = ?1 AND rel_path = ?2`)
	}
	if u == pagesPatch {
		steps = append(steps, `DELETE FROM snapshot_pages WHERE folder_id = ?1 AND rel_path = ?2 AND seg IN (
			SELECT seg FROM snapshot_pages_new WHERE folder_id = ?1 AND rel_path = ?2 AND length(hashes) = 0)`)
	}
	if u == pagesPatch || u == pagesAll {
		steps = append(steps, `INSERT OR REPLACE INTO snapshot_pages
			SELECT folder_id, rel_path, seg, hashes FROM snapshot_pages_new WHERE folder_id = ?1 AND rel_path = ?2 AND length(hashes) > 0`)
	}
	if u != pagesKeep {
		steps = append(steps, `DELETE FROM snapshot_pages_new WHERE folder_id = ?1 AND rel_path = ?2`)
	}
	for _, q := range steps {
		if _, err := tx.Exec(q, p.folderID, rel); err != nil {
			return err
		}
	}
	return nil
}

// deleteGone deletes the page hashes of entries that the scan with number gen has not seen.
func (p *pageStore) deleteGone(tx *sql.Tx, gen int64) error {
	_, err := tx.Exec(`
		DELETE FROM snapshot_pages WHERE folder_id = ?1 AND rel_path IN (
			SELECT rel_path FROM snapshot_entries WHERE folder_id = ?1 AND gen < ?2 AND substr(content_hash, 1, 3) = 'p1:')`,
		p.folderID, gen)
	return err
}

// pageWriter writes the new page hashes of a file.
type pageWriter struct {
	store *pageStore
	rel   string
	rows  []pageRow
	dirty bool
}

func (w *pageWriter) reset() error {
	w.rows = nil
	if !w.dirty {
		return nil
	}
	w.dirty = false
	_, err := w.store.st.db.Exec(`DELETE FROM snapshot_pages_new WHERE folder_id = ? AND rel_path = ?`, w.store.folderID, w.rel)
	return err
}

func (w *pageWriter) put(seg int64, hashes []byte) error {
	if isAllZero(hashes) {
		hashes = []byte{}
	}
	w.rows = append(w.rows, pageRow{seg, slices.Clone(hashes)})
	if len(w.rows) >= pageRowsWrite {
		return w.flush()
	}
	return nil
}

func (w *pageWriter) flush() error {
	if len(w.rows) == 0 {
		return nil
	}
	w.dirty = true
	tx, err := w.store.st.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	stmt, err := tx.Prepare(`INSERT OR REPLACE INTO snapshot_pages_new(folder_id, rel_path, seg, hashes) VALUES(?,?,?,?)`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	for _, r := range w.rows {
		if _, err := stmt.Exec(w.store.folderID, w.rel, r.seg, r.hashes); err != nil {
			return err
		}
	}
	w.rows = w.rows[:0]
	return tx.Commit()
}

// encodeExtents returns the value of extents_json. rawLen is given for files with pages; all others
// use every blob as a whole, and their list stays readable for older versions of hollow.
func encodeExtents(exts []hsync.ExtentRef, rawLen map[string]int64) (string, error) {
	if len(exts) == 0 && rawLen == nil {
		return "", nil
	}
	var b []byte
	var err error
	if rawLen != nil {
		b, err = hsync.EncodeExtents(exts, rawLen)
	} else {
		b, err = json.Marshal(exts)
	}
	return string(b), err
}

func decodeExtents(s string) ([]hsync.ExtentRef, error) {
	if s == "" {
		return nil, nil
	}
	if s[0] == '[' {
		var exts []hsync.ExtentRef
		err := json.Unmarshal([]byte(s), &exts)
		return exts, err
	}
	exts, _, err := hsync.DecodeExtents([]byte(s))
	return exts, err
}
