package dirsync

import (
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strings"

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
	staged   map[string]bool // files staged with pages in this scan
	limits   repackLimits
	budget   int64
}

func newPageStore(st *stateDB, folderID string, limits repackLimits) (*pageStore, error) {
	_, err := st.db.Exec(`DELETE FROM snapshot_pages_new WHERE folder_id = ?`, folderID)
	return &pageStore{st: st, folderID: folderID, staged: make(map[string]bool), limits: limits, budget: repackBudget}, err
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
	from := prev
	from.RelPath = rel
	if ino != 0 && (!isPaged(prev.ContentHash) || prev.InoID != ino || prev.DevID != dev) {
		// It may have been renamed.
		row := snapEntryRow{}
		err := p.st.db.QueryRow(`
			SELECT rel_path, size, content_hash, extents_json FROM snapshot_entries
			WHERE folder_id = ? AND ino_id = ? AND substr(content_hash, 1, 3) = 'p1:' AND dev_id = ? AND rel_path <> ? LIMIT 1`,
			p.folderID, int64(ino), int64(dev), rel).Scan(&row.RelPath, &row.Size, &row.ContentHash, &row.ExtentsJSON)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, nil, err
		}
		// What a file staged in this scan had can be replaced at any moment.
		if err == nil && !p.staged[row.RelPath] {
			from = row
		}
	}
	p.staged[rel] = true

	w := &pageWriter{store: p, rel: rel}
	pages = &filePages{all: from.RelPath != rel, reset: w.reset, put: w.put, repackLimits: p.limits, locate: p.locate, budget: &p.budget}
	if isPaged(from.ContentHash) {
		if exts, rawLen, err := hsync.DecodeExtents([]byte(from.ExtentsJSON)); err == nil {
			pages.base = newPageBase(exts, rawLen, from.Size, from.ContentHash, func(seg int64) ([]pageRow, error) {
				return p.rows(from.RelPath, seg)
			})
		}
	}
	finish = func() (pageUpdate, error) {
		if pages.base != nil && !pages.all {
			return pagesPatch, w.flush()
		}
		return pagesAll, w.flush()
	}
	return pages, finish, nil
}

func (p *pageStore) rows(rel string, from int64) ([]pageRow, error) {
	rows, err := p.st.db.Query(`
		SELECT seg, hashes FROM snapshot_pages
		WHERE folder_id = ? AND rel_path = ? AND seg >= ? ORDER BY seg LIMIT ?`, p.folderID, rel, from, pageRowsRead)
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
