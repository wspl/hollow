package dirsync

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/fswalk"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/names"
	hsync "github.com/wspl/hollow/internal/sync"
)

const (
	snapOnlySeenBatchSize   = 4000
	snapOnlyUpsertBatchSize = 2000
)

type snapEntryRow struct {
	RelPath     string
	Bucket512   int
	Gen         int64
	Kind        meta.InodeKind
	Mode        uint32
	Size        int64
	MtimeNS     int64
	DevID       uint64
	InoID       uint64
	ContentHash string
	Target      string
	ExtentsJSON string
	SQLiteStamp string
	Pages       pageUpdate
	PackSeq     uint64 // highest pack sequence referenced; committed to SQLite only once watermark >= PackSeq
}

type snapShardRow struct {
	ShardIdx   int
	ShardHash  string
	FileCount  int
	DirCount   int
	TotalBytes int64
}

type sqlitePackSink struct {
	state    *stateDB
	deviceID string
	hasStmt  *sql.Stmt
}

func newSQLitePackSink(state *stateDB, deviceID string) (*sqlitePackSink, error) {
	stmt, err := state.db.Prepare(`SELECT 1 FROM snapshot_blobs WHERE hash = ? LIMIT 1`)
	if err != nil {
		return nil, err
	}
	return &sqlitePackSink{state: state, deviceID: deviceID, hasStmt: stmt}, nil
}

func (s *sqlitePackSink) Close() {
	if s != nil && s.hasStmt != nil {
		_ = s.hasStmt.Close()
	}
}

func (s *sqlitePackSink) CanDedupBlob(hashHex string) bool {
	var one int
	return s.hasStmt.QueryRow(hashHex).Scan(&one) == nil
}

func (s *sqlitePackSink) DeviceID() string { return s.deviceID }

func (s *sqlitePackSink) RegisterPack(rec hsync.PackRecord) error {
	tx, err := s.state.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.Exec(
		`INSERT OR REPLACE INTO snapshot_packs(pack_id, remote_id, size, created_ns) VALUES(?,?,?,?)`,
		rec.PackID, rec.RemoteID, rec.Size, rec.CreatedNS,
	); err != nil {
		return err
	}
	stmt, err := tx.Prepare(
		`INSERT OR IGNORE INTO snapshot_blobs(hash, pack_id, remote_id, pack_offset, enc_len, raw_len, flags) VALUES(?,?,?,?,?,?,?)`,
	)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for _, br := range rec.Blobs {
		if _, err := stmt.Exec(br.Hash, br.PackID, br.RemoteID, br.PackOffset, br.EncLen, br.RawLen, int(br.Flags)); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// syncSnapshotOnlyFolder streams a local directory directly into SQLite baseline + deduplicated
// encrypted packs + Version-2 Merkle-sharded BackupSnapshot with bounded O(1-shard) RAM
// (~30-80 MiB even at 200K-1M+ files), bypassing the in-memory CRDT DAG entirely.
func (m *Manager) syncSnapshotOnlyFolder(ctx context.Context, fc FolderConfig, opts SyncOptions) (FolderReport, error) {
	rep := FolderReport{
		FolderID:     fc.ID,
		LocalDir:     fc.LocalDir,
		RemotePrefix: fc.RemotePrefix,
		Mode:         fc.Mode,
		BackupPolicy: fc.BackupPolicy,
	}

	if fc.PreHook != "" {
		if err := runFolderHook(ctx, fc, "pre", fc.PreHook, m.cfg.HookTimeout); err != nil {
			return rep, fmt.Errorf("folder %s: %w", fc.ID, err)
		}
	}

	scanErr := m.backUpFolder(ctx, fc, opts, &rep)

	var postErr error
	if fc.PostHook != "" {
		postErr = runFolderHook(ctx, fc, "post", fc.PostHook, m.cfg.HookTimeout)
	}
	if scanErr != nil {
		return rep, scanErr
	}
	if postErr != nil {
		return rep, fmt.Errorf("folder %s: %w", fc.ID, postErr)
	}
	return rep, nil
}

// runSnapshotOnlyCore scans a folder once and publishes a snapshot if it has changed.
func (m *Manager) runSnapshotOnlyCore(ctx context.Context, fc FolderConfig, opts SyncOptions, rep *FolderReport) error {
	source, err := m.openBackupSource(fc, func(yield func(string) bool) error {
		return m.state.eachSnapshotFile(fc.ID, yield)
	})
	if err != nil {
		return err
	}

	var curGen int64 = 1
	if rawGen, _ := m.state.LoadKV(kvSnapGenPfx + fc.ID); len(rawGen) > 0 {
		if g, err := strconv.ParseInt(string(rawGen), 10, 64); err == nil && g >= 1 {
			curGen = g + 1
		}
	}
	// Now, not at the end: a scan that fails leaves entries with its number behind. With the same
	// number, the next one would take those deleted in the meantime for files it has seen.
	if err := m.state.SaveKV(kvSnapGenPfx+fc.ID, []byte(strconv.FormatInt(curGen, 10))); err != nil {
		return err
	}

	// If a prior run crashed or was canceled after committing some packs/entries to SQLite
	// but before publishing the Merkle snapshot, force a streaming shard verification pass
	// (still O(1-shard) RAM and deduplicated against already-uploaded cloud shards).
	prevInterrupted := false
	if rawIP, _ := m.state.LoadKV(kvSnapInProgressPfx + fc.ID); string(rawIP) == "1" {
		prevInterrupted = true
	}
	if err := m.state.SaveKV(kvSnapInProgressPfx+fc.ID, []byte("1")); err != nil {
		return err
	}

	var lastScanNS int64
	if rawTS, _ := m.state.LoadKV(kvLastScanPfx + fc.ID); len(rawTS) > 0 {
		if v, err := strconv.ParseInt(string(rawTS), 10, 64); err == nil {
			lastScanNS = v
		}
	}
	scanStartNS := m.cfg.NowFn().UnixNano()

	sink, err := newSQLitePackSink(m.state, m.eng.DeviceID())
	if err != nil {
		return err
	}
	defer sink.Close()

	// Pass nil blobCache so backing up 1M files does not create 1M extra local cache files.
	batcher := newPackBatcherWithSink(m.cfg, sink, m.backend, nil)
	defer batcher.Abort()

	pageStore, err := newPageStore(m.state, fc.ID, m.cfg.repackLimits())
	if err != nil {
		return err
	}

	lookupStmt, err := m.state.db.Prepare(`
		SELECT kind, mode, size, mtime_ns, dev_id, ino_id, content_hash, target, extents_json, sqlite_stamp
		FROM snapshot_entries WHERE folder_id = ? AND rel_path = ?`)
	if err != nil {
		return err
	}
	defer lookupStmt.Close()

	var (
		pendingUpserts []snapEntryRow
		pendingSeen    []string
		dirtyBuckets   [512]bool
		anyDirty       bool
	)

	flushSeen := func() error {
		if len(pendingSeen) == 0 {
			return nil
		}
		tx, err := m.state.db.Begin()
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()
		stmt, err := tx.Prepare(`UPDATE snapshot_entries SET gen = ? WHERE folder_id = ? AND rel_path = ?`)
		if err != nil {
			return err
		}
		for _, rel := range pendingSeen {
			if _, err := stmt.Exec(curGen, fc.ID, rel); err != nil {
				_ = stmt.Close()
				return err
			}
		}
		_ = stmt.Close()
		if err := tx.Commit(); err != nil {
			return err
		}
		pendingSeen = pendingSeen[:0]
		return nil
	}

	flushUpsertsUpTo := func(maxSeq uint64, flushAll bool) error {
		if len(pendingUpserts) == 0 {
			return nil
		}
		var toCommit, keep []snapEntryRow
		if flushAll {
			toCommit = pendingUpserts
		} else {
			for _, r := range pendingUpserts {
				if r.PackSeq <= maxSeq {
					toCommit = append(toCommit, r)
				} else {
					keep = append(keep, r)
				}
			}
		}
		if len(toCommit) == 0 {
			return nil
		}
		tx, err := m.state.db.Begin()
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()
		stmt, err := tx.Prepare(`
			INSERT OR REPLACE INTO snapshot_entries(
				folder_id, rel_path, bucket512, gen, kind, mode, size, mtime_ns,
				dev_id, ino_id, content_hash, target, extents_json, sqlite_stamp
			) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)`)
		if err != nil {
			return err
		}
		for _, r := range toCommit {
			if err := pageStore.setAside(tx, r); err != nil {
				_ = stmt.Close()
				return err
			}
			if _, err := stmt.Exec(
				fc.ID, r.RelPath, r.Bucket512, r.Gen, int(r.Kind), int64(r.Mode),
				r.Size, r.MtimeNS, int64(r.DevID), int64(r.InoID),
				r.ContentHash, r.Target, r.ExtentsJSON, r.SQLiteStamp,
			); err != nil {
				_ = stmt.Close()
				return err
			}
			if err := pageStore.commit(tx, r.RelPath, r.Pages); err != nil {
				_ = stmt.Close()
				return err
			}
		}
		_ = stmt.Close()
		if err := tx.Commit(); err != nil {
			return err
		}
		if flushAll {
			pendingUpserts = pendingUpserts[:0]
		} else {
			pendingUpserts = keep
		}
		return nil
	}
	flushUpserts := func() error {
		return flushUpsertsUpTo(0, true)
	}

	// Crash-safety invariant: commit staged entries ONLY AFTER every pack <= row.PackSeq is durably
	// uploaded and registered in snapshot_packs + snapshot_blobs!
	batcher.onWatermark = func(wm uint64) error {
		return flushUpsertsUpTo(wm, false)
	}
	batcher.onFlushed = func() error {
		return flushUpserts()
	}

	matcher := loadFolderIgnoreMatcher(fc)
	if matcher.err != nil {
		return matcher.err
	}
	matcher.skipped = make(map[int]*SkippedPaths)
	useSQLite := fc.UseSQLiteConsistent()

	closed := make(closedPaths)
	walkErr := fswalk.WalkDirChunked(fc.LocalDir, fswalk.DefaultChunkSize, func(abs string, d fs.DirEntry, werr error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if werr != nil {
			rel, err := filepath.Rel(fc.LocalDir, abs)
			switch {
			case os.IsNotExist(werr):
				return nil
			case err != nil || rel == ".":
				return werr
			}
			closed[names.FromDisk(filepath.ToSlash(rel))] = werr
			return nil
		}
		if abs == fc.LocalDir {
			return nil
		}
		relNative, err := filepath.Rel(fc.LocalDir, abs)
		if err != nil {
			return err
		}
		rel := names.FromDisk(filepath.ToSlash(relNative))
		name := path.Base(rel)
		if matcher.skip(name, rel, d.IsDir()) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}

		fi, err := os.Lstat(abs)
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			if dir := parentRel(rel); dir != "" && errors.Is(err, os.ErrPermission) {
				rel = dir // may be listed, but not entered
			}
			closed[rel] = err
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}

		// Skip SQLite journal siblings (-wal/-shm/-journal) when consistent SQLite backup is active.
		if useSQLite && fi.Mode().IsRegular() {
			if baseRel, isSib := sqliteSiblingBase(rel); isSib {
				baseAbs := names.Join(fc.LocalDir, baseRel)
				if bfi, serr := os.Stat(baseAbs); serr == nil && bfi.Mode().IsRegular() && isSQLiteFile(baseAbs, bfi.Size()) {
					return nil
				}
			}
		}

		var kind meta.InodeKind
		var target string
		switch {
		case fi.Mode()&os.ModeSymlink != 0:
			kind = meta.KindSymlink
			t, rerr := os.Readlink(abs)
			if rerr != nil {
				if !os.IsNotExist(rerr) {
					closed[rel] = rerr
				}
				return nil
			}
			target = names.FromDisk(t)
		case fi.IsDir():
			kind = meta.KindDir
		case fi.Mode().IsRegular():
			kind = meta.KindFile
		default:
			matcher.skipSpecial(rel)
			return nil
		}

		mode := uint32(fi.Mode().Perm())
		if runtime.GOOS == "windows" && kind == meta.KindFile {
			mode = 0o644
		}
		devID, inoID := getFileIdentity(abs, fi)
		mtimeNS := fi.ModTime().UnixNano()
		size := fi.Size()
		if kind == meta.KindDir {
			size = 0
		} else if kind == meta.KindSymlink {
			size = int64(len(target))
		}

		// Point lookup in SQLite baseline (0 full-tree map in RAM!).
		var (
			hasPrev    bool
			prevKind   int
			prevMode   int64
			prevSize   int64
			prevMtime  int64
			prevDev    int64
			prevIno    int64
			prevHash   string
			prevTarget string
			prevExt    string
			prevSQLSt  string
		)
		if serr := lookupStmt.QueryRow(fc.ID, rel).Scan(
			&prevKind, &prevMode, &prevSize, &prevMtime, &prevDev, &prevIno,
			&prevHash, &prevTarget, &prevExt, &prevSQLSt,
		); serr == nil {
			hasPrev = true
		} else if serr != sql.ErrNoRows {
			return serr
		}
		pagesUpdate := pagesKeep
		if isPaged(prevHash) {
			pagesUpdate = pagesDrop
		}

		// Fast skip for unchanged directories & symlinks.
		if kind == meta.KindDir {
			if hasPrev && meta.InodeKind(prevKind) == meta.KindDir && uint32(prevMode) == mode {
				pendingSeen = append(pendingSeen, rel)
				if len(pendingSeen) >= snapOnlySeenBatchSize {
					return flushSeen()
				}
				return nil
			}
			b512 := hsync.MerkleShardBucket512(rel)
			dirtyBuckets[b512] = true
			anyDirty = true
			if !hasPrev {
				rep.LocalCreated++
			} else {
				rep.LocalModified++
			}
			pendingUpserts = append(pendingUpserts, snapEntryRow{
				RelPath:   rel,
				Bucket512: b512,
				Gen:       curGen,
				Kind:      meta.KindDir,
				Mode:      mode,
				MtimeNS:   mtimeNS,
				DevID:     devID,
				InoID:     inoID,
				Pages:     pagesUpdate,
			})
			if len(pendingUpserts) >= snapOnlyUpsertBatchSize && !batcher.HasUncommitted() {
				return flushUpserts()
			}
			return nil
		}

		if kind == meta.KindSymlink {
			if hasPrev && meta.InodeKind(prevKind) == meta.KindSymlink && prevTarget == target {
				pendingSeen = append(pendingSeen, rel)
				if len(pendingSeen) >= snapOnlySeenBatchSize {
					return flushSeen()
				}
				return nil
			}
			b512 := hsync.MerkleShardBucket512(rel)
			dirtyBuckets[b512] = true
			anyDirty = true
			if !hasPrev {
				rep.LocalCreated++
			} else {
				rep.LocalModified++
			}
			pendingUpserts = append(pendingUpserts, snapEntryRow{
				RelPath:     rel,
				Bucket512:   b512,
				Gen:         curGen,
				Kind:        meta.KindSymlink,
				Mode:        0o777,
				Size:        size,
				MtimeNS:     mtimeNS,
				DevID:       devID,
				InoID:       inoID,
				ContentHash: hsync.ContentFingerprint(meta.KindSymlink, 0, target, nil),
				Target:      target,
				Pages:       pagesUpdate,
			})
			if len(pendingUpserts) >= snapOnlyUpsertBatchSize && !batcher.HasUncommitted() {
				return flushUpserts()
			}
			return nil
		}

		// Regular file: check live SQLite fast-path or standard (size, mtime, dev, ino, mode) fast-path.
		isSQLite := useSQLite && (prevSQLSt != "" || isSQLiteFile(abs, size))
		var curSQLStamp string
		if isSQLite {
			if !isSQLiteFile(abs, size) {
				isSQLite = false
			} else {
				curSQLStamp, mtimeNS = sqliteSourceStamp(abs, size, mtimeNS)
				if hasPrev && meta.InodeKind(prevKind) == meta.KindFile && prevSQLSt == curSQLStamp && uint32(prevMode) == mode {
					pendingSeen = append(pendingSeen, rel)
					if len(pendingSeen) >= snapOnlySeenBatchSize {
						return flushSeen()
					}
					return nil
				}
			}
		} else if hasPrev && meta.InodeKind(prevKind) == meta.KindFile &&
			prevSize == size && prevMtime == mtimeNS &&
			uint64(prevDev) == devID && uint64(prevIno) == inoID &&
			uint32(prevMode) == mode && !isRacyMtime(mtimeNS, lastScanNS, scanStartNS) {
			pendingSeen = append(pendingSeen, rel)
			if len(pendingSeen) >= snapOnlySeenBatchSize {
				return flushSeen()
			}
			return nil
		}

		// File is new or modified.
		var (
			exts        []hsync.ExtentRef
			contentHash string
			stagedSize  int64
			stagedMT    int64
			stageErr    error
			pages       *filePages
			finishPages func() (pageUpdate, error)
		)
		// Most large files never change, and a list of page hashes would be 0.4 % of their size.
		inPages := size > segmentSize && (isSQLite || hasPrev && meta.InodeKind(prevKind) == meta.KindFile)
		if size > segmentSize && !inPages {
			// Unless it has only been renamed, or restored.
			row, _, err := pageStore.elsewhere(rel, devID, inoID)
			if err != nil {
				return err
			}
			inPages = row != nil
		}
		if inPages {
			if pages, finishPages, err = pageStore.open(rel, devID, inoID, snapEntryRow{
				Size: prevSize, DevID: uint64(prevDev), InoID: uint64(prevIno), ContentHash: prevHash, ExtentsJSON: prevExt,
			}); err != nil {
				return err
			}
		}
		if isSQLite {
			exts, contentHash, stagedSize, stageErr = batcher.StageDatabase(ctx, abs, rel, rep, pages)
			stagedMT = mtimeNS
			if isSQLiteNotADB(stageErr) {
				isSQLite = false
				curSQLStamp = ""
			}
		}
		if !isSQLite {
			exts, contentHash, stagedSize, stagedMT, stageErr = batcher.StageFile(ctx, abs, rel, pages)
		}
		if stageErr != nil {
			if rep.putOffFile(rel, abs, stageErr, hasPrev) {
				if hasPrev {
					pendingSeen = append(pendingSeen, rel)
				}
				return nil
			}
			return fmt.Errorf("stage %s: %w", rel, stageErr)
		}

		var rawLen map[string]int64
		if pages != nil {
			if pages.fingerprint != "" && pages.fingerprint == prevHash {
				contentHash = prevHash // the content is the same: no reason for a new snapshot
			} else {
				rawLen = pages.rawLen
				if pagesUpdate, err = finishPages(); err != nil {
					return err
				}
			}
		}
		extJSON, err := encodeExtents(exts, rawLen)
		if err != nil {
			return fmt.Errorf("stage %s: %w", rel, err)
		}
		b512 := hsync.MerkleShardBucket512(rel)
		if !hasPrev {
			rep.LocalCreated++
			dirtyBuckets[b512] = true
			anyDirty = true
		} else if prevHash != contentHash || uint32(prevMode) != mode || prevSize != stagedSize || prevExt != extJSON {
			rep.LocalModified++
			dirtyBuckets[b512] = true
			anyDirty = true
		}

		pendingUpserts = append(pendingUpserts, snapEntryRow{
			RelPath:     rel,
			Bucket512:   b512,
			Gen:         curGen,
			Kind:        meta.KindFile,
			Mode:        mode,
			Size:        stagedSize,
			MtimeNS:     stagedMT,
			DevID:       devID,
			InoID:       inoID,
			ContentHash: contentHash,
			ExtentsJSON: extJSON,
			SQLiteStamp: curSQLStamp,
			Pages:       pagesUpdate,
			PackSeq:     batcher.LastTouchedSeq(),
		})
		if len(pendingUpserts)%snapOnlyUpsertBatchSize == 0 {
			if err := batcher.DrainReady(); err != nil {
				return err
			}
		}
		if len(pendingUpserts) >= snapOnlyUpsertBatchSize && !batcher.HasUncommitted() {
			if err := flushUpserts(); err != nil {
				return err
			}
		} else if len(pendingUpserts) >= 65536 {
			// Cap in-memory pendingUpserts at 64K entries (~12 MiB, > 2 concurrent 16K-blob packs)
			// so 2-way async pack uploads never stall while keeping RAM tightly bounded for 1M+ file scans.
			if err := batcher.Flush(ctx); err != nil {
				return err
			}
		}
		return nil
	})
	if walkErr != nil {
		return fmt.Errorf("scan %s (%s): %w", fc.ID, fc.LocalDir, walkErr)
	}
	if err := confirmBackupSource(fc, source); err != nil {
		return err
	}

	// Flush final partial pack BEFORE committing its pending entries!
	if err := batcher.Flush(ctx); err != nil {
		return fmt.Errorf("flush packs for %s: %w", fc.ID, err)
	}
	if err := flushUpserts(); err != nil {
		return err
	}
	if err := flushSeen(); err != nil {
		return err
	}
	if err := pageStore.dropAside(); err != nil {
		return err
	}
	for rel, err := range closed {
		// What the backup has of it stays.
		res, serr := m.state.db.Exec(`UPDATE snapshot_entries SET gen = ? WHERE folder_id = ? AND gen < ? AND (rel_path = ? OR rel_path > ? AND rel_path < ?)`,
			curGen, fc.ID, curGen, rel, rel+"/", rel+"0") // "0" is the character after "/"
		if serr != nil {
			return serr
		}
		kept, _ := res.RowsAffected()
		rep.putOff(rel, cannotRead+": "+plainCause(err), kept > 0, true)
	}

	rep.UploadedPacks = batcher.uploadedPacks
	rep.UploadedBytes = batcher.uploadedBytes
	rep.DedupSavedBytes = batcher.dedupSavedBytes
	rep.RepackedBytes = batcher.repackedBytes
	rep.Skipped = matcher.skippedPaths()

	// Mirror policy: prune deleted entries (gen < curGen) and mark their shards dirty.
	if fc.BackupPolicy != PolicyAppendOnly {
		if err := m.requireDeletedLocked(fc, matcher, curGen); err != nil {
			return err
		}
		rows, err := m.state.db.Query(
			`SELECT DISTINCT bucket512 FROM snapshot_entries WHERE folder_id = ? AND gen < ?`,
			fc.ID, curGen,
		)
		if err != nil {
			return err
		}
		var delBuckets []int
		for rows.Next() {
			var b512 int
			if err := rows.Scan(&b512); err == nil && b512 >= 0 && b512 < 512 {
				delBuckets = append(delBuckets, b512)
			}
		}
		_ = rows.Close()
		if len(delBuckets) > 0 {
			tx, err := m.state.db.Begin()
			if err != nil {
				return err
			}
			defer func() { _ = tx.Rollback() }()
			if err := pageStore.deleteGone(tx, curGen); err != nil {
				return err
			}
			res, err := tx.Exec(
				`DELETE FROM snapshot_entries WHERE folder_id = ? AND gen < ?`,
				fc.ID, curGen,
			)
			if err == nil {
				err = tx.Commit()
			}
			if err != nil {
				return err
			}
			if aff, _ := res.RowsAffected(); aff > 0 {
				rep.LocalDeleted += int(aff)
				anyDirty = true
				for _, b512 := range delBuckets {
					dirtyBuckets[b512] = true
				}
			}
		}
	}

	if err := m.state.SaveKV(kvLastScanPfx+fc.ID, []byte(strconv.FormatInt(scanStartNS, 10))); err != nil {
		return err
	}
	if raw, changed, err := m.trackMissed(fc, opts, rep); err != nil {
		return err
	} else if changed {
		if err := m.state.SaveKV(kvMissedPfx+fc.ID, raw); err != nil {
			return err
		}
	}

	// Build & upload Version-2 Merkle shards streaming ONE shard at a time (bounded O(1-shard) RAM)!
	return m.emitSnapshotOnlyMerkle(ctx, fc, opts, dirtyBuckets, anyDirty || prevInterrupted, prevInterrupted, rep)
}

// requireDeletedLocked applies requireGone to the entries that a scan has not seen.
func (m *Manager) requireDeletedLocked(fc FolderConfig, matcher *folderIgnoreMatcher, curGen int64) error {
	rows, err := m.state.db.Query(`SELECT rel_path, kind FROM snapshot_entries WHERE folder_id = ? AND gen < ? ORDER BY rel_path`, fc.ID, curGen)
	if err != nil {
		return err
	}
	defer rows.Close()
	ignored := ignoredPaths(matcher)
	var scanErr error
	err = requireGone(fc.LocalDir, func(yield func(string, meta.InodeKind) bool) {
		for rows.Next() {
			var rel string
			var kind int
			if scanErr = rows.Scan(&rel, &kind); scanErr != nil {
				return
			}
			if _, sibling := sqliteSiblingBase(rel); sibling || ignored(rel) {
				continue // not looked at, whether it is there or not
			}
			if !yield(rel, meta.InodeKind(kind)) {
				return
			}
		}
		scanErr = rows.Err()
	})
	return errors.Join(err, scanErr)
}

func (m *Manager) emitSnapshotOnlyMerkle(
	ctx context.Context,
	fc FolderConfig,
	opts SyncOptions,
	dirtyBuckets [512]bool,
	anyDirty bool,
	forceRebuildAll bool,
	rep *FolderReport,
) error {
	var totalEntries int
	if err := m.state.db.QueryRow(`SELECT COUNT(*) FROM snapshot_entries WHERE folder_id = ?`, fc.ID).Scan(&totalEntries); err != nil {
		return err
	}

	prevTreeHashRaw, _ := m.state.LoadKV(kvLastTreePfx + fc.ID)
	prevTreeHash := string(prevTreeHashRaw)

	// Fast exit on completely idle incremental pass!
	if !anyDirty && !opts.ForceSnapshot && prevTreeHash != "" {
		return nil
	}

	now := m.cfg.NowFn()
	snapID := fmt.Sprintf("%s-%s-%s",
		sanitizeSnapSlug(fc.ID),
		now.UTC().Format("20060102-150405"),
		randomHex(3),
	)

	// Empty folder edge case -> upload valid empty V1 inline snapshot.
	if totalEntries == 0 {
		emptyHash := crypto.HashHex(crypto.HashBytes([]byte("empty-v2-tree")))
		if !opts.ForceSnapshot && prevTreeHash == emptyHash {
			return nil
		}
		snap := &hsync.BackupSnapshot{
			Version:      hsync.BackupSnapshotVersionInline,
			ID:           snapID,
			FolderID:     fc.ID,
			RemotePrefix: fc.RemotePrefix,
			DeviceID:     m.eng.DeviceID(),
			Policy:       string(fc.BackupPolicy),
			Note:         opts.SnapshotNote,
			CreatedNS:    now.UnixNano(),
			TreeHash:     emptyHash,
		}
		if _, err := hsync.PutBackupSnapshot(ctx, m.syncStore, m.cfg.MasterKey, snap); err != nil {
			return fmt.Errorf("upload empty backup snapshot %s: %w", fc.ID, err)
		}
		rep.SnapshotID = snapID
		return m.state.SaveKV(kvLastTreePfx+fc.ID, []byte(emptyHash))
	}

	fanout := hsync.MerkleShardFanout(totalEntries)
	var prevFanout int
	if rawF, _ := m.state.LoadKV(kvSnapFanoutPfx + fc.ID); len(rawF) > 0 {
		prevFanout, _ = strconv.Atoi(string(rawF))
	}

	cachedShards := make(map[int]snapShardRow, fanout)
	if prevFanout == fanout {
		rows, err := m.state.db.Query(
			`SELECT shard_idx, shard_hash, file_count, dir_count, total_bytes FROM snapshot_shards WHERE folder_id = ? AND fanout = ?`,
			fc.ID, fanout,
		)
		if err != nil {
			return err
		}
		for rows.Next() {
			var r snapShardRow
			if err := rows.Scan(&r.ShardIdx, &r.ShardHash, &r.FileCount, &r.DirCount, &r.TotalBytes); err == nil {
				cachedShards[r.ShardIdx] = r
			}
		}
		_ = rows.Close()
	}

	// Determine exactly which shards need rebuilding (only dirty shards on incremental runs!).
	rebuildAll := forceRebuildAll || prevFanout != fanout || len(cachedShards) < fanout
	dirtyShards := make([]int, 0, fanout)
	if rebuildAll {
		for s := 0; s < fanout; s++ {
			dirtyShards = append(dirtyShards, s)
		}
	} else {
		seenS := make([]bool, fanout)
		for b512, isDirty := range dirtyBuckets {
			if isDirty {
				s := b512 & (fanout - 1)
				if !seenS[s] {
					seenS[s] = true
					dirtyShards = append(dirtyShards, s)
				}
			}
		}
		sort.Ints(dirtyShards)
	}

	// Upload only dirty/new shards, streaming ONE shard at a time from SQLite -> bounded RAM!
	uploaded := make(map[string]time.Time)
	if len(dirtyShards) > 0 {
		existingObjs, err := m.syncStore.ListObjects(ctx, hsync.PrefixBackupTrees)
		if err != nil {
			return fmt.Errorf("list existing backup tree shards: %w", err)
		}
		existing := make(map[string]bool, len(existingObjs))
		for _, o := range existingObjs {
			existing[o.Path] = true
		}
		for s, r := range cachedShards {
			if r.ShardHash != "" && !existing[hsync.BackupTreeShardObjectPath(r.ShardHash)] && !slices.Contains(dirtyShards, s) {
				dirtyShards = append(dirtyShards, s) // the vault has lost it
			}
		}

		blobLookup, err := m.state.db.Prepare(`
			SELECT pack_id, remote_id, pack_offset, enc_len, raw_len, flags
			FROM snapshot_blobs WHERE hash = ?`)
		if err != nil {
			return err
		}
		defer blobLookup.Close()

		type uploadTask struct {
			hash string
			path string
			enc  []byte
		}
		// Bounded concurrent uploader (max 16 in-flight shards ~= < 4 MiB RAM!).
		uctx, ucancel := context.WithCancel(ctx)
		defer ucancel()
		upCh := make(chan uploadTask, 24)
		var upWG sync.WaitGroup
		var upErrMu sync.Mutex
		var upErr error
		workers := min(24, len(dirtyShards))
		for w := 0; w < workers; w++ {
			upWG.Add(1)
			go func() {
				defer upWG.Done()
				for task := range upCh {
					if uctx.Err() != nil {
						return
					}
					if _, perr := m.syncStore.PutObject(uctx, task.path, task.enc); perr != nil {
						upErrMu.Lock()
						if upErr == nil {
							upErr = fmt.Errorf("upload backup tree shard %s: %w", task.hash, perr)
							ucancel()
						}
						upErrMu.Unlock()
						return
					}
				}
			}()
		}

		var updatedRows []snapShardRow
		var buildErr error
		for _, shardIdx := range dirtyShards {
			if uctx.Err() != nil {
				break
			}
			sh, fCnt, dCnt, totB, err := m.buildOneSnapshotShard(fc.ID, fanout, shardIdx, blobLookup)
			if err != nil {
				buildErr = err
				ucancel()
				break
			}
			if len(sh.Entries) == 0 {
				row := snapShardRow{ShardIdx: shardIdx}
				cachedShards[shardIdx] = row
				updatedRows = append(updatedRows, row)
				continue
			}
			sHash, enc, err := hsync.EncodeBackupTreeShard(m.cfg.MasterKey, sh)
			if err != nil {
				buildErr = err
				ucancel()
				break
			}
			row := snapShardRow{
				ShardIdx:   shardIdx,
				ShardHash:  sHash,
				FileCount:  fCnt,
				DirCount:   dCnt,
				TotalBytes: totB,
			}
			cachedShards[shardIdx] = row
			updatedRows = append(updatedRows, row)

			objPath := hsync.BackupTreeShardObjectPath(sHash)
			if !existing[objPath] {
				existing[objPath] = true
				uploaded[sHash] = time.Now()
				select {
				case upCh <- uploadTask{hash: sHash, path: objPath, enc: enc}:
				case <-uctx.Done():
				}
			}
		}
		close(upCh)
		upWG.Wait()
		if buildErr != nil {
			return buildErr
		}
		if upErr != nil {
			return upErr
		}

		// Commit updated shard cache in SQLite AFTER all shard uploads succeeded.
		tx, err := m.state.db.Begin()
		if err != nil {
			return err
		}
		if rebuildAll {
			if _, err := tx.Exec(`DELETE FROM snapshot_shards WHERE folder_id = ?`, fc.ID); err != nil {
				_ = tx.Rollback()
				return err
			}
		}
		st, err := tx.Prepare(`
			INSERT OR REPLACE INTO snapshot_shards(folder_id, fanout, shard_idx, shard_hash, file_count, dir_count, total_bytes)
			VALUES(?,?,?,?,?,?,?)`)
		if err != nil {
			_ = tx.Rollback()
			return err
		}
		for _, r := range updatedRows {
			if _, err := st.Exec(fc.ID, fanout, r.ShardIdx, r.ShardHash, r.FileCount, r.DirCount, r.TotalBytes); err != nil {
				_ = st.Close()
				_ = tx.Rollback()
				return err
			}
		}
		_ = st.Close()
		if err := tx.Commit(); err != nil {
			return err
		}
		if err := m.state.SaveKV(kvSnapFanoutPfx+fc.ID, []byte(strconv.Itoa(fanout))); err != nil {
			return err
		}
	}

	// Assemble final V2 Merkle root from the tiny <=512 shard summaries.
	shardHashes := make([]string, 0, fanout)
	var fileCount, dirCount int
	var totalBytes int64
	var digestBuf strings.Builder
	for s := 0; s < fanout; s++ {
		r := cachedShards[s]
		if r.ShardHash != "" {
			shardHashes = append(shardHashes, r.ShardHash)
			fmt.Fprintf(&digestBuf, "%d:%s\n", s, r.ShardHash)
		}
		fileCount += r.FileCount
		dirCount += r.DirCount
		totalBytes += r.TotalBytes
	}
	treeHash := crypto.HashHex(crypto.HashBytes([]byte(digestBuf.String())))
	if !opts.ForceSnapshot && prevTreeHash != "" && treeHash == prevTreeHash {
		return nil
	}

	rootSnap := &hsync.BackupSnapshot{
		Version:      hsync.BackupSnapshotVersionMerkle,
		ID:           snapID,
		FolderID:     fc.ID,
		RemotePrefix: fc.RemotePrefix,
		DeviceID:     m.eng.DeviceID(),
		Policy:       string(fc.BackupPolicy),
		Note:         opts.SnapshotNote,
		CreatedNS:    now.UnixNano(),
		TreeHash:     treeHash,
		FileCount:    fileCount,
		DirCount:     dirCount,
		TotalBytes:   totalBytes,
		ShardCount:   fanout,
		TreeShards:   shardHashes,
	}
	if err := m.state.editUnchecked(func(all map[string]uncheckedSnapshot) {
		all[snapID] = uncheckedSnapshot{Folder: fc.ID, At: time.Now()}
	}); err != nil {
		return err
	}
	if _, err := hsync.PutBackupSnapshotMerkleRoot(ctx, m.syncStore, m.cfg.MasterKey, rootSnap); err != nil {
		return fmt.Errorf("upload backup snapshot root %s: %w", fc.ID, err)
	}
	rep.SnapshotID = snapID
	rep.shards = make(map[string]time.Time, len(shardHashes))
	for _, h := range shardHashes {
		rep.shards[h] = uploaded[h]
	}
	return m.state.SaveKV(kvLastTreePfx+fc.ID, []byte(treeHash))
}

func (m *Manager) buildOneSnapshotShard(
	folderID string,
	fanout int,
	shardIdx int,
	blobLookup *sql.Stmt,
) (shard *hsync.BackupTreeShard, fileCount, dirCount int, totalBytes int64, err error) {
	// bucket512 values that map to shardIdx under power-of-2 fanout:
	// shardIdx, shardIdx+fanout, shardIdx+2*fanout, ..., < 512.
	stepCount := 512 / fanout
	args := make([]any, 0, 1+stepCount)
	args = append(args, folderID)
	var ph strings.Builder
	for i := 0; i < stepCount; i++ {
		if i > 0 {
			ph.WriteByte(',')
		}
		ph.WriteByte('?')
		args = append(args, shardIdx+i*fanout)
	}
	// Omit SQL ORDER BY rel_path so SQLite always uses idx_snap_ent_b512 (folder_id, bucket512)
	// instead of falling back to the primary key (folder_id, rel_path) and full-scanning 1M+ rows
	// once per shard; sort the single shard's entries in Go instead.
	q := fmt.Sprintf(`
		SELECT rel_path, kind, mode, size, mtime_ns, content_hash, target, extents_json
		FROM snapshot_entries
		WHERE folder_id = ? AND bucket512 IN (%s)`, ph.String())

	rows, err := m.state.db.Query(q, args...)
	if err != nil {
		return nil, 0, 0, 0, err
	}
	defer rows.Close()

	var entries []hsync.BackupEntry
	for rows.Next() {
		var (
			rel, ch, target, extJSON string
			kindInt                  int
			modeInt, sz, mt          int64
		)
		if err := rows.Scan(&rel, &kindInt, &modeInt, &sz, &mt, &ch, &target, &extJSON); err != nil {
			return nil, 0, 0, 0, err
		}
		exts, err := decodeExtents(extJSON)
		if err != nil {
			return nil, 0, 0, 0, fmt.Errorf("extents of %s: %w", rel, err)
		}
		kind := meta.InodeKind(kindInt)
		entries = append(entries, hsync.BackupEntry{
			RelPath:     rel,
			Kind:        kind,
			Mode:        uint32(modeInt),
			Size:        sz,
			MtimeNS:     mt,
			Target:      target,
			ContentHash: ch,
			Extents:     exts,
		})
		switch kind {
		case meta.KindDir:
			dirCount++
		case meta.KindFile:
			fileCount++
			totalBytes += sz
		}
	}
	if err := rows.Err(); err != nil {
		return nil, 0, 0, 0, err
	}
	// Release the single SQLite pool connection BEFORE issuing blobLookup queries!
	_ = rows.Close()

	sort.Slice(entries, func(i, j int) bool {
		return entries[i].RelPath < entries[j].RelPath
	})

	blobs := make(map[string]hsync.BlobRecord)
	for _, ent := range entries {
		if ent.Kind != meta.KindFile {
			continue
		}
		for _, ex := range ent.Extents {
			if ex.BlobHash == "" {
				continue
			}
			if _, seen := blobs[ex.BlobHash]; seen {
				continue
			}
			var (
				br       hsync.BlobRecord
				flagsInt int
			)
			br.Hash = ex.BlobHash
			if berr := blobLookup.QueryRow(ex.BlobHash).Scan(
				&br.PackID, &br.RemoteID, &br.PackOffset, &br.EncLen, &br.RawLen, &flagsInt,
			); errors.Is(berr, sql.ErrNoRows) {
				return nil, 0, 0, 0, fmt.Errorf("blob %s of %s %w", ex.BlobHash, ent.RelPath, errNotInBooks)
			} else if berr != nil {
				return nil, 0, 0, 0, fmt.Errorf("snapshot shard %d: %w", shardIdx, berr)
			}
			br.Flags = uint8(flagsInt)
			blobs[ex.BlobHash] = br
		}
	}
	return &hsync.BackupTreeShard{
		Version: hsync.BackupSnapshotVersionMerkle,
		Entries: entries,
		Blobs:   blobs,
	}, fileCount, dirCount, totalBytes, nil
}
