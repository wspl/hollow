package dirsync

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/durable"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/names"
	hsync "github.com/wspl/hollow/internal/sync"
)

// RestoreReport summarizes one point-in-time backup snapshot restore.
type RestoreReport struct {
	SnapshotID      string `json:"snapshot_id"`
	RemotePrefix    string `json:"remote_prefix"`
	DestDir         string `json:"dest_dir"`
	RestoredFiles   int    `json:"restored_files"`
	RestoredDirs    int    `json:"restored_dirs"`
	RestoredLinks   int    `json:"restored_links"`
	RestoredBytes   int64  `json:"restored_bytes"`
	DownloadedBytes int64  `json:"downloaded_bytes"`
	UnchangedFiles  int    `json:"unchanged_files"` // were there already

	SkippedLinks []string      `json:"skipped_links,omitempty"` // Windows does not let this user create them
	Renamed      []RenamedPath `json:"renamed,omitempty"`       // this system does not allow the name, or cannot tell it from another one
	Failed       []FailedPath  `json:"failed,omitempty"`        // could not be created
}

type RenamedPath struct {
	From string `json:"from"`
	To   string `json:"to"`
}

type FailedPath struct {
	Path   string `json:"path"`
	Reason string `json:"reason"`
}

func buildBackupSnapshot(
	fc FolderConfig,
	deviceID string,
	note string,
	now time.Time,
	proj *hsync.Projection,
	eng *hsync.Engine,
) (*hsync.BackupSnapshot, error) {
	// The vault keeps what was uploaded before a rule excluded it. In a new snapshot, it would only be an old
	// version that a restore puts in the place of the current one.
	excluded := func(string) bool { return false }
	if fc.BackupPolicy != PolicyAppendOnly {
		matcher := loadFolderIgnoreMatcher(fc)
		if matcher.err != nil {
			return nil, matcher.err
		}
		excluded = ignoredPaths(matcher)
	}
	sub := extractRemoteSubtree(proj, fc.RemotePrefix)
	rels := make([]string, 0, len(sub))
	for rel, pe := range sub {
		if pe.IsConflictCopy || excluded(rel) {
			continue
		}
		rels = append(rels, rel)
	}
	sort.Strings(rels)

	entries := make([]hsync.BackupEntry, 0, len(rels))
	blobs := make(map[string]hsync.BlobRecord)
	var totalBytes int64
	var fileCount, dirCount int

	var digestBuf strings.Builder
	for _, rel := range rels {
		pe := sub[rel]
		ent := hsync.BackupEntry{
			RelPath:     rel,
			Kind:        pe.Kind,
			Mode:        pe.Mode,
			Size:        pe.Size,
			MtimeNS:     pe.MtimeNS,
			Target:      pe.Target,
			ContentHash: pe.ContentHash,
			Extents:     cloneExtents(pe.Extents),
		}
		entries = append(entries, ent)
		mode := pe.Mode & 0o777
		if pe.Kind == meta.KindSymlink {
			mode = 0
		}
		fmt.Fprintf(&digestBuf, "%s|%d|%o|%d|%s|%s\n", rel, pe.Kind, mode, pe.Size, pe.ContentHash, pe.Target)
		switch pe.Kind {
		case meta.KindDir:
			dirCount++
		case meta.KindFile:
			fileCount++
			totalBytes += pe.Size
			for _, ex := range pe.Extents {
				if _, seen := blobs[ex.BlobHash]; !seen {
					br, ok := eng.LookupLiveBlob(ex.BlobHash)
					if !ok {
						return nil, fmt.Errorf("backup snapshot: blob %s missing from pack catalog", ex.BlobHash)
					}
					blobs[ex.BlobHash] = br
				}
			}
		}
	}

	treeHash := crypto.HashHex(crypto.HashBytes([]byte(digestBuf.String())))
	snapID := fmt.Sprintf("%s-%s-%s",
		sanitizeSnapSlug(fc.ID),
		now.UTC().Format("20060102-150405"),
		randomHex(3),
	)

	return &hsync.BackupSnapshot{
		Version:      hsync.WireFormatVersion,
		ID:           snapID,
		FolderID:     fc.ID,
		RemotePrefix: fc.RemotePrefix,
		DeviceID:     deviceID,
		Policy:       string(fc.BackupPolicy),
		Note:         note,
		CreatedNS:    now.UnixNano(),
		TreeHash:     treeHash,
		FileCount:    fileCount,
		DirCount:     dirCount,
		TotalBytes:   totalBytes,
		Entries:      entries,
		Blobs:        blobs,
	}, nil
}

func sanitizeSnapSlug(s string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(s) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" {
		return "backup"
	}
	return out
}

// ListBackupSnapshots returns all encrypted backup snapshots stored in the vault, optionally filtered by prefix.
func (m *Manager) ListBackupSnapshots(ctx context.Context, prefixFilter string) ([]hsync.BackupSnapshotSummary, error) {
	all, err := hsync.ListBackupSnapshots(ctx, m.syncStore, m.cfg.MasterKey)
	if err != nil {
		return nil, err
	}
	if prefixFilter == "" {
		return all, nil
	}
	norm, err := NormalizeRemotePrefix(prefixFilter)
	if err != nil {
		return nil, err
	}
	var out []hsync.BackupSnapshotSummary
	for _, s := range all {
		if s.RemotePrefix == norm {
			out = append(out, s)
		}
	}
	return out, nil
}

// DeleteBackupSnapshot removes a backup snapshot manifest so subsequent GC can reclaim unreferenced packs.
func (m *Manager) DeleteBackupSnapshot(ctx context.Context, snapID string) error {
	return hsync.DeleteBackupSnapshot(ctx, m.syncStore, snapID)
}

// restoredIntact compares a file made of parts of blobs with its checksum. The blobs themselves are
// verified when they arrive.
func restoredIntact(ctx context.Context, path string, ent hsync.BackupEntry) (bool, error) {
	if !isPaged(ent.ContentHash) {
		return true, nil
	}
	f, err := os.Open(path)
	if err != nil {
		return false, err
	}
	defer f.Close()
	sum, err := sumPages(ctx, f, ent.Size)
	if err != nil {
		return false, fmt.Errorf("check %s: %w", ent.RelPath, err)
	}
	return sum == ent.ContentHash, nil
}

// hasContent reports whether the file at path has this content already, however it was split when it was
// stored. One that cannot be read has not.
func hasContent(ctx context.Context, path string, size int64, contentHash string, extents []hsync.ExtentRef) bool {
	fi, err := os.Lstat(path)
	if err != nil || !fi.Mode().IsRegular() || fi.Size() != size {
		return false
	}
	f, err := openShared(path)
	if err != nil {
		return false
	}
	defer f.Close()
	if isPaged(contentHash) {
		sum, err := sumPages(ctx, f, size)
		return err == nil && sum == contentHash
	}
	extents = slices.Clone(extents)
	slices.SortFunc(extents, func(a, b hsync.ExtentRef) int { return cmp.Compare(a.FileOffset, b.FileOffset) })
	spans := dataSpans(f, size)
	end := int64(0) // what no extent covers is zero
	for _, ex := range extents {
		if ctx.Err() != nil || !zeroBetween(ctx, f, spans, end, ex.FileOffset) {
			return false
		}
		// The hash never fits an extent that is only a part of its blob.
		if _, ok := readVerifiedLocalBlob(localBlobLoc{AbsPath: path, Offset: ex.FileOffset, Length: ex.Length}, ex.BlobHash); !ok {
			return false
		}
		end = ex.FileOffset + ex.Length
	}
	return zeroBetween(ctx, f, spans, end, size)
}

// sameFile reports whether the file at path has the content that is known by contentHash and extents.
func sameFile(ctx context.Context, path string, chunkSize, size int64, contentHash string, extents []hsync.ExtentRef) (same bool, mtimeNS int64, err error) {
	if before, err := os.Lstat(path); err == nil && hasContent(ctx, path, size, contentHash, extents) {
		if after, err := os.Lstat(path); err == nil && after.Size() == before.Size() && after.ModTime().Equal(before.ModTime()) {
			return true, after.ModTime().UnixNano(), nil
		}
	}
	_, hash, _, mtimeNS, err := hashFileOnly(path, chunkSize)
	return err == nil && hash == contentHash, mtimeNS, err
}

// stagedSame reports whether a file that has just been staged still has the content of its baseline entry.
func stagedSame(ctx context.Context, path string, b *BaselineEntry, size int64, contentHash string, extents []hsync.ExtentRef) bool {
	if size != b.Size || contentHash == b.ContentHash {
		return size == b.Size
	}
	old := make(map[[2]int64]string, len(b.Extents))
	for _, ex := range b.Extents {
		old[[2]int64{ex.FileOffset, ex.Length}] = ex.BlobHash
	}
	for _, ex := range extents {
		if h, ok := old[[2]int64{ex.FileOffset, ex.Length}]; ok && h != ex.BlobHash {
			return false // the usual case, which needs no reading
		}
	}
	return hasContent(ctx, path, size, b.ContentHash, b.Extents)
}

// zeroBetween reports whether r has only zeros in a range. spans are the parts of r that are not holes.
func zeroBetween(ctx context.Context, r io.ReaderAt, spans []dataSpan, from, to int64) bool {
	var buf []byte
	for _, sp := range spans {
		for off, end := max(from, sp.Offset), min(to, sp.Offset+sp.Length); off < end; {
			if buf == nil {
				buf = make([]byte, 1<<20)
			}
			p := buf[:min(int64(len(buf)), end-off)]
			if ctx.Err() != nil || readFull(r, p, off) != nil || !isAllZero(p) {
				return false
			}
			off += int64(len(p))
		}
	}
	return true
}

// RestoreBackupSnapshot restores any encrypted point-in-time backup snapshot bit-exact into destDir.
// Works on any machine with the master key without requiring FUSE/WinFsp or journal replay.
// Files that are there with the same content already are not downloaded.
func (m *Manager) RestoreBackupSnapshot(ctx context.Context, snapID, destDir string) (*RestoreReport, error) {
	snap, _, err := hsync.GetBackupSnapshot(ctx, m.syncStore, m.cfg.MasterKey, snapID)
	if err != nil {
		return nil, err
	}
	absDest, err := filepath.Abs(destDir)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(absDest, 0o755); err != nil {
		return nil, err
	}

	tmpDir := filepath.Join(absDest, stagingDirName)
	if err := os.MkdirAll(tmpDir, 0o700); err != nil {
		return nil, err
	}
	hideTempDir(tmpDir)
	defer os.RemoveAll(tmpDir)

	fetcher := newBlobFetcher(m.cfg.MasterKey, m.backend, m.blobCache, m.cfg.MaxDownloads)
	wantedHashes := make(map[string]bool, len(snap.Blobs))
	for h := range snap.Blobs {
		wantedHashes[h] = true
	}
	localSources := m.findLocalBlobSources(wantedHashes)

	rep := &RestoreReport{
		SnapshotID:   snap.ID,
		RemotePrefix: snap.RemotePrefix,
		DestDir:      absDest,
	}

	// 1. Create directories top-down. What cannot be created is left out, with what is in it.
	insensitive := false
	if _, err := os.Lstat(filepath.Join(absDest, strings.ToUpper(stagingDirName))); err == nil {
		insensitive = true
	}
	local, renamed, err := restoreNames(snap.Entries, runtime.GOOS == "windows", insensitive)
	if err != nil {
		return nil, err
	}
	rep.Renamed = renamed
	target := func(rel string) string { return names.Join(absDest, local[rel]) }
	failed := make(map[string]error)
	giveUp := func(rel string, err error) bool {
		if !isPathErr(err) {
			return false
		}
		failed[rel] = err
		rep.Failed = append(rep.Failed, FailedPath{Path: rel, Reason: plainCause(err)})
		return true
	}
	var dirs []hsync.BackupEntry
	var leaves []hsync.BackupEntry
	for _, ent := range snap.Entries {
		if ent.Kind == meta.KindDir {
			dirs = append(dirs, ent)
		} else {
			leaves = append(leaves, ent)
		}
	}
	sort.Slice(dirs, func(i, j int) bool {
		di, dj := pathDepth(dirs[i].RelPath), pathDepth(dirs[j].RelPath)
		if di != dj {
			return di < dj
		}
		return dirs[i].RelPath < dirs[j].RelPath
	})
	dirMode := func(d hsync.BackupEntry) os.FileMode {
		if perm := os.FileMode(d.Mode) & os.ModePerm; perm != 0 {
			return perm
		}
		return 0o755
	}
	for i, d := range dirs {
		if err := failed[parentRel(d.RelPath)]; err != nil {
			failed[d.RelPath] = err
			dirs[i].Kind = 0
			continue
		}
		abs := target(d.RelPath)
		err := os.MkdirAll(abs, dirMode(d)|0o700)
		if err == nil && runtime.GOOS != "windows" {
			// It may have been there. Until everything is in it, it must be writable.
			if fi, serr := os.Stat(abs); serr == nil && fi.Mode()&0o700 != 0o700 {
				err = os.Chmod(abs, fi.Mode().Perm()|0o700)
			}
		}
		if err != nil {
			if giveUp(d.RelPath, err) {
				dirs[i].Kind = 0
				continue
			}
			return nil, err
		}
		rep.RestoredDirs++
	}
	defer func() {
		if runtime.GOOS == "windows" {
			return
		}
		for _, d := range slices.Backward(dirs) { // what is in a directory before the directory
			if d.Kind == meta.KindDir {
				_ = os.Chmod(target(d.RelPath), dirMode(d))
			}
		}
	}()

	lookupBlob := func(hash string) (hsync.BlobRecord, bool) {
		if br, ok := snap.Blobs[hash]; ok {
			return br, true
		}
		return m.eng.LookupLiveBlob(hash)
	}

	// 2. Restore symlinks, then files in durable batches. Every entry appears under its name complete.
	var files []hsync.BackupEntry
	var damaged []string
	for _, ent := range leaves {
		if failed[parentRel(ent.RelPath)] != nil {
			continue
		}
		dstAbs := target(ent.RelPath)
		if err := os.MkdirAll(filepath.Dir(dstAbs), 0o755); err != nil {
			if giveUp(ent.RelPath, err) {
				continue
			}
			return nil, err
		}
		switch ent.Kind {
		case meta.KindSymlink:
			tmpLink := filepath.Join(tmpDir, "sym_"+randomHex(6))
			if err := os.Symlink(names.ToDisk(ent.Target), tmpLink); err != nil {
				if isSymlinkPrivilegeErr(err) {
					rep.SkippedLinks = append(rep.SkippedLinks, ent.RelPath)
					continue
				}
				return nil, fmt.Errorf("restore symlink %s: %w", ent.RelPath, err)
			}
			if err := replaceFileAtomic(tmpLink, dstAbs); err != nil {
				_ = os.Remove(tmpLink)
				if giveUp(ent.RelPath, err) {
					continue
				}
				return nil, fmt.Errorf("restore symlink %s: %w", ent.RelPath, err)
			}
			rep.RestoredLinks++
		case meta.KindFile:
			files = append(files, ent)
		}
	}
	same := make([]bool, len(files))
	if err := parallelEach(ctx, placeWorkers, len(files), func(i int) error {
		dst := target(files[i].RelPath)
		if same[i] = hasContent(ctx, dst, files[i].Size, files[i].ContentHash, files[i].Extents); same[i] {
			if runtime.GOOS != "windows" {
				_ = os.Chmod(dst, filePerm(files[i].Mode))
			}
			if files[i].MtimeNS > 0 {
				mt := time.Unix(0, files[i].MtimeNS)
				_ = os.Chtimes(dst, mt, mt)
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}
	missing := files[:0]
	for i, ent := range files {
		if !same[i] {
			missing = append(missing, ent)
		}
	}
	rep.UnchangedFiles = len(files) - len(missing)
	files = missing
	for _, r := range batchPuts(len(files), m.cfg.placeBatchBytes, func(i int) int64 { return files[i].Size }) {
		batch := files[r[0]:r[1]]
		puts := make([]*filePut, len(batch))
		tmps := make([]string, len(batch))
		dsts := make([]string, len(batch))
		for i, ent := range batch {
			tmps[i] = filepath.Join(tmpDir, "rst_"+randomHex(6))
			dsts[i] = target(ent.RelPath)
			puts[i] = &filePut{tmpPath: tmps[i], extents: ent.Extents, size: ent.Size, mode: ent.Mode, mtimeNS: ent.MtimeNS}
		}
		if err := fetcher.writeFiles(ctx, puts, lookupBlob, localSources); err != nil {
			return nil, fmt.Errorf("restore files: %w", err)
		}
		intact := make([]bool, len(batch))
		if err := parallelEach(ctx, placeWorkers, len(batch), func(i int) (err error) {
			intact[i], err = restoredIntact(ctx, tmps[i], batch[i])
			return err
		}); err != nil {
			return nil, err
		}
		for i := len(batch) - 1; i >= 0; i-- { // everything else is still restored
			if !intact[i] {
				damaged = append(damaged, batch[i].RelPath)
				batch = slices.Delete(slices.Clone(batch), i, i+1)
				tmps, dsts = slices.Delete(tmps, i, i+1), slices.Delete(dsts, i, i+1)
			}
		}
		if err := durable.Files(ctx, tmps); err != nil {
			return nil, fmt.Errorf("sync restored files: %w", err)
		}
		refused := make([]error, len(batch))
		if err := parallelEach(ctx, durable.RenameWorkers, len(batch), func(i int) error {
			if err := replaceFileInBatch(tmps[i], dsts[i]); err != nil {
				if refused[i] = err; isPathErr(err) {
					return nil
				}
				return fmt.Errorf("install restored file %s: %w", batch[i].RelPath, err)
			}
			if runtime.GOOS != "windows" && batch[i].Mode != 0 {
				_ = os.Chmod(dsts[i], os.FileMode(batch[i].Mode)&os.ModePerm)
			}
			return nil
		}); err != nil {
			return nil, err
		}
		for i := len(batch) - 1; i >= 0; i-- {
			if refused[i] != nil && giveUp(batch[i].RelPath, refused[i]) {
				batch, dsts = slices.Delete(slices.Clone(batch), i, i+1), slices.Delete(dsts, i, i+1)
			}
		}
		if err := durable.Renames(ctx, tmpDir, dsts); err != nil {
			return nil, fmt.Errorf("sync restored files: %w", err)
		}
		for _, ent := range batch {
			rep.RestoredFiles++
			rep.RestoredBytes += ent.Size
		}
	}

	for _, ent := range leaves {
		if ent.Kind != meta.KindFile || !isPaged(ent.ContentHash) || failed[ent.RelPath] != nil || failed[parentRel(ent.RelPath)] != nil ||
			slices.Contains(damaged, ent.RelPath) {
			continue
		}
		if err := m.rememberRestored(ctx, target(ent.RelPath), ent, snap.Blobs); err != nil {
			// The files are there. A backup of them only takes more uploads.
			log.Printf("warning: remember what was restored of %s: %v", ent.RelPath, err)
		}
	}

	rep.DownloadedBytes = fetcher.DownloadedBytes()
	var errs []error
	if len(damaged) > 0 {
		sort.Strings(damaged)
		errs = append(errs, fmt.Errorf("%d files do not match their checksums and were not restored: %s", len(damaged), strings.Join(damaged, ", ")))
	}
	if n := len(rep.Failed); n > 0 {
		slices.SortFunc(rep.Failed, func(a, b FailedPath) int { return strings.Compare(a.Path, b.Path) })
		what := make([]string, 0, 4)
		for _, f := range rep.Failed[:min(n, 3)] {
			what = append(what, fmt.Sprintf("%s: %s", f.Path, f.Reason))
		}
		if n > 3 {
			what = append(what, fmt.Sprintf("and %d more", n-3))
		}
		errs = append(errs, fmt.Errorf("%d paths cannot be created here, everything else was restored: %s", n, strings.Join(what, "; ")))
	}
	return rep, errors.Join(errs...)
}

// restoreNames returns the path under which each entry is restored, in the form of the vault. It differs
// from its own where the system does not allow that name, or where it does not tell it from another one. In
// a backup of a Linux machine, "Makefile" and "makefile" are two files.
func restoreNames(entries []hsync.BackupEntry, windows, insensitive bool) (local map[string]string, renamed []RenamedPath, err error) {
	sorted := slices.Clone(entries)
	slices.SortFunc(sorted, func(a, b hsync.BackupEntry) int {
		return cmp.Or(cmp.Compare(pathDepth(a.RelPath), pathDepth(b.RelPath)), strings.Compare(a.RelPath, b.RelPath))
	})
	local = make(map[string]string, len(entries))
	taken := make(map[string]meta.InodeKind)
	for _, ent := range sorted {
		if err := validVaultPath(ent.RelPath); err != nil {
			return nil, nil, fmt.Errorf("invalid path in snapshot: %w", err)
		}
		dir, name := parentRel(ent.RelPath), path.Base(ent.RelPath)
		if dir != "" {
			if to, ok := local[dir]; ok {
				dir = to
			}
		}
		id := crypto.HashHex(crypto.HashBytes([]byte(ent.RelPath)))
		name = hsync.LocalName(name, id, windows)
		to := joinRel(dir, name)
		if insensitive {
			if kind, ok := taken[names.Fold(to)]; ok && (kind != meta.KindDir || ent.Kind != meta.KindDir) {
				to = joinRel(dir, hsync.CaseConflictName(name, id))
			}
			taken[names.Fold(to)] = ent.Kind
		}
		local[ent.RelPath] = to
		if path.Base(to) != path.Base(ent.RelPath) {
			renamed = append(renamed, RenamedPath{From: ent.RelPath, To: to})
		}
	}
	return local, renamed, nil
}
