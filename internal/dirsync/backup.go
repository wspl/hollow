package dirsync

import (
	"cmp"
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/durable"
	"github.com/wspl/hollow/internal/meta"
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

	SkippedLinks []string `json:"skipped_links,omitempty"` // Windows does not let this user create them
}

func buildBackupSnapshot(
	fc FolderConfig,
	deviceID string,
	note string,
	now time.Time,
	proj *hsync.Projection,
	eng *hsync.Engine,
) (*hsync.BackupSnapshot, error) {
	sub := extractRemoteSubtree(proj, fc.RemotePrefix)
	rels := make([]string, 0, len(sub))
	for rel, pe := range sub {
		if pe.IsConflictCopy {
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
		fmt.Fprintf(&digestBuf, "%s|%d|%d|%s|%s\n", rel, pe.Kind, pe.Size, pe.ContentHash, pe.Target)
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

	// 1. Create directories top-down.
	var dirs []hsync.BackupEntry
	var leaves []hsync.BackupEntry
	for _, ent := range snap.Entries {
		if err := ValidateRelPath(ent.RelPath); err != nil {
			return nil, fmt.Errorf("invalid path in snapshot: %w", err)
		}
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
	for _, d := range dirs {
		abs := filepath.Join(absDest, filepath.FromSlash(d.RelPath))
		perm := os.FileMode(d.Mode) & os.ModePerm
		if perm == 0 {
			perm = 0o755
		}
		if err := os.MkdirAll(abs, perm|0o700); err != nil {
			return nil, err
		}
		rep.RestoredDirs++
	}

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
		dstAbs := filepath.Join(absDest, filepath.FromSlash(ent.RelPath))
		if err := os.MkdirAll(filepath.Dir(dstAbs), 0o755); err != nil {
			return nil, err
		}
		switch ent.Kind {
		case meta.KindSymlink:
			tmpLink := filepath.Join(tmpDir, "sym_"+randomHex(6))
			if err := os.Symlink(ent.Target, tmpLink); err != nil {
				if isSymlinkPrivilegeErr(err) {
					rep.SkippedLinks = append(rep.SkippedLinks, ent.RelPath)
					continue
				}
				return nil, fmt.Errorf("restore symlink %s: %w", ent.RelPath, err)
			}
			if err := replaceFileAtomic(tmpLink, dstAbs); err != nil {
				_ = os.Remove(tmpLink)
				return nil, fmt.Errorf("restore symlink %s: %w", ent.RelPath, err)
			}
			rep.RestoredLinks++
		case meta.KindFile:
			files = append(files, ent)
		}
	}
	same := make([]bool, len(files))
	if err := parallelEach(ctx, placeWorkers, len(files), func(i int) error {
		dst := filepath.Join(absDest, filepath.FromSlash(files[i].RelPath))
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
			dsts[i] = filepath.Join(absDest, filepath.FromSlash(ent.RelPath))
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
		if err := parallelEach(ctx, durable.RenameWorkers, len(batch), func(i int) error {
			if err := replaceFileInBatch(tmps[i], dsts[i]); err != nil {
				return fmt.Errorf("install restored file %s: %w", batch[i].RelPath, err)
			}
			if runtime.GOOS != "windows" && batch[i].Mode != 0 {
				_ = os.Chmod(dsts[i], os.FileMode(batch[i].Mode)&os.ModePerm)
			}
			return nil
		}); err != nil {
			return nil, err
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
		if ent.Kind != meta.KindFile || !isPaged(ent.ContentHash) {
			continue
		}
		if err := m.rememberRestored(ctx, filepath.Join(absDest, filepath.FromSlash(ent.RelPath)), ent, snap.Blobs); err != nil {
			// The files are there. A backup of them only takes more uploads.
			log.Printf("warning: remember what was restored of %s: %v", ent.RelPath, err)
		}
	}

	rep.DownloadedBytes = fetcher.DownloadedBytes()
	if len(damaged) > 0 {
		sort.Strings(damaged)
		return rep, fmt.Errorf("%d files do not match their checksums and were not restored: %s", len(damaged), strings.Join(damaged, ", "))
	}
	return rep, nil
}
