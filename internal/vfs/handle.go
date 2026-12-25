package vfs

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"os"
	"sync"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/durable"
	"github.com/wspl/hollow/internal/meta"
)

const writeSyncBatchBytes = 16 * 1024 * 1024 // update SQLite size every 16 MiB during continuous writes

// openWriter holds a single shared *os.File for an inode actively open for writing.
// Multiple file handles on the same inode ref-count the same openWriter.
type openWriter struct {
	mu           sync.Mutex
	ino          int64
	localPath    string // exact staging path opened (supports both staging/ino_<N> and staging/import_.../...)
	file         *os.File
	refs         int
	size         int64
	mtimeNS      int64
	unsyncedByte int64
	dirty        bool
}

// WriteHandle provides fast SSD-speed sequential and random writes without
// reopening the staging file or committing SQLite on every Write RPC.
type WriteHandle struct {
	fs     *FS
	ino    int64
	w      *openWriter
	closed bool
	mu     sync.Mutex
}

// OpenWrite acquires a reusable write handle backed directly by the local staging file.
func (f *FS) OpenWrite(ctx context.Context, ino int64) (*WriteHandle, error) {
	if isSnapIno(ino) || isBackupIno(ino) {
		return nil, meta.ErrReadOnly
	}
	inoMu := f.inoLock(ino)
	inoMu.Lock()
	defer inoMu.Unlock()

	f.writersMu.Lock()
	if ow, ok := f.writers[ino]; ok {
		ow.mu.Lock()
		ow.refs++
		ow.mu.Unlock()
		f.writersMu.Unlock()
		return &WriteHandle{fs: f, ino: ino, w: ow}, nil
	}
	// Mark ino as opening before materializeLocked bumps dirty_gen so Packer.runPass cannot
	// dispatch an in-flight upload in the narrow gap before f.writers[ino] is published.
	f.openingWrites[ino]++
	f.writersMu.Unlock()
	defer func() {
		f.writersMu.Lock()
		if f.openingWrites[ino] <= 1 {
			delete(f.openingWrites, ino)
		} else {
			f.openingWrites[ino]--
		}
		f.writersMu.Unlock()
	}()

	node, err := f.meta.GetInode(ino)
	if err != nil {
		return nil, err
	}
	stg, err := f.materializeLocked(ctx, node)
	if err != nil {
		return nil, err
	}
	sf, err := cache.OpenStaged(stg, os.O_CREATE|os.O_RDWR)
	if err != nil {
		return nil, err
	}
	var sz int64 = node.Size
	if fi, serr := sf.Stat(); serr == nil {
		sz = fi.Size()
	}
	ow := &openWriter{
		ino:       ino,
		localPath: stg,
		file:      sf,
		refs:      1,
		size:      sz,
		mtimeNS:   node.MtimeNS,
	}
	f.writersMu.Lock()
	f.writers[ino] = ow
	f.writersMu.Unlock()
	f.invalidateExtents([]int64{ino})
	return &WriteHandle{fs: f, ino: ino, w: ow}, nil
}

func (f *FS) isOpenForWrite(ino int64) bool {
	f.writersMu.Lock()
	_, ok := f.writers[ino]
	opening := f.openingWrites[ino] > 0
	f.writersMu.Unlock()
	return ok || opening
}

func (f *FS) liveOpenSize(ino int64) (size int64, mtimeNS int64, ok bool) {
	f.writersMu.Lock()
	ow, exists := f.writers[ino]
	if !exists {
		f.writersMu.Unlock()
		return 0, 0, false
	}
	ow.mu.Lock()
	size = ow.size
	mtimeNS = ow.mtimeNS
	ow.mu.Unlock()
	f.writersMu.Unlock()
	return size, mtimeNS, true
}

func (wh *WriteHandle) WriteAt(data []byte, off int64) (int, error) {
	return wh.WriteAtContext(context.Background(), data, off)
}

func (wh *WriteHandle) WriteAtContext(ctx context.Context, data []byte, off int64) (int, error) {
	wh.mu.Lock()
	if wh.closed {
		wh.mu.Unlock()
		return 0, os.ErrClosed
	}
	ow := wh.w
	wh.mu.Unlock()

	if err := wh.fs.applyStagingBackpressure(ctx, int64(len(data))); err != nil {
		return 0, err
	}

	ow.mu.Lock()
	n, err := ow.file.WriteAt(data, off)
	if n > 0 {
		end := off + int64(n)
		if end > ow.size {
			wh.fs.cache.AddStagingBytes(end - ow.size)
			ow.size = end
		}
		ow.mtimeNS = time.Now().UnixNano()
		ow.dirty = true
		wh.fs.changed(wh.ino)
		ow.unsyncedByte += int64(n)
		if ow.unsyncedByte >= writeSyncBatchBytes {
			ow.unsyncedByte = 0
			ow.mu.Unlock()
			// Serialize metadata checkpoint under inoLock so it cannot race with Truncate/Close.
			inoMu := wh.fs.inoLock(wh.ino)
			inoMu.Lock()
			ow.mu.Lock()
			stillOpen := ow.refs > 0
			sz := ow.size
			mt := ow.mtimeNS
			ow.mu.Unlock()
			if stillOpen {
				_, _ = wh.fs.meta.MarkDirty(wh.ino, sz, mt, "")
			}
			inoMu.Unlock()
			return n, err
		}
	}
	ow.mu.Unlock()
	return n, err
}

func (wh *WriteHandle) ReadAt(dest []byte, off int64) (int, error) {
	wh.mu.Lock()
	if wh.closed {
		wh.mu.Unlock()
		return 0, os.ErrClosed
	}
	ow := wh.w
	wh.mu.Unlock()

	ow.mu.Lock()
	n, err := ow.file.ReadAt(dest, off)
	ow.mu.Unlock()
	if err == nil {
		wh.fs.Metrics.LocalHits.Add(1)
	}
	return n, err
}

func (wh *WriteHandle) Truncate(size int64) error {
	wh.mu.Lock()
	if wh.closed {
		wh.mu.Unlock()
		return os.ErrClosed
	}
	ow := wh.w
	wh.mu.Unlock()

	inoMu := wh.fs.inoLock(wh.ino)
	inoMu.Lock()
	defer inoMu.Unlock()

	ow.mu.Lock()
	if ow.refs <= 0 {
		ow.mu.Unlock()
		return os.ErrClosed
	}
	err := ow.file.Truncate(size)
	mt := time.Now().UnixNano()
	if err == nil {
		if size > ow.size {
			wh.fs.cache.AddStagingBytes(size - ow.size)
		}
		ow.size = size
		ow.mtimeNS = mt
		ow.dirty = true
		ow.unsyncedByte = 0
	}
	ow.mu.Unlock()
	if err == nil {
		_, _ = wh.fs.meta.MarkDirty(wh.ino, size, mt, "")
		wh.fs.invalidateExtents([]int64{wh.ino})
		wh.fs.changed(wh.ino)
	}
	return err
}

func (wh *WriteHandle) Flush() error {
	wh.mu.Lock()
	if wh.closed {
		wh.mu.Unlock()
		return nil
	}
	ow := wh.w
	wh.mu.Unlock()

	inoMu := wh.fs.inoLock(wh.ino)
	inoMu.Lock()
	defer inoMu.Unlock()

	ow.mu.Lock()
	if ow.refs <= 0 {
		ow.mu.Unlock()
		return nil
	}
	dirty := ow.dirty
	sz := ow.size
	mt := ow.mtimeNS
	ow.unsyncedByte = 0
	ow.mu.Unlock()

	if dirty {
		if _, err := wh.fs.meta.MarkDirty(wh.ino, sz, mt, ""); err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		wh.fs.invalidateExtents([]int64{wh.ino})
	}
	return nil
}

// Sync makes the file and what has been committed about it, such as its name, durable.
func (wh *WriteHandle) Sync() error { return wh.sync(durable.File, wh.fs.meta.Flush) }

func (wh *WriteHandle) sync(syncFile func(*os.File) error, syncMeta func() error) error {
	if err := wh.Flush(); err != nil {
		return err
	}
	wh.mu.Lock()
	closed, file := wh.closed, wh.w.file
	wh.mu.Unlock()
	if closed {
		return nil
	}
	// Both have to be on the disk before this returns, in any order.
	flushed := make(chan error, 1)
	go func() { flushed <- syncMeta() }()
	err := syncFile(file)
	if ferr := <-flushed; err == nil {
		err = ferr
	}
	return err
}

func (wh *WriteHandle) Close() error {
	wh.mu.Lock()
	if wh.closed {
		wh.mu.Unlock()
		return nil
	}
	wh.closed = true
	ow := wh.w
	wh.mu.Unlock()

	var finalErr error
	var shouldNotify bool
	var notifyCheck bool

	// Hold inoLock across MarkDirty + file.Close + MarkClosed + writers deletion so neither
	// Packer, OpenWrite, nor Truncate can race in the window between writers deletion and metadata commit!
	inoMu := wh.fs.inoLock(wh.ino)
	inoMu.Lock()

	wh.fs.writersMu.Lock()
	ow.mu.Lock()
	ow.refs--
	last := ow.refs <= 0
	dirty := ow.dirty
	sz := ow.size
	mt := ow.mtimeNS
	ow.mu.Unlock()
	wh.fs.writersMu.Unlock()

	if dirty {
		if _, err := wh.fs.meta.MarkDirty(wh.ino, sz, mt, ""); err != nil {
			if !errors.Is(err, sql.ErrNoRows) {
				finalErr = err
			}
		} else {
			shouldNotify = true
		}
		wh.fs.invalidateExtents([]int64{wh.ino})
	}
	if last {
		if cerr := ow.file.Close(); cerr != nil && finalErr == nil {
			finalErr = cerr
		}
		_ = wh.fs.meta.MarkClosed(wh.ino)
		wh.fs.writersMu.Lock()
		if wh.fs.writers[wh.ino] == ow {
			delete(wh.fs.writers, wh.ino)
		}
		wh.fs.writersMu.Unlock()
		if !shouldNotify {
			if n, err := wh.fs.meta.GetInode(wh.ino); err == nil {
				if n.State == meta.StateLocalDirty {
					notifyCheck = true
				} else if n.State != meta.StateLocalOnly {
					// OpenWrite CoW-materialized staging/<ino> on a clean/cloud inode but caller never dirtied it:
					// remove the unused staging copy so it cannot leak disk space!
					wh.fs.unstage(wh.ino, n.DirtyGen, ow.localPath)
				}
			} else {
				// Inode was unlinked/restored/purged while handle was open: ensure no orphan staging file remains.
				wh.fs.unstage(wh.ino, -1, ow.localPath)
			}
		}
	}
	inoMu.Unlock()

	if last {
		wh.fs.retryUnstaging()
		if shouldNotify || notifyCheck {
			wh.fs.packer.Notify()
		}
	}
	return finalErr
}

// Stat returns live inode attributes for an open WriteHandle (even if the path was unlinked while open).
func (wh *WriteHandle) Stat() *meta.Inode {
	wh.mu.Lock()
	ow := wh.w
	wh.mu.Unlock()
	if ow == nil {
		return nil
	}
	ow.mu.Lock()
	sz := ow.size
	mt := ow.mtimeNS
	ow.mu.Unlock()
	return &meta.Inode{
		Ino:     wh.ino,
		Kind:    meta.KindFile,
		Mode:    0o644,
		Size:    sz,
		MtimeNS: mt,
		CtimeNS: mt,
		State:   meta.StateLocalDirty,
	}
}

// ReadHandle preserves full POSIX unlink-while-open and rename-over-open semantics for
// read-only file descriptors — even for cold cloud files with zero kernel cache and live GC running!
type ReadHandle struct {
	fs           *FS
	ino          int64
	mode         uint32
	mtimeNS      int64
	size         int64
	exts         []meta.ExtentWithBlob
	pinnedHashes []string
	stgFile      *os.File
	mu           sync.Mutex
	closed       bool
}

// OpenRead opens a POSIX-compliant read handle on ino, pinning its cloud blobs (or staging fd)
// so Unlink/Rename + live GC cannot break in-flight reads on the open descriptor.
func (f *FS) OpenRead(ino int64) (*ReadHandle, error) {
	node, err := f.GetAttr(ino)
	if err != nil {
		return nil, err
	}
	if node.Kind == meta.KindDir {
		return nil, meta.ErrIsDir
	}
	rh := &ReadHandle{
		fs:      f,
		ino:     ino,
		mode:    node.Mode,
		mtimeNS: node.MtimeNS,
		size:    node.Size,
	}
	if isSnapIno(ino) {
		sid, origIno := decodeSnapIno(ino)
		if exts, eerr := f.meta.SnapGetExtents(sid, origIno); eerr == nil {
			rh.exts = exts
		}
		return rh, nil
	}
	if isBackupIno(ino) {
		if exts, _, _, eerr := f.backupGetExtents(ino); eerr == nil {
			rh.exts = exts
		}
		return rh, nil
	}
	if node.State == meta.StateLocalDirty || node.State == meta.StateLocalOnly {
		stg := f.cache.StagingFilePath(node.Ino, node.LocalPath)
		if sf, serr := cache.OpenStaged(stg, os.O_RDONLY); serr == nil {
			rh.stgFile = sf
			return rh, nil
		}
		// Race: packer may have just committed it; re-read fresh clean state.
		if fresh, ferr := f.GetAttr(ino); ferr == nil {
			node = fresh
			rh.size = fresh.Size
		}
	}
	if exts, _, eerr := f.getCleanExtents(ino, node.Size); eerr == nil && len(exts) > 0 {
		rh.exts = exts
		seen := make(map[string]struct{}, len(exts))
		for _, ex := range exts {
			if _, dup := seen[ex.Blob.Hash]; !dup {
				seen[ex.Blob.Hash] = struct{}{}
				rh.pinnedHashes = append(rh.pinnedHashes, ex.Blob.Hash)
			}
		}
		f.packer.PinBlobs(rh.pinnedHashes)
	}
	return rh, nil
}

func (rh *ReadHandle) ReadAt(ctx context.Context, dest []byte, off int64) (int, error) {
	rh.mu.Lock()
	if rh.closed {
		rh.mu.Unlock()
		return 0, os.ErrClosed
	}
	stg := rh.stgFile
	sz := rh.size
	exts := rh.exts
	rh.mu.Unlock()

	// Normal fast path: read live inode so non-unlinked updates stay immediately visible.
	n, err := rh.fs.ReadAt(ctx, rh.ino, dest, off)
	if !errors.Is(err, meta.ErrNotFound) {
		return n, err
	}
	// POSIX unlink-while-open / rename-over-open fallback!
	if stg != nil {
		if off >= sz {
			if fi, serr := stg.Stat(); serr == nil {
				sz = fi.Size()
			}
		}
		if off >= sz {
			return 0, io.EOF
		}
		if off+int64(len(dest)) > sz {
			dest = dest[:sz-off]
		}
		return stg.ReadAt(dest, off)
	}
	if off >= sz {
		return 0, io.EOF
	}
	if off+int64(len(dest)) > sz {
		dest = dest[:sz-off]
	}
	if len(exts) == 0 {
		if len(dest) > 0 {
			clear(dest)
			return len(dest), nil
		}
		return 0, io.EOF
	}
	return rh.fs.readExtents(ctx, rh.ino, 0, isSnapIno(rh.ino) || isBackupIno(rh.ino), exts, dest, off)
}

func (rh *ReadHandle) Stat() *meta.Inode {
	rh.mu.Lock()
	defer rh.mu.Unlock()
	sz := rh.size
	if rh.stgFile != nil {
		if fi, err := rh.stgFile.Stat(); err == nil {
			sz = fi.Size()
		}
	}
	return &meta.Inode{
		Ino:     rh.ino,
		Kind:    meta.KindFile,
		Mode:    rh.mode,
		Size:    sz,
		MtimeNS: rh.mtimeNS,
		CtimeNS: rh.mtimeNS,
		State:   meta.StateCloudOnly,
	}
}

func (rh *ReadHandle) Close() error {
	rh.mu.Lock()
	if rh.closed {
		rh.mu.Unlock()
		return nil
	}
	rh.closed = true
	stg := rh.stgFile
	rh.stgFile = nil
	pinned := rh.pinnedHashes
	rh.pinnedHashes = nil
	rh.mu.Unlock()

	var cerr error
	if stg != nil {
		cerr = stg.Close()
	}
	rh.fs.packer.UnpinBlobs(pinned)
	return cerr
}
