package vfs

import (
	"context"
	"errors"
	"log"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/durable"
	"github.com/wspl/hollow/internal/meta"
)

// Sync makes everything that has been done to names and attributes durable, for fsync on folders.
func (f *FS) Sync() error { return f.meta.Flush() }

// SyncFile makes a file and its name durable, whoever has written it: a program may open a file only to
// call fsync.
func (f *FS) SyncFile(ino int64) error { return f.syncFile(ino, durable.File, f.meta.Flush) }

// HandOverFile is SyncFile with the promise that fsync(2) makes on this system. On macOS, that is less
// than SyncFile, and a fraction of the time; see durable.HandOver.
func (f *FS) HandOverFile(ino int64) error {
	return f.syncFile(ino, durable.HandOver, f.meta.HandOver)
}

// HandOver is Sync, see HandOverFile.
func (f *FS) HandOver() error { return f.meta.HandOver() }

func (f *FS) syncFile(ino int64, syncFile func(*os.File) error, syncMeta func() error) error {
	if wh := f.borrowWriter(ino); wh != nil {
		err := wh.sync(syncFile, syncMeta)
		if cerr := wh.Close(); err == nil {
			err = cerr
		}
		return err
	}
	if path, err := f.stagedPath(ino); err != nil {
		return err
	} else if path != "" {
		file, err := cache.OpenStaged(path, os.O_RDWR)
		if err == nil {
			err = syncFile(file)
			_ = file.Close()
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) { // it may have been uploaded just now
			return err
		}
	}
	return syncMeta()
}

// stagedPath returns the local file that holds the content of ino, or "" if the cloud has it.
func (f *FS) stagedPath(ino int64) (string, error) {
	if isSnapIno(ino) || isBackupIno(ino) {
		return "", nil
	}
	n, err := f.meta.GetInode(ino)
	if errors.Is(err, meta.ErrNotFound) {
		return "", nil // deleted while it is open
	}
	if err != nil || n.Kind != meta.KindFile || n.State != meta.StateLocalDirty && n.State != meta.StateLocalOnly {
		return "", err
	}
	return f.cache.StagingFilePath(ino, n.LocalPath), nil
}

// borrowWriter returns another handle for a file that is open for writing, or nil.
func (f *FS) borrowWriter(ino int64) *WriteHandle {
	inoMu := f.inoLock(ino)
	inoMu.Lock()
	defer inoMu.Unlock()
	f.writersMu.Lock()
	defer f.writersMu.Unlock()
	ow := f.writers[ino]
	if ow == nil {
		return nil
	}
	ow.mu.Lock()
	ow.refs++
	ow.mu.Unlock()
	return &WriteHandle{fs: f, ino: ino, w: ow}
}

const flushSoonDelay = time.Second

// flushSoon collects what has changed and flushes it together, see FS.FlushSoon.
type flushSoon struct {
	on atomic.Bool

	mu    sync.Mutex
	files map[int64]bool
	timer *time.Timer // set while something waits to be flushed

	flushing sync.Mutex
}

// FlushSoon makes every change durable about a second after it is made. It is for mounts whose driver
// answers fsync without passing it on, so that this process never learns what a program relies on.
func (f *FS) FlushSoon() { f.soon.on.Store(true) }

// changed notes that the content of ino has changed or, with 0, names or attributes.
func (f *FS) changed(ino int64) {
	s := &f.soon
	if !s.on.Load() {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if ino != 0 {
		if s.files == nil {
			s.files = make(map[int64]bool)
		}
		s.files[ino] = true
	}
	if s.timer == nil && s.on.Load() {
		s.timer = time.AfterFunc(flushSoonDelay, func() { s.flush(f) })
	}
}

func (s *flushSoon) flush(f *FS) {
	s.flushing.Lock()
	defer s.flushing.Unlock()
	s.mu.Lock()
	files, waiting := s.files, s.timer != nil
	s.files, s.timer = nil, nil
	s.mu.Unlock()
	if !waiting {
		return
	}
	var paths []string
	for ino := range files {
		if wh := f.borrowWriter(ino); wh != nil {
			paths = append(paths, wh.w.localPath)
			_ = wh.Flush()
			_ = wh.Close()
		} else if path, err := f.stagedPath(ino); err == nil && path != "" {
			paths = append(paths, path)
		}
	}
	// The content comes first: a name must not lead to a file that is still empty.
	err := durable.FilesLeft(context.Background(), paths)
	if ferr := f.meta.Flush(); err == nil {
		err = ferr
	}
	if err != nil {
		log.Printf("vfs: flush to disk: %v", err)
	}
}

func (s *flushSoon) stop(f *FS) {
	s.on.Store(false)
	s.mu.Lock()
	if s.timer != nil {
		s.timer.Stop()
	}
	s.mu.Unlock()
	s.flush(f)
}
