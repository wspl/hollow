package vfs

import (
	"errors"
	"log"
	"sync"
	"time"

	"github.com/wspl/hollow/internal/meta"
)

// unstaging removes staged files that nothing needs any more. A power cut can undo the commit that made
// a file superfluous, and would then find the file gone. So each batch waits for Flush first, in the
// background, because deleting a folder with many files must not wait for the disk each time.
type unstaging struct {
	mu      sync.Mutex
	queue   map[stagedFile]int64 // to expected dirty_gen, -1 if the inode is gone
	busy    map[stagedFile]int64 // could not be removed, for retryUnstaging
	running bool                 // the queue is being worked on
	active  int                  // goroutines at work
	since   time.Time            // when the first of these has begun
	idle    *sync.Cond           // active has become 0
	flushed time.Time            // the last batch
	waiting int                  // for idle
	hurry   chan struct{}        // ends the pause between two batches
	warned  time.Time
}

// unstagePause is the time between two batches. While the metadata is being flushed, commits take
// longer, so a program that deletes and creates many files would be slowed down by constant flushing.
const unstagePause = 100 * time.Millisecond

// isStagingFull reports whether writers have to wait for space, or soon will.
func (f *FS) isStagingFull() bool {
	limit := f.cache.StagingMaxBytes()
	return limit > 0 && f.cache.StagingBytes() >= limit/2 || f.cache.IsLowDisk()
}

type stagedFile struct {
	ino       int64
	localPath string
}

// unstage removes the staged file of an inode soon, unless the inode needs it by then: with
// expectedGen >= 0, the inode has been uploaded and must not have changed since; with -1, it must not
// exist any more.
func (f *FS) unstage(ino, expectedGen int64, localPath string) {
	u := &f.unstaging
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.queue == nil {
		u.queue = make(map[stagedFile]int64)
	}
	if u.hurry == nil {
		u.hurry = make(chan struct{}, 1)
	}
	u.queue[stagedFile{ino, localPath}] = expectedGen
	if !u.running {
		u.running = true
		if u.active == 0 {
			u.since = time.Now()
		}
		u.active++
		go f.unstageQueued()
	}
}

func (f *FS) unstageQueued() {
	u := &f.unstaging
	u.mu.Lock()
	defer u.mu.Unlock()
	for len(u.queue) > 0 {
		if pause := unstagePause - time.Since(u.flushed); pause > 0 && u.waiting == 0 && !f.isStagingFull() {
			u.mu.Unlock()
			select {
			case <-time.After(pause):
			case <-u.hurry:
			}
			u.mu.Lock()
		}
		batch := u.queue
		u.queue = nil
		u.mu.Unlock()
		err := f.meta.Flush()
		if err == nil {
			for sf, gen := range batch {
				f.unstageFlushed(sf, gen)
			}
			f.signalStagingFreed()
		}
		u.mu.Lock()
		u.flushed = time.Now()
		if err != nil {
			if time.Since(u.warned) > time.Minute {
				u.warned = time.Now()
				log.Printf("warning: keeping %d staged files, because the metadata cannot be flushed: %v", len(batch), err)
			}
			for sf, gen := range batch {
				u.retryLocked(sf, gen)
			}
		}
	}
	u.running = false
	u.endLocked()
}

func (u *unstaging) retryLocked(sf stagedFile, expectedGen int64) {
	if u.busy == nil {
		u.busy = make(map[stagedFile]int64)
	}
	u.busy[sf] = expectedGen
}

func (u *unstaging) endLocked() {
	u.active--
	if u.active == 0 && u.idle != nil {
		u.idle.Broadcast()
	}
}

func (f *FS) unstageFlushed(sf stagedFile, expectedGen int64) {
	u := &f.unstaging
	mu := f.inoLock(sf.ino)
	remove := func() {
		defer mu.Unlock()
		if !f.unstageLocked(sf, expectedGen) {
			u.mu.Lock()
			u.retryLocked(sf, expectedGen)
			u.mu.Unlock()
		}
	}
	if mu.TryLock() {
		remove()
		return
	}
	// Whoever has the lock may be reading a large file from the cloud. The others need not wait for that.
	u.mu.Lock()
	u.active++
	u.mu.Unlock()
	go func() {
		mu.Lock()
		remove()
		f.signalStagingFreed()
		u.mu.Lock()
		u.endLocked()
		u.mu.Unlock()
	}()
}

// unstageLocked reports false if the file has to be removed later.
func (f *FS) unstageLocked(sf stagedFile, expectedGen int64) bool {
	if f.isOpenForWrite(sf.ino) {
		return expectedGen >= 0 // closing it decides again; a file without an inode waits for that
	}
	node, err := f.meta.GetInode(sf.ino)
	if err == nil && (expectedGen < 0 || node.State == meta.StateLocalDirty || node.State == meta.StateLocalOnly || node.DirtyGen != expectedGen) {
		return true
	}
	if err != nil && !errors.Is(err, meta.ErrNotFound) {
		return false
	}
	_, ok := f.cache.RemoveStagingFileStatus(sf.ino, sf.localPath)
	return ok
}

// unstagingSince returns since when staged files are about to go, or 0 if there are none.
func (f *FS) unstagingSince() int64 {
	f.unstaging.mu.Lock()
	defer f.unstaging.mu.Unlock()
	if f.unstaging.active == 0 {
		return 0
	}
	return f.unstaging.since.UnixNano()
}

// finishUnstaging waits until everything that was handed to unstage is dealt with.
func (f *FS) finishUnstaging() {
	u := &f.unstaging
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.idle == nil {
		u.idle = sync.NewCond(&u.mu)
	}
	u.waiting++
	defer func() { u.waiting-- }()
	for u.active > 0 {
		select {
		case u.hurry <- struct{}{}:
		default:
		}
		u.idle.Wait()
	}
}

// retryUnstaging tries again what could not be removed.
func (f *FS) retryUnstaging() {
	u := &f.unstaging
	u.mu.Lock()
	busy := u.busy
	u.busy = nil
	u.mu.Unlock()
	for sf, gen := range busy {
		f.unstage(sf.ino, gen, sf.localPath)
	}
}
