package vfs

import (
	"context"
	"errors"
	"fmt"
	"log"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wspl/hollow/internal/meta"
)

// ErrNoIndex is returned to users who look into a new drive when what is in it could not be found out.
var ErrNoIndex = errors.New("the index of the vault could not be read yet")

// firstSync keeps users waiting until the index of the vault has arrived for the first time. The drive would
// look empty, and programs would take that for the truth.
type firstSync struct {
	missing atomic.Bool
	mu      sync.Mutex
	done    chan struct{} // closed after the first attempt
	err     error         // of the last attempt
}

// needsFirstSync reports whether the drive is empty only because nobody has asked the vault yet.
func (f *FS) needsFirstSync() bool {
	if f.syncEng == nil || !f.cfg.SyncEnabled || f.cfg.SyncInterval <= 0 {
		return false
	}
	if _, err := f.meta.LoadSyncKV(syncSeenKVKey); !errors.Is(err, meta.ErrNotFound) {
		return false
	}
	entries, err := f.meta.ListDirPage(1, "", 1)
	return err == nil && len(entries) == 0
}

func (f *FS) startFirstSync() {
	if !f.needsFirstSync() {
		return
	}
	s := &f.first
	s.done = make(chan struct{})
	s.missing.Store(true)
	log.Printf("sync: reading the index of the vault for the first time; programs that look into the drive wait for it")
	f.goPrefetch(func(ctx context.Context) {
		begin, wait := time.Now(), 2*time.Second
		for first := true; ; first = false {
			_, err := f.SyncNow(ctx, false)
			s.mu.Lock()
			if s.err = nil; err != nil {
				s.err = fmt.Errorf("%w: %w", ErrNoIndex, err)
			} else {
				s.missing.Store(false)
			}
			if first {
				close(s.done)
			}
			s.mu.Unlock()
			if err == nil {
				log.Printf("sync: the index has arrived after %.0fs", time.Since(begin).Seconds())
				debug.FreeOSMemory() // this took far more than what stays
				return
			}
			if ctx.Err() != nil {
				return
			}
			log.Printf("sync: the index could not be read, so the drive gives errors; trying again in %s: %v", wait, err)
			select {
			case <-time.After(wait):
			case <-ctx.Done():
				return
			}
			wait = min(2*wait, 30*time.Second)
		}
	})
}

// awaitIndex is called before anything is looked for in the root of the drive, or put there.
func (f *FS) awaitIndex() error {
	s := &f.first
	if !s.missing.Load() {
		return nil
	}
	select {
	case <-s.done:
	case <-f.stopCtx.Done():
		return ErrNoIndex
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}
