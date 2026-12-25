package meta

import (
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A caller may only share a flush that starts after it has called, because its commit may be newer than
// one that is under way.
func TestFlushIsSharedButNeverTooEarly(t *testing.T) {
	var fl flusher
	var commits, onDisk, flushes atomic.Int64
	sync1 := func() error {
		upTo := commits.Load()
		time.Sleep(time.Millisecond)
		onDisk.Store(upTo)
		flushes.Add(1)
		return nil
	}
	const callers, rounds = 32, 40
	var wg sync.WaitGroup
	for range callers {
		wg.Go(func() {
			for range rounds {
				mine := commits.Add(1)
				if err := fl.flush(sync1); err != nil {
					t.Error(err)
				}
				if got := onDisk.Load(); got < mine {
					t.Errorf("commit %d is not on the disk, only up to %d", mine, got)
				}
			}
		})
	}
	wg.Wait()
	if n := flushes.Load(); n > callers*rounds/4 {
		t.Errorf("%d flushes for %d calls", n, callers*rounds)
	}
}

func TestFlushReportsErrorsToAllWhoShareIt(t *testing.T) {
	var fl flusher
	broken := errors.New("disk is broken")
	var failed atomic.Int64
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			if err := fl.flush(func() error { time.Sleep(time.Millisecond); return broken }); errors.Is(err, broken) {
				failed.Add(1)
			}
		})
	}
	wg.Wait()
	if failed.Load() != 20 {
		t.Errorf("only %d of 20 callers know", failed.Load())
	}
	if err := fl.flush(func() error { return nil }); err != nil {
		t.Errorf("the error stays: %v", err)
	}
}

func TestFlushWithoutALog(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for range 2 {
		if err := s.Flush(); err != nil {
			t.Fatal(err)
		}
		if _, err := s.wdb.Exec(`PRAGMA wal_checkpoint(TRUNCATE)`); err != nil {
			t.Fatal(err)
		}
	}
}
