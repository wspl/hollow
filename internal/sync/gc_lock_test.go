package hsync

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/store"
)

func lockStore(t *testing.T) (ObjectStore, string) {
	dir := t.TempDir()
	b, err := store.NewLocalDir(dir, 0)
	if err != nil {
		t.Fatal(err)
	}
	st, err := NewBackendObjectStore(b)
	if err != nil {
		t.Fatal(err)
	}
	return st, filepath.Join(dir, "sync", "gc")
}

func setLockTimes(t *testing.T, ttl, refresh, retry time.Duration) {
	a, b, c := gcLockTTL, gcLockRefresh, gcLockRetry
	gcLockTTL, gcLockRefresh, gcLockRetry = ttl, refresh, retry
	t.Cleanup(func() { gcLockTTL, gcLockRefresh, gcLockRetry = a, b, c })
}

func TestOnlyOneGCAtATime(t *testing.T) {
	setLockTimes(t, time.Hour, time.Hour, 5*time.Millisecond)
	st, _ := lockStore(t)
	var running, ran, refused atomic.Int32
	done := make(chan struct{})
	for range 8 {
		go func() {
			defer func() { done <- struct{}{} }()
			for range 20 {
				_, unlock, err := LockGC(context.Background(), st, [32]byte{}, "host")
				if errors.Is(err, ErrGCRunning) {
					refused.Add(1)
					continue
				}
				if err != nil {
					t.Error(err)
					return
				}
				if running.Add(1) != 1 {
					t.Error("two at the same time")
				}
				time.Sleep(time.Millisecond)
				ran.Add(1)
				running.Add(-1)
				unlock()
			}
		}()
	}
	for range 8 {
		<-done
	}
	if ran.Load() == 0 {
		t.Error("none got the lock")
	}
	t.Logf("%d ran, %d were refused", ran.Load(), refused.Load())
	if _, unlock, err := LockGC(context.Background(), st, [32]byte{}, "host"); err != nil {
		t.Errorf("a lock was left behind: %v", err)
	} else {
		unlock()
	}
}

func TestLockOfADeadGCExpires(t *testing.T) {
	setLockTimes(t, time.Hour, time.Hour, time.Millisecond)
	st, dir := lockStore(t)
	_, end, err := LockGC(context.Background(), st, [32]byte{}, "dead")
	if err != nil {
		t.Fatal(err)
	}
	defer end()
	_, _, err = LockGC(context.Background(), st, [32]byte{}, "host")
	if !errors.Is(err, ErrGCRunning) {
		t.Fatalf("got a lock that another gc has: %v", err)
	}
	files, _ := filepath.Glob(filepath.Join(dir, "*"))
	if len(files) != 1 {
		t.Fatalf("%d locks", len(files))
	}
	old := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(files[0], old, old); err != nil {
		t.Fatal(err)
	}
	_, unlock, err := LockGC(context.Background(), st, [32]byte{}, "host")
	if err != nil {
		t.Fatal(err)
	}
	unlock()
	if files, _ := filepath.Glob(filepath.Join(dir, "*")); len(files) != 0 {
		t.Errorf("left behind: %v", files)
	}
}

// A gc that is killed after it has brought back a deleted snapshot leaves that to the next one.
func TestNextGCFinishesDeletions(t *testing.T) {
	setLockTimes(t, time.Hour, time.Hour, time.Millisecond)
	ctx := context.Background()
	st, dir := lockStore(t)
	put := func(id string) {
		t.Helper()
		if _, err := PutBackupSnapshot(ctx, st, [32]byte{}, &BackupSnapshot{ID: id}); err != nil {
			t.Fatal(err)
		}
	}
	put("deleted")
	put("kept")
	_, end, err := LockGC(ctx, st, [32]byte{}, "dead")
	if err != nil {
		t.Fatal(err)
	}
	defer end()
	if err := DeleteBackupSnapshot(ctx, st, "deleted"); err != nil {
		t.Fatal(err)
	}
	put("deleted") // by the gc, which had read it before
	old := time.Now().Add(-2 * time.Hour)
	locks, _ := filepath.Glob(filepath.Join(dir, "*"+lockSuffix))
	if len(locks) != 1 {
		t.Fatalf("%d locks", len(locks))
	}
	if err := os.Chtimes(locks[0], old, old); err != nil {
		t.Fatal(err)
	}

	_, unlock, err := LockGC(ctx, st, [32]byte{}, "next")
	if err != nil {
		t.Fatal(err)
	}
	unlock()
	objs, err := st.ListObjects(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(objs) != 1 || objs[0].Path != BackupSnapshotObjectPath("kept") {
		t.Errorf("left: %+v", objs)
	}
	// Without a gc, nothing is written.
	if err := DeleteBackupSnapshot(ctx, st, "kept"); err != nil {
		t.Fatal(err)
	}
	if objs, err := st.ListObjects(ctx, ""); err != nil || len(objs) != 0 {
		t.Errorf("left: %+v, %v", objs, err)
	}
}

type failingPuts struct {
	ObjectStore
	fail atomic.Bool
}

func (f *failingPuts) PutObject(ctx context.Context, path string, data []byte) (string, error) {
	if f.fail.Load() {
		return "", errors.New("offline")
	}
	return f.ObjectStore.PutObject(ctx, path, data)
}

func TestGCStopsWhenItCannotKeepTheLock(t *testing.T) {
	setLockTimes(t, 200*time.Millisecond, 20*time.Millisecond, time.Millisecond)
	st, _ := lockStore(t)
	f := &failingPuts{ObjectStore: st}
	ctx, unlock, err := LockGC(context.Background(), f, [32]byte{}, "host")
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	time.Sleep(400 * time.Millisecond)
	if ctx.Err() != nil {
		t.Fatal("lost a lock that was kept")
	}
	f.fail.Store(true)
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("goes on without the lock")
	}
}
