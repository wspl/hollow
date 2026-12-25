package vfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/durable"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
)

// smallDisk is a disk of a given size with nothing on it but the files below dir.
type smallDisk struct {
	dir     string
	total   int64
	used    atomic.Int64 // by others
	minFree atomic.Int64
}

func (d *smallDisk) space(string) (free, total int64, err error) {
	free = d.total - d.used.Load()
	_ = filepath.WalkDir(d.dir, func(_ string, e fs.DirEntry, err error) error {
		if err == nil && !e.IsDir() {
			if fi, err := e.Info(); err == nil {
				free -= fi.Size()
			}
		}
		return nil
	})
	for {
		low := d.minFree.Load()
		if free >= low || d.minFree.CompareAndSwap(low, free) {
			return max(free, 0), d.total, nil
		}
	}
}

type offlineCloud struct {
	*store.LocalDir
	offline atomic.Bool
}

func (c *offlineCloud) PutPack(ctx context.Context, name string, data []byte) (string, error) {
	if c.offline.Load() {
		return "", errors.New("offline")
	}
	time.Sleep(5 * time.Millisecond)
	return c.LocalDir.PutPack(ctx, name, data)
}

func newOnSmallDisk(t *testing.T, total int64) (*FS, *smallDisk, *offlineCloud) {
	t.Helper()
	d := &smallDisk{dir: t.TempDir(), total: total}
	d.minFree.Store(total)
	m, err := meta.Open(filepath.Join(d.dir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	c, err := cache.New(filepath.Join(d.dir, "staging"), filepath.Join(d.dir, "cache"), 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	c.SetDiskSpace(d.space)
	c.SetMinFreeBytes(total / 8)
	l, err := store.NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	cloud := &offlineCloud{LocalDir: l}
	pcfg := pack.DefaultConfig()
	pcfg.TargetPackSize = 4 << 20
	f := New(DefaultConfig(), pcfg, [32]byte{1}, m, c, cloud)
	f.Start(t.Context())
	t.Cleanup(func() { f.Stop(); _ = m.Close() })
	return f, d, cloud
}

func noise(seed uint64, n int) []byte {
	b := make([]byte, n)
	r := rand.NewChaCha8([32]byte{byte(seed), byte(seed >> 8)})
	_, _ = r.Read(b)
	return b
}

// More is copied into the drive than fits on the disk. That takes as long as the uploads do, and never
// fills the disk: the metadata could not be written anymore, and without it nothing can be removed.
func TestCopyingMoreThanTheDiskHolds(t *testing.T) {
	const total, writers, files, size = 40 << 20, 8, 20, 1 << 20
	f, d, _ := newOnSmallDisk(t, total)
	ctx := t.Context()
	var wg sync.WaitGroup
	for w := range writers {
		wg.Go(func() {
			for i := range files {
				n, err := f.CreateFile(1, fmt.Sprint("f", w*files+i), 0o644)
				if err != nil {
					t.Error(err)
					return
				}
				raw := noise(uint64(w*files+i), size)
				for off := 0; off < size; off += 128 << 10 {
					if _, err := f.WriteAt(ctx, n.Ino, raw[off:off+128<<10], int64(off)); err != nil {
						t.Errorf("file %d: %v", w*files+i, err)
						return
					}
				}
				f.CloseFile(n.Ino)
			}
		})
	}
	wg.Wait()
	if err := f.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	if low := d.minFree.Load(); low < total/80 {
		t.Errorf("only %d KiB were free", low>>10)
	}
	for i := range writers * files {
		if !bytes.Equal(readFileByPathVFS(t, ctx, f, fmt.Sprint("/f", i)), noise(uint64(i), size)) {
			t.Fatalf("file %d is damaged", i)
		}
	}
}

// The disk has been full for a long time. Somebody deletes a large file and writes another one at once,
// before the space of the first is free.
func TestWritersWaitForWhatIsBeingDeleted(t *testing.T) {
	defer func(d time.Duration) { drainPatience = d }(drainPatience)
	drainPatience = 10 * time.Second
	f, d, _ := newOnSmallDisk(t, 40<<20)
	d.used.Store(40 << 20)
	f.lowSince.Store(time.Now().Add(-time.Hour).UnixNano())
	u := &f.unstaging
	u.mu.Lock()
	u.active, u.since = u.active+1, time.Now()
	u.mu.Unlock()
	go func() {
		time.Sleep(300 * time.Millisecond)
		d.used.Store(0)
		u.mu.Lock()
		u.endLocked()
		u.mu.Unlock()
		f.signalStagingFreed()
	}()
	n, err := f.CreateFile(1, "next", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(t.Context(), n.Ino, noise(1, 1<<20), 0); err != nil {
		t.Fatal(err)
	}
	f.CloseFile(n.Ino)
}

// What cannot be uploaded before it is complete, or not at all, has to fit on the disk.
func TestFileThatDoesNotFitOnTheDisk(t *testing.T) {
	const total = 40 << 20
	defer func(d time.Duration) { drainPatience = d }(drainPatience)
	drainPatience = 2 * time.Second
	f, d, cloud := newOnSmallDisk(t, total)
	ctx := t.Context()
	seed := uint64(0)
	write := func(name string, size int64) error {
		t.Helper()
		seed += 200 // what is in the cloud already needs no upload
		n, err := f.CreateFile(1, name, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		defer f.CloseFile(n.Ino)
		for off := int64(0); off < size; off += 1 << 20 {
			if _, err := f.WriteAt(ctx, n.Ino, noise(seed+uint64(off>>20), 1<<20), off); err != nil {
				return err
			}
		}
		return nil
	}
	if err := write("large", 100<<20); !durable.NoSpace(err) {
		t.Fatalf("%v", err)
	}
	if low := d.minFree.Load(); low < total/80 {
		t.Errorf("only %d KiB were free", low>>10)
	}
	if err := f.Unlink(1, "large"); err != nil {
		t.Fatal(err)
	}
	if err := write("small", 20<<20); err != nil {
		t.Fatal(err)
	}
	if err := f.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}

	// Without a connection, writers do not wait forever.
	cloud.offline.Store(true)
	var err error
	for i := 0; err == nil; i++ {
		if i > 100 {
			t.Fatal("the disk is never full")
		}
		err = write(fmt.Sprint("offline", i), 1<<20)
	}
	if low := d.minFree.Load(); !durable.NoSpace(err) || low < total/80 {
		t.Fatalf("%v; %d KiB were free", err, low>>10)
	}
	cloud.offline.Store(false)
	if err := f.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	if err := write("again", 20<<20); err != nil {
		t.Fatal(err)
	}

	// Something in the cloud that does not fit here cannot be changed, but it stays as it is.
	if err := f.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	d.used.Store(25 << 20)
	n, err := f.LookupPath("/again")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(ctx, n.Ino, []byte("x"), 0); !durable.NoSpace(err) {
		t.Fatalf("%v", err)
	}
	d.used.Store(0)
	if _, err := f.WriteAt(ctx, n.Ino, []byte("x"), 0); err != nil {
		t.Fatal(err)
	}
	f.CloseFile(n.Ino)
	if got := readFileByPathVFS(t, ctx, f, "/again"); len(got) != 20<<20 || got[0] != 'x' || !bytes.Equal(got[1:1<<20], noise(seed, 1<<20)[1:]) {
		t.Fatal("damaged")
	}
}
