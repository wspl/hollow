package vfs

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
)

// movingCloud lets a gc run right before a download begins.
type movingCloud struct {
	*store.LocalDir
	before func()
	times  atomic.Int32 // so many times more
	inside atomic.Bool  // these are requests of the gc
}

func (c *movingCloud) GetRange(ctx context.Context, id string, off, n int64) ([]byte, error) {
	if c.before != nil && c.inside.CompareAndSwap(false, true) {
		if c.times.Add(-1) >= 0 {
			c.before()
		}
		c.inside.Store(false)
	}
	return c.LocalDir.GetRange(ctx, id, off, n)
}

// A gc can move what somebody is about to download, more than once. Nobody notices.
func TestBlobsThatMoveWhileTheyAreRead(t *testing.T) {
	const files, moves = 6, 3
	r := rand.NewChaCha8([32]byte{3})
	content := func(size int) []byte {
		b := make([]byte, size)
		_, _ = r.Read(b)
		return b
	}
	for name, use := range map[string]func(f *FS, want [][]byte) error{
		"read":                         func(f *FS, want [][]byte) error { return sameFile(f, "/dir/0", want[0]) },
		"read a file of several blobs": func(f *FS, want [][]byte) error { return sameFile(f, "/dir/5", want[5]) },
		"snapshot":                     func(f *FS, want [][]byte) error { return sameFile(f, "/.snapshots/before/dir/0", want[0]) },
		"edit": func(f *FS, want [][]byte) error {
			n, err := f.LookupPath("/dir/0")
			if err != nil {
				return err
			}
			if _, err := f.WriteAt(context.Background(), n.Ino, []byte("new"), 10); err != nil {
				return err
			}
			return sameFile(f, "/dir/0", append(append(bytes.Clone(want[0][:10]), "new"...), want[0][13:]...))
		},
		"fetch": func(f *FS, want [][]byte) error {
			res, err := f.Fetch(context.Background(), []string{"/dir"})
			if err == nil && (res.Fetched != res.Bytes || res.Files != files) {
				err = fmt.Errorf("%+v", res)
			}
			return err
		},
		"pin": func(f *FS, want [][]byte) error {
			_, err := f.Pin(context.Background(), "/dir", true, true)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			m, err := meta.Open(filepath.Join(dir, "meta.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			c, err := cache.New(filepath.Join(dir, "staging"), filepath.Join(dir, "cache"), 64<<20)
			if err != nil {
				t.Fatal(err)
			}
			l, err := store.NewLocalDir(filepath.Join(dir, "cloud"), 0)
			if err != nil {
				t.Fatal(err)
			}
			cloud := &movingCloud{LocalDir: l}
			pcfg := pack.DefaultConfig()
			pcfg.Quiescence, pcfg.ChunkSize = 0, 256<<10
			f := New(DefaultConfig(), pcfg, [32]byte{5}, m, c, cloud)
			defer f.Stop()
			ctx := t.Context()
			d, err := f.Mkdir(1, "dir", 0o755)
			if err != nil {
				t.Fatal(err)
			}
			var want [][]byte
			for i := range files {
				want = append(want, content(20_000+i*i*i*5000))
				writeAndFlushFile(t, ctx, f, d.Ino, fmt.Sprint(i), want[i])
			}
			if err := f.FlushAll(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := m.CreateSnapshot("before", ""); err != nil {
				t.Fatal(err)
			}
			if _, _, err := f.Evict("/"); err != nil {
				t.Fatal(err)
			}
			moved := 0
			cloud.before = func() {
				moved++
				writeAndFlushFile(t, ctx, f, 1, fmt.Sprint("small", moved), content(1000)) // two small packs become one
				if err := f.FlushAll(ctx); err != nil {
					t.Error(err)
				}
				at := func() string {
					exts, err := m.GetExtents(d.Ino + 1)
					if err != nil || len(exts) == 0 {
						return ""
					}
					return exts[0].Blob.PackID
				}
				was := at()
				if _, err := f.RunGC(ctx, GCOptions{MinLiveRatio: 0.75, MinPackSize: 64 << 20, AllowRepack: true, SkipSnapshot: true}); err != nil {
					t.Error(err)
				}
				if was != "" && at() == was {
					t.Error("the gc has not moved it")
				}
			}
			cloud.times.Store(moves)
			if err := use(f, want); err != nil {
				t.Error(err)
			}
			if moved != moves {
				t.Errorf("the gc ran %d times", moved)
			}
		})
	}
}

func sameFile(f *FS, name string, want []byte) error {
	n, err := f.LookupPath(name)
	if err != nil {
		return err
	}
	buf := make([]byte, len(want))
	if n, err := f.ReadAt(context.Background(), n.Ino, buf, 0); err != nil || n != len(want) || !bytes.Equal(buf, want) {
		return fmt.Errorf("%s: %d of %d bytes, %v", name, n, len(want), err)
	}
	return nil
}
