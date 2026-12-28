package vfs

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"testing"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
)

// Changing a few bytes of a large file downloads the rest. With one request after the other for each blob,
// that took hours.
func TestChangingALargeFileTakesFewRequests(t *testing.T) {
	const size, chunk = 40 << 20, 128 << 10
	for _, cacheSize := range []int64{256 << 20, 24 << 20, 100 << 10} {
		t.Run(fmt.Sprintf("cache of %d KiB", cacheSize>>10), func(t *testing.T) {
			dir := t.TempDir()
			m, err := meta.Open(filepath.Join(dir, "meta.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			c, err := cache.New(filepath.Join(dir, "staging"), filepath.Join(dir, "cache"), cacheSize)
			if err != nil {
				t.Fatal(err)
			}
			b, err := store.NewLocalDir(filepath.Join(dir, "cloud"), 0)
			if err != nil {
				t.Fatal(err)
			}
			pcfg := pack.DefaultConfig()
			pcfg.Quiescence, pcfg.ChunkSize = 0, chunk
			f := New(DefaultConfig(), pcfg, [32]byte{5}, m, c, b)
			defer f.Stop()
			ctx := context.Background()
			want := make([]byte, size)
			_, _ = rand.NewChaCha8([32]byte{7}).Read(want)
			copy(want[30<<20:], want[1<<20:2<<20]) // blobs that are used twice
			ino := writeAndFlushFile(t, ctx, f, 1, "things.blend", want)
			if err := f.FlushAll(ctx); err != nil {
				t.Fatal(err)
			}
			if _, _, err := f.Evict("/"); err != nil {
				t.Fatal(err)
			}
			f.ResetColdReadState()
			before := b.Stats().GetRequests.Load()
			if _, err := f.WriteAt(ctx, ino, []byte("changed"), 5<<20); err != nil {
				t.Fatal(err)
			}
			copy(want[5<<20:], "changed")
			n := b.Stats().GetRequests.Load() - before
			t.Logf("%d requests", n)
			if n > 20 {
				t.Errorf("%d requests for %d blobs", n, size/chunk)
			}
			got := make([]byte, size)
			if n, err := f.ReadAt(ctx, ino, got, 0); n != size || !bytes.Equal(got, want) {
				t.Fatalf("read %d bytes, %v", n, err)
			}
		})
	}
}
