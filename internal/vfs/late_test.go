package vfs

import (
	"context"
	"runtime"
	"testing"

	"github.com/wspl/hollow/internal/crypto"
)

// A reader who is faster than the prefetches that were planned for him calls them off. They would
// download what he has read and what the small cache has dropped again.
func TestLatePrefetchesAreCalledOff(t *testing.T) {
	const size = 48 << 20
	ctx := context.Background()
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1)) // goroutines begin late
	env := newDevilEnv(t, 8<<20, 4<<20, 8<<20, 2<<20, 0, 0, 0)
	data, _ := crypto.RandomBytes(size)
	n, err := env.fs.CreateFile(1, "large", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.fs.WriteAt(ctx, n.Ino, data, 0); err != nil {
		t.Fatal(err)
	}
	env.fs.CloseFile(n.Ino)
	if err := env.fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	for range 10 {
		if _, _, err := env.fs.Evict("/"); err != nil {
			t.Fatal(err)
		}
		env.fs.ResetColdReadState()
		before := env.backend.getBytes.Load()
		if got, err := readAllVFS(ctx, env.fs, n.Ino, size, 512<<10); err != nil || shaHex(got) != shaHex(data) {
			t.Fatal(err)
		}
		env.fs.WaitPrefetch()
		if amp := float64(env.backend.getBytes.Load()-before) / size; amp > 1.04 {
			t.Errorf("downloaded %.2f times the file", amp)
		}
	}
}
