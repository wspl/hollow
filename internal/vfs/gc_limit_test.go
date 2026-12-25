package vfs

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/pack"
)

func TestGCWithALimitGoesOnNextTime(t *testing.T) {
	ctx := t.Context()
	cfg := pack.DefaultConfig()
	cfg.Quiescence = 0
	fs, _ := newTestFS(t, cfg)

	// Five packs, of which 1/16 to 5/16 are still in use.
	const size = 64 << 10
	kept := make(map[string][]byte)
	for p := range 5 {
		for i := range 16 {
			name := fmt.Sprintf("%d-%02d", p, i)
			data, _ := crypto.RandomBytes(size)
			n, err := fs.CreateFile(1, name, 0o644)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := fs.WriteAt(ctx, n.Ino, data, 0); err != nil {
				t.Fatal(err)
			}
			fs.CloseFile(n.Ino)
			kept[name] = data
		}
		if err := fs.FlushAll(ctx); err != nil {
			t.Fatal(err)
		}
	}
	for p := range 5 {
		for i := p + 1; i < 16; i++ {
			name := fmt.Sprintf("%d-%02d", p, i)
			if err := fs.Unlink(1, name); err != nil {
				t.Fatal(err)
			}
			delete(kept, name)
		}
	}

	opt := GCOptions{AllowRepack: true, MinLiveRatio: 0.6, Permanent: true, DryRun: true}
	all, err := fs.RunGC(ctx, opt)
	if err != nil {
		t.Fatal(err)
	}
	if all.SparsePacks != 5 || all.LeftPacks != 0 || all.MovedBlobs != 15 {
		t.Fatalf("%+v", *all)
	}
	opt.MaxMoveBytes = 7 * size // room for the first three packs
	for run, want := range []struct{ moved, left int }{{6, 2}, {4, 1}, {5, 0}} {
		for _, opt.DryRun = range []bool{true, false} {
			rep, err := fs.RunGC(ctx, opt)
			if err != nil {
				t.Fatal(err)
			}
			if rep.MovedBlobs != want.moved || rep.LeftPacks != want.left || rep.UploadBytes > opt.MaxMoveBytes {
				t.Fatalf("run %d, dry %v: %+v, want %+v", run, opt.DryRun, *rep, want)
			}
		}
	}

	_ = fs.Cache().ClearCleanCache()
	fs.ResetColdReadState()
	for name, want := range kept {
		n, err := fs.Lookup(1, name)
		if err != nil {
			t.Fatal(err)
		}
		got := make([]byte, size)
		if _, err := fs.ReadAt(ctx, n.Ino, got, 0); err != nil || !bytes.Equal(got, want) {
			t.Fatalf("%s is damaged: %v", name, err)
		}
	}
}
