package store

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"testing"
)

// To gc, a listing that is empty by mistake means that nothing is in use.
func TestLocalDirReportsWhatItCannotList(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "vault")
	b, err := NewLocalDir(root, 0)
	if err != nil {
		t.Fatal(err)
	}
	if objs, err := b.ListObjects(ctx, "backups/"); err != nil || len(objs) != 0 {
		t.Fatalf("a new vault: %v, %v", objs, err)
	}
	if _, err := b.PutObject(ctx, "backups/a.bsnap.enc", []byte("a")); err != nil {
		t.Fatal(err)
	}
	if _, err := b.PutPack(ctx, "aabbcc", []byte("a")); err != nil {
		t.Fatal(err)
	}
	fails := func(what string) {
		t.Helper()
		if objs, err := b.ListObjects(ctx, "backups/"); err == nil {
			t.Errorf("%s: objects %v without an error", what, objs)
		}
		if packs, err := b.ListPacks(ctx); err == nil {
			t.Errorf("%s: packs %v without an error", what, packs)
		}
	}
	if runtime.GOOS != "windows" && os.Getuid() != 0 {
		dirs := []string{filepath.Join(root, "sync", "backups"), filepath.Join(root, "packs")}
		for _, d := range dirs {
			_ = os.Chmod(d, 0)
		}
		fails("unreadable")
		for _, d := range dirs {
			_ = os.Chmod(d, 0o700)
		}
	}
	if err := os.Rename(root, root+"-unmounted"); err != nil {
		t.Fatal(err)
	}
	fails("not mounted")
}

// Two machines that back up the same files write the same lists of them.
func TestLocalDirWritersOfTheSameObject(t *testing.T) {
	ctx := context.Background()
	b, err := NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	var data [][]byte
	for i := range 4 {
		data = append(data, bytes.Repeat([]byte{byte('a' + i)}, 1<<20+i))
	}
	for range 30 {
		var wg sync.WaitGroup
		for _, d := range data {
			wg.Go(func() {
				if _, err := b.PutObject(ctx, "trees/x.tree.enc", d); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		got, err := b.GetRange(ctx, "sync/trees/x.tree.enc", 0, -1)
		if err != nil || !slices.ContainsFunc(data, func(d []byte) bool { return bytes.Equal(d, got) }) {
			t.Fatalf("read %d bytes that nobody wrote, %v", len(got), err)
		}
	}
	if objs, err := b.ListObjects(ctx, ""); err != nil || len(objs) != 1 {
		t.Errorf("left behind: %v, %v", objs, err)
	}
}

func TestLocalDirBackend(t *testing.T) {
	ctx := context.Background()
	b, err := NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("0123456789abcdef"), 1024)
	rid, err := b.PutPack(ctx, "pack_a1", payload)
	if err != nil {
		t.Fatal(err)
	}
	part, err := b.GetRange(ctx, rid, 100, 256)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(part, payload[100:356]) {
		t.Fatal("range read mismatch")
	}
	full, err := b.GetRange(ctx, rid, 0, -1)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(full, payload) {
		t.Fatal("full read mismatch")
	}
	if err := b.Delete(ctx, rid); err != nil {
		t.Fatal(err)
	}

	// Verify SyncObjectStore PutObject + ListObjects + GetRange
	jData := []byte("encrypted-journal-batch-1")
	jRid, err := b.PutObject(ctx, "journals/mac-a1/seq_000000000001.jnl.enc", jData)
	if err != nil {
		t.Fatalf("PutObject: %v", err)
	}
	if _, err := b.PutObject(ctx, "devices/mac-a1/hb_000000000001.hb.enc", []byte("hb")); err != nil {
		t.Fatalf("PutObject hb: %v", err)
	}
	jnls, err := b.ListObjects(ctx, "journals/")
	if err != nil || len(jnls) != 1 || jnls[0].Name != "journals/mac-a1/seq_000000000001.jnl.enc" {
		t.Fatalf("ListObjects(journals/) unexpected: %+v err=%v", jnls, err)
	}
	gotJ, err := b.GetRange(ctx, jRid, 0, -1)
	if err != nil || !bytes.Equal(gotJ, jData) {
		t.Fatalf("GetRange sync object mismatch: err=%v got=%q", err, string(gotJ))
	}
}
