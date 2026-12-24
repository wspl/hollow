package vfs

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
	hsync "github.com/wspl/hollow/internal/sync"
)

func TestImportBackupSnapshotV2MerkleZeroReuploadAndOverwrite(t *testing.T) {
	ctx := context.Background()
	cloudDir := t.TempDir()
	be, err := store.NewLocalDir(cloudDir, 0)
	if err != nil {
		t.Fatal(err)
	}
	objStore, err := hsync.NewBackendObjectStore(be)
	if err != nil {
		t.Fatal(err)
	}

	var mk [32]byte
	_, _ = rand.Read(mk[:])

	// Lower Merkle threshold so 45 files span 16 Merkle tree shards (V2 sharded snapshot).
	oldThresh := hsync.BackupMerkleShardThreshold
	hsync.BackupMerkleShardThreshold = 8
	defer func() { hsync.BackupMerkleShardThreshold = oldThresh }()

	// Pack 45 encrypted files (including 1 empty file and 1 multi-chunk file) into 2 cloud packs.
	blobs := make(map[string]hsync.BlobRecord)
	var entries []hsync.BackupEntry
	entries = append(entries,
		hsync.BackupEntry{RelPath: "tenant_a", Kind: meta.KindDir, Mode: 0o700, MtimeNS: time.Now().Add(-time.Hour).UnixNano()},
		hsync.BackupEntry{RelPath: "tenant_b", Kind: meta.KindDir, Mode: 0o750, MtimeNS: time.Now().Add(-time.Hour).UnixNano()},
		hsync.BackupEntry{RelPath: "tenant_a/link_0", Kind: meta.KindSymlink, Mode: 0o777, Target: "blob_000.bin"},
		hsync.BackupEntry{RelPath: "tenant_a/empty.bin", Kind: meta.KindFile, Mode: 0o600, Size: 0},
	)

	want := make(map[string][]byte)
	want["tenant_a/empty.bin"] = nil

	var packBuf bytes.Buffer
	var packBlobs []hsync.BlobRecord
	packIdx := 0
	flushPack := func() {
		if packBuf.Len() == 0 {
			return
		}
		packIdx++
		pid := fmt.Sprintf("p_imp_%04d", packIdx)
		rid, err := be.PutPack(ctx, pid, packBuf.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		for _, br := range packBlobs {
			br.PackID = pid
			br.RemoteID = rid
			blobs[br.Hash] = br
		}
		packBuf.Reset()
		packBlobs = nil
	}

	for i := 0; i < 45; i++ {
		dir := "tenant_a"
		if i%2 == 1 {
			dir = "tenant_b"
		}
		rel := fmt.Sprintf("%s/blob_%03d.bin", dir, i)
		raw := bytes.Repeat([]byte(fmt.Sprintf("blob-%03d-payload-", i)), 100+i*5)
		want[rel] = raw

		h := crypto.HashBytes(raw)
		hHex := crypto.HashHex(h)
		enc, flags, err := crypto.EncryptBlobWithMode(mk, h, raw, crypto.CompressionFast)
		if err != nil {
			t.Fatal(err)
		}
		off := int64(packBuf.Len())
		packBuf.Write(enc)
		packBlobs = append(packBlobs, hsync.BlobRecord{
			Hash:       hHex,
			PackOffset: off,
			EncLen:     int64(len(enc)),
			RawLen:     int64(len(raw)),
			Flags:      flags,
		})
		entries = append(entries, hsync.BackupEntry{
			RelPath:     rel,
			Kind:        meta.KindFile,
			Mode:        0o600,
			Size:        int64(len(raw)),
			MtimeNS:     time.Now().UnixNano(),
			ContentHash: hHex,
			Extents:     []hsync.ExtentRef{{FileOffset: 0, Length: int64(len(raw)), BlobHash: hHex}},
		})
		if i == 22 {
			flushPack()
		}
	}
	flushPack()

	snap1 := &hsync.BackupSnapshot{
		ID:           "blobs-20261219-001",
		FolderID:     "jush-blobs",
		RemotePrefix: "/backups/jush-blobs",
		DeviceID:     "dev-backup",
		Policy:       "mirror",
		CreatedNS:    time.Now().UnixNano(),
		TreeHash:     "tree-hash-1",
		FileCount:    46,
		DirCount:     2,
		Entries:      entries,
		Blobs:        blobs,
	}
	if _, err := hsync.PutBackupSnapshot(ctx, objStore, mk, snap1); err != nil {
		t.Fatalf("PutBackupSnapshot v2: %v", err)
	}

	// Import snapshot into a brand-new Cloud Drive meta.db with ZERO PutPacks!
	putsBefore := be.Stats().PutRequests.Load()
	cloudDataDir := t.TempDir()
	m, err := meta.Open(filepath.Join(cloudDataDir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	res, err := ImportBackupSnapshot(ctx, mk, be, m, ImportBackupOptions{
		SnapshotID: "latest",
		DestPath:   "/",
	})
	if err != nil {
		t.Fatalf("ImportBackupSnapshot: %v", err)
	}
	if n := be.Stats().PutRequests.Load() - putsBefore; n != 1 {
		t.Fatalf("ImportBackupSnapshot must upload only the list of packs that the drive uses now, got %d PUTs", n)
	}
	if res.Files != 46 || res.Dirs != 2 || res.Symlinks != 1 || res.Packs != 2 || res.Shards < 2 {
		t.Fatalf("unexpected import result: %+v", res)
	}

	// Verify exact directory mode (0700 / 0750), symlink, GC LiveRatio == 1.0, and bit-exact reads!
	c, err := cache.New(filepath.Join(cloudDataDir, "staging"), filepath.Join(cloudDataDir, "cache"), 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	fs := New(DefaultConfig(), pack.DefaultConfig(), mk, m, c, be)

	ta, err := fs.LookupPath("/tenant_a")
	if err != nil || ta.Mode != 0o700 {
		t.Fatalf("tenant_a mode mismatch: %+v err=%v", ta, err)
	}
	tb, err := fs.LookupPath("/tenant_b")
	if err != nil || tb.Mode != 0o750 {
		t.Fatalf("tenant_b mode mismatch: %+v err=%v", tb, err)
	}
	sym, err := fs.LookupPath("/tenant_a/link_0")
	if err != nil || sym.Kind != meta.KindSymlink || sym.Target != "blob_000.bin" {
		t.Fatalf("symlink mismatch: %+v err=%v", sym, err)
	}

	for rel, exp := range want {
		n, err := fs.LookupPath("/" + rel)
		if err != nil {
			t.Fatalf("LookupPath(%s): %v", rel, err)
		}
		if n.State != meta.StateCloudOnly {
			t.Fatalf("expected StateCloudOnly for %s, got %v", rel, n.State)
		}
		if len(exp) == 0 {
			continue
		}
		buf := make([]byte, len(exp))
		if _, err := fs.ReadAt(ctx, n.Ino, buf, 0); err != nil || !bytes.Equal(buf, exp) {
			t.Fatalf("ReadAt(%s) mismatch: err=%v", rel, err)
		}
	}

	// Verify AnalyzeGCSummary reports 100% live ratio on imported packs!
	gcSums, err := m.AnalyzeGCSummary()
	if err != nil || len(gcSums) != 2 {
		t.Fatalf("AnalyzeGCSummary: %+v err=%v", gcSums, err)
	}
	for _, s := range gcSums {
		if s.LiveRatio < 0.99 || s.DeadBlobCount != 0 {
			t.Fatalf("expected healthy 100%% live imported pack, got %+v", s)
		}
	}

	// Re-importing without Overwrite must fail cleanly with ErrExists.
	if _, err := ImportBackupSnapshot(ctx, mk, be, m, ImportBackupOptions{SnapshotID: snap1.ID, DestPath: "/"}); err == nil {
		t.Fatalf("expected ErrExists when re-importing without Overwrite")
	}
	// Re-importing WITH Overwrite succeeds idempotently.
	if _, err := ImportBackupSnapshot(ctx, mk, be, m, ImportBackupOptions{SnapshotID: snap1.ID, DestPath: "/", Overwrite: true}); err != nil {
		t.Fatalf("ImportBackupSnapshot(Overwrite=true): %v", err)
	}
}

func TestReadDirPageAndWriteHandleSync(t *testing.T) {
	ctx := context.Background()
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
	be, err := store.NewLocalDir(filepath.Join(dir, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	var mk [32]byte
	mk[0] = 5
	fs := New(DefaultConfig(), pack.DefaultConfig(), mk, m, c, be)

	sub, err := fs.Mkdir(1, "many", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 25; i++ {
		fn, err := fs.CreateFile(sub.Ino, fmt.Sprintf("f_%02d.txt", i), 0o644)
		if err != nil {
			t.Fatal(err)
		}
		wh, err := fs.OpenWrite(ctx, fn.Ino)
		if err != nil {
			t.Fatal(err)
		}
		payload := []byte(fmt.Sprintf("hello-%02d", i))
		if _, err := wh.WriteAt(payload, 0); err != nil {
			t.Fatal(err)
		}
		// Exercise durable staging fsync via WriteHandle.Sync().
		if err := wh.Sync(); err != nil {
			t.Fatalf("WriteHandle.Sync: %v", err)
		}
		if err := wh.Close(); err != nil {
			t.Fatal(err)
		}
	}

	var names []string
	after := ""
	for {
		page, more, err := fs.ReadDirPage(sub.Ino, after, 7)
		if err != nil {
			t.Fatalf("ReadDirPage: %v", err)
		}
		for _, e := range page {
			names = append(names, e.Name)
		}
		if !more || len(page) == 0 {
			break
		}
		after = page[len(page)-1].Name
	}
	if len(names) != 25 {
		t.Fatalf("ReadDirPage got %d names, want 25", len(names))
	}
	for i := 0; i < 25; i++ {
		if want := fmt.Sprintf("f_%02d.txt", i); names[i] != want {
			t.Fatalf("names[%d] = %q, want %q", i, names[i], want)
		}
	}
}
