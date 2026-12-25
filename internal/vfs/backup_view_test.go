package vfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
	hsync "github.com/wspl/hollow/internal/sync"
)

type countingObjectStore struct {
	hsync.ObjectStore
	lists atomic.Int64
	gets  atomic.Int64
}

func (c *countingObjectStore) ListObjects(ctx context.Context, prefix string) ([]hsync.CloudObject, error) {
	c.lists.Add(1)
	return c.ObjectStore.ListObjects(ctx, prefix)
}

func (c *countingObjectStore) GetObject(ctx context.Context, remoteID string) ([]byte, error) {
	c.gets.Add(1)
	return c.ObjectStore.GetObject(ctx, remoteID)
}

func putTestPack(t *testing.T, b store.Backend, key [32]byte, packID string, items map[string][]byte) map[string]hsync.BlobRecord {
	t.Helper()
	var packBuf bytes.Buffer
	records := make(map[string]hsync.BlobRecord, len(items))
	names := make([]string, 0, len(items))
	for k := range items {
		names = append(names, k)
	}
	for i := 0; i < len(names); i++ {
		for j := i + 1; j < len(names); j++ {
			if names[j] < names[i] {
				names[i], names[j] = names[j], names[i]
			}
		}
	}
	for _, k := range names {
		raw := items[k]
		h := crypto.HashBytes(raw)
		hexH := crypto.HashHex(h)
		enc, flags, err := crypto.EncryptBlob(key, h, raw, false)
		if err != nil {
			t.Fatalf("EncryptBlob %s: %v", k, err)
		}
		off := int64(packBuf.Len())
		packBuf.Write(enc)
		records[k] = hsync.BlobRecord{
			Hash:       hexH,
			PackID:     packID,
			PackOffset: off,
			EncLen:     int64(len(enc)),
			RawLen:     int64(len(raw)),
			Flags:      flags,
		}
	}
	rid, err := b.PutPack(context.Background(), packID, packBuf.Bytes())
	if err != nil {
		t.Fatalf("PutPack %s: %v", packID, err)
	}
	for k, br := range records {
		br.RemoteID = rid
		records[k] = br
	}
	return records
}

func TestBackupTimeTravelBlankMachineAndThumbnailPrefetch(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	key := [32]byte{0x42, 0x19, 0x77, 0x55}

	mb, err := store.NewLocalDir(filepath.Join(tmp, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	rawSyncStore, err := hsync.NewBackendObjectStore(mb)
	if err != nil {
		t.Fatal(err)
	}
	syncStore := &countingObjectStore{ObjectStore: rawSyncStore}

	// Build 100 cold thumbnails packed into a single pack + a sparse file + a symlink.
	rng := rand.New(rand.NewSource(99))
	thumbItems := make(map[string][]byte, 100)
	for i := 0; i < 100; i++ {
		buf := make([]byte, 16*1024)
		rng.Read(buf)
		thumbItems[fmt.Sprintf("thumbs/img_%03d.jpg", i)] = buf
	}
	thumbRecs := putTestPack(t, mb, key, "pack-thumbs-01", thumbItems)

	// Sparse 2 MiB file: non-zero data only at [0..64 KiB) and [1 MiB..1 MiB+64 KiB), holes elsewhere.
	headData := make([]byte, 64*1024)
	midData := make([]byte, 64*1024)
	rng.Read(headData)
	rng.Read(midData)
	sparseRecs := putTestPack(t, mb, key, "pack-sparse-01", map[string][]byte{
		"head": headData,
		"mid":  midData,
	})

	// Force V2 Merkle sharding for snap1 so we exercise V2 hydration too!
	origThresh := hsync.BackupMerkleShardThreshold
	hsync.BackupMerkleShardThreshold = 50
	defer func() { hsync.BackupMerkleShardThreshold = origThresh }()

	entries1 := make([]hsync.BackupEntry, 0, 105)
	blobs1 := make(map[string]hsync.BlobRecord, 105)
	entries1 = append(entries1, hsync.BackupEntry{RelPath: "thumbs", Kind: meta.KindDir, Mode: 0o755, MtimeNS: time.Now().UnixNano()})
	for i := 0; i < 100; i++ {
		rel := fmt.Sprintf("thumbs/img_%03d.jpg", i)
		br := thumbRecs[rel]
		blobs1[br.Hash] = br
		entries1 = append(entries1, hsync.BackupEntry{
			RelPath:     rel,
			Kind:        meta.KindFile,
			Mode:        0o644,
			Size:        br.RawLen,
			MtimeNS:     1700000000000000000,
			ContentHash: br.Hash,
			Extents:     []hsync.ExtentRef{{FileOffset: 0, Length: br.RawLen, BlobHash: br.Hash}},
		})
	}
	headBR := sparseRecs["head"]
	midBR := sparseRecs["mid"]
	blobs1[headBR.Hash] = headBR
	blobs1[midBR.Hash] = midBR
	entries1 = append(entries1,
		hsync.BackupEntry{
			RelPath: "sparse.img",
			Kind:    meta.KindFile,
			Mode:    0o644,
			Size:    2 * 1024 * 1024,
			MtimeNS: 1700000000000000000,
			Extents: []hsync.ExtentRef{
				{FileOffset: 0, Length: headBR.RawLen, BlobHash: headBR.Hash},
				{FileOffset: 1024 * 1024, Length: midBR.RawLen, BlobHash: midBR.Hash},
			},
		},
		hsync.BackupEntry{
			RelPath: "allzero.img",
			Kind:    meta.KindFile,
			Mode:    0o644,
			Size:    256 * 1024,
			MtimeNS: 1700000000000000000,
		},
		hsync.BackupEntry{
			RelPath: "current.img",
			Kind:    meta.KindSymlink,
			Mode:    0o777,
			Target:  "sparse.img",
			MtimeNS: 1700000000000000000,
		},
	)

	snap1 := &hsync.BackupSnapshot{
		Version:   hsync.WireFormatVersion,
		ID:        "srv-20261218-010000-aaa111",
		FolderID:  "srv",
		DeviceID:  "prod-server",
		CreatedNS: time.Now().Add(-2 * time.Hour).UnixNano(),
		FileCount: 102,
		DirCount:  1,
		Entries:   entries1,
		Blobs:     blobs1,
	}
	if _, err := hsync.PutBackupSnapshot(ctx, syncStore, key, snap1); err != nil {
		t.Fatalf("PutBackupSnapshot snap1: %v", err)
	}

	// Put 4 additional snapshots (total 5 > maxCachedBView=4) to verify 1-LIST and LRU eviction/re-hydration.
	for i := 2; i <= 5; i++ {
		msg := []byte(fmt.Sprintf("snapshot-version-%d-payload", i))
		recs := putTestPack(t, mb, key, fmt.Sprintf("pack-v%d", i), map[string][]byte{"note.txt": msg})
		br := recs["note.txt"]
		sn := &hsync.BackupSnapshot{
			Version:   hsync.WireFormatVersion,
			ID:        fmt.Sprintf("srv-20261218-0%d0000-bbb%03d", i, i),
			FolderID:  "srv",
			DeviceID:  "prod-server",
			CreatedNS: time.Now().Add(-time.Duration(6-i) * time.Minute).UnixNano(),
			FileCount: 1,
			Entries: []hsync.BackupEntry{{
				RelPath:     "note.txt",
				Kind:        meta.KindFile,
				Mode:        0o644,
				Size:        br.RawLen,
				ContentHash: br.Hash,
				Extents:     []hsync.ExtentRef{{FileOffset: 0, Length: br.RawLen, BlobHash: br.Hash}},
			}},
			Blobs: map[string]hsync.BlobRecord{br.Hash: br},
		}
		if _, err := hsync.PutBackupSnapshot(ctx, syncStore, key, sn); err != nil {
			t.Fatalf("PutBackupSnapshot snap%d: %v", i, err)
		}
	}

	// Completely BLANK second machine: empty meta.db, empty cache, SyncEnabled: false!
	m, err := meta.Open(filepath.Join(tmp, "blank-meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	c, err := cache.New(filepath.Join(tmp, "blank-staging"), filepath.Join(tmp, "blank-cache"), 64<<20)
	if err != nil {
		t.Fatal(err)
	}

	fs := New(Config{SyncEnabled: false}, pack.DefaultConfig(), key, m, c, mb)
	// Inject counting syncStore wrapper to assert exact LIST/GET request counts!
	fs.backupView.mu.Lock()
	fs.backupView.storeInit = true
	fs.backupView.syncStore = syncStore
	fs.backupView.mu.Unlock()
	fs.Start(ctx)
	defer fs.Stop()

	// 1. ReadDir("/") MUST make 0 backend requests!
	list0 := syncStore.lists.Load()
	gets0 := syncStore.gets.Load()
	packGets0 := mb.Stats().GetRequests.Load()
	if _, err := fs.ReadDir(1); err != nil {
		t.Fatalf("ReadDir(/): %v", err)
	}
	if dl := syncStore.lists.Load() - list0; dl != 0 {
		t.Fatalf("ReadDir(/) made %d LIST requests (want 0)", dl)
	}
	if dg := syncStore.gets.Load() - gets0; dg != 0 {
		t.Fatalf("ReadDir(/) made %d sync GET requests (want 0)", dg)
	}
	if dp := mb.Stats().GetRequests.Load() - packGets0; dp != 0 {
		t.Fatalf("ReadDir(/) made %d pack GET requests (want 0)", dp)
	}

	// 2. ReadDir("/.backups") MUST list all 5 snapshots in 1 LIST and 0 GETs!
	bRoot, err := fs.LookupPath("/.backups")
	if err != nil {
		t.Fatalf("LookupPath(/.backups): %v", err)
	}
	listBefore := syncStore.lists.Load()
	getsBefore := syncStore.gets.Load()
	bEntries, err := fs.ReadDir(bRoot.Ino)
	if err != nil {
		t.Fatalf("ReadDir(/.backups): %v", err)
	}
	if len(bEntries) != 5 {
		t.Fatalf("expected 5 backup snapshots, got %d", len(bEntries))
	}
	if dl := syncStore.lists.Load() - listBefore; dl != 1 {
		t.Fatalf("ReadDir(/.backups) made %d LISTs (want 1)", dl)
	}
	if dg := syncStore.gets.Load() - getsBefore; dg != 0 {
		t.Fatalf("ReadDir(/.backups) made %d GETs (want 0)", dg)
	}

	// Now ReadDir("/") should reveal ".backups" (still with 0 network requests!).
	listBefore = syncStore.lists.Load()
	rootEntries, err := fs.ReadDir(1)
	if err != nil {
		t.Fatal(err)
	}
	foundBackupsDir := false
	for _, e := range rootEntries {
		if e.Name == ".backups" {
			foundBackupsDir = true
		}
	}
	if !foundBackupsDir {
		t.Fatal("expected .backups to appear in ReadDir(/) after /.backups was listed")
	}
	if dl := syncStore.lists.Load() - listBefore; dl != 0 {
		t.Fatalf("second ReadDir(/) made %d LISTs (want 0)", dl)
	}

	// 3. Read all 100 cold thumbnails inside V2 Merkle-sharded snap1 on the blank machine:
	// First hydrate directory listing, then measure ONLY data GETs for the 100 thumbnails -> MUST be <= 2 GETs!
	thumbsDir, err := fs.LookupPath("/.backups/" + snap1.ID + "/thumbs")
	if err != nil {
		t.Fatalf("LookupPath thumbs: %v", err)
	}
	thumbList, err := fs.ReadDir(thumbsDir.Ino)
	if err != nil || len(thumbList) != 100 {
		t.Fatalf("ReadDir thumbs: len=%d err=%v", len(thumbList), err)
	}

	dataGets0 := mb.Stats().GetRequests.Load()
	for i := 0; i < 100; i++ {
		name := fmt.Sprintf("img_%03d.jpg", i)
		node, err := fs.Lookup(thumbsDir.Ino, name)
		if err != nil {
			t.Fatalf("Lookup %s: %v", name, err)
		}
		buf := make([]byte, node.Size)
		n, err := fs.ReadAt(ctx, node.Ino, buf, 0)
		if err != nil && !errors.Is(err, io.EOF) {
			t.Fatalf("ReadAt %s: %v", name, err)
		}
		want := thumbItems["thumbs/"+name]
		if n != len(want) || !bytes.Equal(buf, want) {
			t.Fatalf("thumbnail %s content mismatch", name)
		}
	}
	thumbGets := mb.Stats().GetRequests.Load() - dataGets0
	if thumbGets > 2 {
		t.Fatalf("100 cold thumbnails inside /.backups/ took %d GETs (want <= 2 via pack prefetch!)", thumbGets)
	}
	t.Logf("blank-machine 100 cold thumbnails in /.backups/ finished in %d GETs", thumbGets)

	// 4. Verify sparse file (holes = zero, non-zero regions exact), all-zero sparse file, and symlink target.
	spNode, err := fs.LookupPath("/.backups/" + snap1.ID + "/sparse.img")
	if err != nil {
		t.Fatalf("Lookup sparse.img: %v", err)
	}
	spBuf := make([]byte, spNode.Size)
	if n, err := fs.ReadAt(ctx, spNode.Ino, spBuf, 0); err != nil || int64(n) != spNode.Size {
		t.Fatalf("ReadAt sparse.img: n=%d err=%v", n, err)
	}
	if !bytes.Equal(spBuf[:64*1024], headData) || !bytes.Equal(spBuf[1024*1024:1024*1024+64*1024], midData) {
		t.Fatal("sparse.img non-zero regions mismatch")
	}
	// Check middle hole and trailing hole are strictly zero!
	for _, seg := range [][]byte{spBuf[64*1024 : 1024*1024], spBuf[1024*1024+64*1024:]} {
		for _, b := range seg {
			if b != 0 {
				t.Fatal("sparse.img hole was not zero-filled")
			}
		}
	}

	azNode, err := fs.LookupPath("/.backups/" + snap1.ID + "/allzero.img")
	if err != nil {
		t.Fatal(err)
	}
	azGets0 := mb.Stats().GetRequests.Load()
	azBuf := make([]byte, azNode.Size)
	for i := range azBuf {
		azBuf[i] = 0xff
	}
	if n, err := fs.ReadAt(ctx, azNode.Ino, azBuf, 0); err != nil || int64(n) != azNode.Size {
		t.Fatalf("ReadAt allzero.img: n=%d err=%v", n, err)
	}
	if mb.Stats().GetRequests.Load() != azGets0 {
		t.Fatal("allzero.img should serve 0 GETs")
	}
	for _, b := range azBuf {
		if b != 0 {
			t.Fatal("allzero.img was not zero-filled")
		}
	}

	symNode, err := fs.LookupPath("/.backups/" + snap1.ID + "/current.img")
	if err != nil {
		t.Fatal(err)
	}
	if symNode.Kind != meta.KindSymlink || symNode.Target != "sparse.img" || symNode.Size != int64(len("sparse.img")) {
		t.Fatalf("symlink mismatch: kind=%v target=%q size=%d", symNode.Kind, symNode.Target, symNode.Size)
	}

	// 5. Verify LRU eviction across 5 snapshots (> maxCachedBView=4) and seamless re-hydration of snap1!
	for i := 2; i <= 5; i++ {
		id := fmt.Sprintf("srv-20261218-0%d0000-bbb%03d", i, i)
		nn, err := fs.LookupPath("/.backups/" + id + "/note.txt")
		if err != nil {
			t.Fatalf("Lookup %s/note.txt: %v", id, err)
		}
		buf := make([]byte, nn.Size)
		if _, err := fs.ReadAt(ctx, nn.Ino, buf, 0); err != nil {
			t.Fatalf("ReadAt %s/note.txt: %v", id, err)
		}
		want := fmt.Sprintf("snapshot-version-%d-payload", i)
		if string(buf) != want {
			t.Fatalf("snap%d content got %q want %q", i, string(buf), want)
		}
	}
	fs.backupView.mu.Lock()
	cachedCount := len(fs.backupView.hydrated)
	fs.backupView.mu.Unlock()
	if cachedCount > maxCachedBView {
		t.Fatalf("hydrated backup cache exceeded LRU cap: %d > %d", cachedCount, maxCachedBView)
	}
	// Re-access snap1 (which was evicted) -> must seamlessly re-hydrate!
	reNode, err := fs.LookupPath("/.backups/" + snap1.ID + "/current.img")
	if err != nil || reNode.Target != "sparse.img" {
		t.Fatalf("re-hydration of evicted snap1 failed: node=%+v err=%v", reNode, err)
	}

	// 6. Strict read-only enforcement on every mutation API!
	assertRO := func(op string, err error) {
		t.Helper()
		if !errors.Is(err, meta.ErrReadOnly) {
			t.Fatalf("%s: expected meta.ErrReadOnly, got %v", op, err)
		}
	}
	_, err = fs.Mkdir(1, ".backups", 0o755)
	assertRO("Mkdir /.backups", err)
	_, err = fs.Mkdir(bRoot.Ino, "evil", 0o755)
	assertRO("Mkdir inside /.backups", err)
	_, err = fs.MkdirAll("/.backups/evil/sub", 0o755)
	assertRO("MkdirAll /.backups/evil/sub", err)
	_, err = fs.CreateFile(1, ".backups", 0o644)
	assertRO("CreateFile /.backups", err)
	_, err = fs.CreateFile(thumbsDir.Ino, "new.jpg", 0o644)
	assertRO("CreateFile inside snap", err)
	_, err = fs.Symlink(thumbsDir.Ino, "ln", "target")
	assertRO("Symlink inside snap", err)
	assertRO("SetAttr on file", fs.SetAttr(spNode.Ino, nil, nil))
	assertRO("Unlink inside snap", fs.Unlink(thumbsDir.Ino, "img_000.jpg"))
	assertRO("Rmdir inside snap", fs.Rmdir(bRoot.Ino, snap1.ID))
	assertRO("Rename from /.backups", fs.Rename(1, ".backups", 1, "renamed"))
	_, err = fs.RemovePath("/.backups/"+snap1.ID, true)
	assertRO("RemovePath snap", err)
	_, err = fs.WriteAt(ctx, spNode.Ino, []byte("x"), 0)
	assertRO("WriteAt snap file", err)
	assertRO("Truncate snap file", fs.Truncate(ctx, spNode.Ino, 0))
	_, err = fs.OpenWrite(ctx, spNode.Ino)
	assertRO("OpenWrite snap file", err)
}

// TestVFSGCRespectsBackupSnapshotPinsOnRepackAndDead verifies P0:
// Even with SyncEnabled=false, VFS Gear-1 (dead pack) and Gear-2 (sparse repack) must NEVER
// relocate or delete any pack whose blobs are pinned by a cloud BackupSnapshot.
func TestVFSGCRespectsBackupSnapshotPinsOnRepackAndDead(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	key := [32]byte{0x91, 0x92, 0x93, 0x94}

	mb, err := store.NewLocalDir(filepath.Join(tmp, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	m, err := meta.Open(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	// P3 check: newly created meta.db must have auto_vacuum=2 (INCREMENTAL).
	var autoVac int
	if err := m.QueryRowForTest(`PRAGMA auto_vacuum`, &autoVac); err == nil && autoVac != 2 {
		t.Fatalf("expected meta.db auto_vacuum=2 (INCREMENTAL), got %d", autoVac)
	}

	c, err := cache.New(filepath.Join(tmp, "stg"), filepath.Join(tmp, "cache"), 32<<20)
	if err != nil {
		t.Fatal(err)
	}
	pcfg := pack.DefaultConfig()
	pcfg.TargetPackSize = 4 << 20
	pcfg.Quiescence = time.Hour // not before FlushAll, or there may be several packs
	pcfg.TinyQuiescence = time.Hour

	fs := New(Config{SyncEnabled: false}, pcfg, key, m, c, mb)
	fs.Start(ctx)
	defer fs.Stop()

	// Write 4 distinct 32 KiB files so they pack together into ONE VFS pack.
	rng := rand.New(rand.NewSource(777))
	files := make(map[string][]byte, 4)
	for i := 0; i < 4; i++ {
		name := fmt.Sprintf("f_%d.bin", i)
		data := make([]byte, 32*1024)
		rng.Read(data)
		files[name] = data
		nd, err := fs.CreateFile(1, name, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := fs.WriteAt(ctx, nd.Ino, data, 0); err != nil {
			t.Fatal(err)
		}
	}
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}

	// Pin f_0.bin's blob inside a cloud BackupSnapshot (simulating shared-vault backup dedup).
	n0, err := fs.Lookup(1, "f_0.bin")
	if err != nil {
		t.Fatal(err)
	}
	exts0, err := m.GetExtents(n0.Ino)
	if err != nil || len(exts0) != 1 {
		t.Fatalf("expected 1 extent for f_0.bin, got %d err=%v", len(exts0), err)
	}
	b0 := exts0[0].Blob
	syncStore, err := hsync.NewBackendObjectStore(mb)
	if err != nil {
		t.Fatal(err)
	}
	snapID := "pin-20261218-040000-aabbcc"
	snap := &hsync.BackupSnapshot{
		Version:   hsync.BackupSnapshotVersionInline,
		ID:        snapID,
		FolderID:  "pin",
		DeviceID:  "srv",
		CreatedNS: time.Now().UnixNano(),
		FileCount: 1,
		Entries: []hsync.BackupEntry{{
			RelPath:     "f_0.bin",
			Kind:        meta.KindFile,
			Mode:        0o644,
			Size:        b0.RawLen,
			ContentHash: b0.Hash,
			Extents:     []hsync.ExtentRef{{FileOffset: 0, Length: b0.RawLen, BlobHash: b0.Hash}},
		}},
		Blobs: map[string]hsync.BlobRecord{
			b0.Hash: {
				Hash:       b0.Hash,
				PackID:     b0.PackID,
				RemoteID:   b0.RemoteID,
				PackOffset: b0.PackOffset,
				EncLen:     b0.EncLen,
				RawLen:     b0.RawLen,
				Flags:      b0.Flags,
			},
		},
	}
	if _, err := hsync.PutBackupSnapshot(ctx, syncStore, key, snap); err != nil {
		t.Fatal(err)
	}

	// 1. Delete f_1, f_2, f_3 in VFS -> pack drops to 25% live (sparse!).
	//    Run VFS Gear-2 GC (AllowRepack=true, Permanent=true): MUST NOT repack/delete the backup-pinned pack!
	for i := 1; i <= 3; i++ {
		if err := fs.Unlink(1, fmt.Sprintf("f_%d.bin", i)); err != nil {
			t.Fatal(err)
		}
	}
	rep1, err := fs.RunGC(ctx, GCOptions{
		AllowRepack:  true,
		MinLiveRatio: 0.60,
		Permanent:    true,
		SkipSnapshot: true,
	})
	if err != nil {
		t.Fatalf("VFS GC on sparse backup-pinned pack: %v", err)
	}
	if rep1.NewPacks != 0 || rep1.DeadPacks != 0 || rep1.SkippedGrace == 0 {
		t.Fatalf("VFS Gear-2 should have skipped backup-pinned sparse pack, got %+v", rep1)
	}
	// Verify /.backups/<snapID>/f_0.bin still reads bit-exact!
	fs.cache.EvictBlob(b0.Hash)
	bn, err := fs.LookupPath("/.backups/" + snapID + "/f_0.bin")
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, bn.Size)
	if _, err := fs.ReadAt(ctx, bn.Ino, got, 0); err != nil || !bytes.Equal(got, files["f_0.bin"]) {
		t.Fatalf("backup file corrupted after sparse VFS GC! err=%v", err)
	}

	// 2. Delete f_0.bin in VFS too -> pack is now 0% live in VFS, STILL pinned by BackupSnapshot!
	if err := fs.Unlink(1, "f_0.bin"); err != nil {
		t.Fatal(err)
	}
	rep2, err := fs.RunGC(ctx, GCOptions{
		AllowRepack:  true,
		Permanent:    true,
		SkipSnapshot: true,
	})
	if err != nil {
		t.Fatalf("VFS GC on dead backup-pinned pack: %v", err)
	}
	if rep2.DeadPacks != 0 || rep2.SkippedGrace == 0 {
		t.Fatalf("VFS Gear-1 deleted a backup-pinned pack! got %+v", rep2)
	}
	fs.cache.EvictBlob(b0.Hash)
	if _, err := fs.ReadAt(ctx, bn.Ino, got, 0); err != nil || !bytes.Equal(got, files["f_0.bin"]) {
		t.Fatalf("backup file corrupted after dead-pack VFS GC! err=%v", err)
	}

	// 3. Delete the BackupSnapshot -> now VFS GC cleanly reclaims the dead pack!
	if err := hsync.DeleteBackupSnapshot(ctx, syncStore, snapID); err != nil {
		t.Fatal(err)
	}
	rep3, err := fs.RunGC(ctx, GCOptions{
		AllowRepack:  true,
		Permanent:    true,
		SkipSnapshot: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if rep3.DeadPacks != 1 {
		t.Fatalf("expected dead pack to be reclaimed after deleting BackupSnapshot, got %+v", rep3)
	}
}
