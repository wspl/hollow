package vfs

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
)

func TestGCDeadPackZeroBandwidthAndZeroDecryptRepack(t *testing.T) {
	ctx := context.Background()
	pcfg := pack.DefaultConfig()
	pcfg.ChunkSize = 2 * 1024 * 1024
	pcfg.TargetPackSize = 4 * 1024 * 1024
	pcfg.Quiescence = 0
	fs, backend := newTestFS(t, pcfg)

	// 1. Write a 6 MiB large file (occupies its own dead-reclaimable packs) + 40 x 64 KiB small files (1 pack).
	bigData, _ := crypto.RandomBytes(6 * 1024 * 1024)
	bigNode, _ := fs.CreateFile(1, "movie.mkv", 0o644)
	_, _ = fs.WriteAt(ctx, bigNode.Ino, bigData, 0)
	fs.CloseFile(bigNode.Ino)

	dir, _ := fs.Mkdir(1, "album", 0o755)
	thumbs := make([][]byte, 40)
	for i := 0; i < 40; i++ {
		thumbs[i], _ = crypto.RandomBytes(64 * 1024)
		n, _ := fs.CreateFile(dir.Ino, fmt.Sprintf("pic_%02d.jpg", i), 0o644)
		_, _ = fs.WriteAt(ctx, n.Ino, thumbs[i], 0)
		fs.CloseFile(n.Ino)
	}
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}

	// Take a snapshot "v1" BEFORE deleting!
	snap1, err := fs.Meta().CreateSnapshot("v1", "initial")
	if err != nil || snap1.FileCount != 41 {
		t.Fatalf("create snapshot failed: %+v err=%v", snap1, err)
	}

	// Delete movie.mkv + 30 of the 40 pics (leaving 10 pics = 25% live ratio).
	if err := fs.Unlink(1, "movie.mkv"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 30; i++ {
		if err := fs.Unlink(dir.Ino, fmt.Sprintf("pic_%02d.jpg", i)); err != nil {
			t.Fatal(err)
		}
	}

	// Verify virtual /.snapshots/v1/movie.mkv and pic_00.jpg are STILL readable (and read-only)!
	_, _, _ = fs.Evict("/")
	snapPic, err := fs.LookupPath("/.snapshots/v1/album/pic_00.jpg")
	if err != nil {
		t.Fatalf("lookup in /.snapshots/v1 failed: %v", err)
	}
	buf := make([]byte, len(thumbs[0]))
	if n, err := fs.ReadAt(ctx, snapPic.Ino, buf, 0); err != nil || n != len(thumbs[0]) || !bytes.Equal(buf, thumbs[0]) {
		t.Fatalf("read from /.snapshots/v1 failed n=%d err=%v", n, err)
	}
	if _, err := fs.WriteAt(ctx, snapPic.Ino, []byte("x"), 0); err != meta.ErrReadOnly {
		t.Fatalf("expected ErrReadOnly writing snapshot, got %v", err)
	}

	// While snapshot "v1" exists, GC dry-run MUST find 0 dead packs and 0 sparse packs!
	dryProtected, err := fs.RunGC(ctx, GCOptions{DryRun: true, AllowRepack: true, MinLiveRatio: 0.60})
	if err != nil {
		t.Fatal(err)
	}
	if dryProtected.DeadPacks != 0 || dryProtected.SparsePacks != 0 {
		t.Fatalf("snapshot should protect all packs, got %+v", dryProtected)
	}

	// Now delete snapshot "v1" -> movie.mkv packs become 0% DEAD, album pack becomes 25% SPARSE!
	if err := fs.Meta().DeleteSnapshot("v1"); err != nil {
		t.Fatal(err)
	}
	dry, err := fs.RunGC(ctx, GCOptions{DryRun: true, AllowRepack: true, MinLiveRatio: 0.60})
	if err != nil {
		t.Fatal(err)
	}
	if dry.DeadPacks < 2 || dry.SparsePacks != 1 {
		t.Fatalf("expected >=2 dead packs (movie.mkv) and 1 sparse pack (album), got %+v", dry)
	}

	// Gear-1 (dead-only) GC: MUST reclaim dead packs with ZERO GETs and ZERO pack PUTs!
	getsBefore := backend.Stats().GetRequests.Load()
	putsBefore := backend.Stats().PutRequests.Load()
	repDead, err := fs.RunGC(ctx, GCOptions{AllowRepack: false, Permanent: false})
	if err != nil {
		t.Fatal(err)
	}
	if repDead.DeadPacks < 2 || !repDead.SnapshotUploaded {
		t.Fatalf("expected dead packs reclaimed + snapshot uploaded, got %+v", repDead)
	}
	if backend.Stats().GetRequests.Load() != getsBefore {
		t.Fatalf("dead-only GC should do 0 GETs, did %d", backend.Stats().GetRequests.Load()-getsBefore)
	}
	// The mandatory metadata snapshot, and the list of packs that comes with a new base.
	if n := backend.Stats().PutRequests.Load() - putsBefore; n != 2 {
		t.Fatalf("dead-only GC should do 2 PUTs, did %d", n)
	}

	// Gear-2 (full GC with zero-decrypt repack): compacts the 25%-live album pack into 1 tight pack!
	repCompact, err := fs.RunGC(ctx, GCOptions{AllowRepack: true, MinLiveRatio: 0.60, Permanent: true})
	if err != nil {
		t.Fatal(err)
	}
	if repCompact.SparsePacks != 1 || repCompact.NewPacks != 1 || repCompact.MovedBlobs != 10 || !repCompact.SnapshotUploaded {
		t.Fatalf("unexpected compact report: %+v", repCompact)
	}

	// Clear local cache completely and verify ALL 10 surviving pics read bit-exact from the newly compacted pack!
	_ = fs.Cache().ClearCleanCache()
	fs.ResetColdReadState()
	for i := 30; i < 40; i++ {
		n, err := fs.Lookup(dir.Ino, fmt.Sprintf("pic_%02d.jpg", i))
		if err != nil {
			t.Fatalf("lookup surviving pic_%02d: %v", i, err)
		}
		got := make([]byte, len(thumbs[i]))
		if _, err := fs.ReadAt(ctx, n.Ino, got, 0); err != nil || !bytes.Equal(got, thumbs[i]) {
			t.Fatalf("surviving pic_%02d mismatch after zero-decrypt repack: err=%v", i, err)
		}
	}

	// Verify disaster recovery from the post-GC cloud snapshot ALSO reads surviving pics cleanly!
	recDir := t.TempDir()
	_, cloudFiles, err := RecoverMetaDB(ctx, fs.masterKey, backend, filepath.Join(recDir, "meta.db"), "")
	if err != nil || cloudFiles != 10 {
		t.Fatalf("post-GC recover expected 10 files, got %d err=%v", cloudFiles, err)
	}
}

func TestPurgeScrubsAcrossSnapshots(t *testing.T) {
	ctx := context.Background()
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence = 0
	fs, _ := newTestFS(t, pcfg)

	secretData, _ := crypto.RandomBytes(100 * 1024)
	keepData, _ := crypto.RandomBytes(100 * 1024)
	n1, _ := fs.CreateFile(1, "secret.txt", 0o644)
	_, _ = fs.WriteAt(ctx, n1.Ino, secretData, 0)
	fs.CloseFile(n1.Ino)
	n2, _ := fs.CreateFile(1, "keep.txt", 0o644)
	_, _ = fs.WriteAt(ctx, n2.Ino, keepData, 0)
	fs.CloseFile(n2.Ino)
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	// Snapshot captures both files!
	if _, err := fs.Meta().CreateSnapshot("s1", ""); err != nil {
		t.Fatal(err)
	}

	// Purge secret.txt -> removes from BOTH active tree AND snapshot s1, repacks keep.txt, deletes old pack!
	removed, rep, err := fs.PurgePath(ctx, "/secret.txt", true)
	if err != nil {
		t.Fatal(err)
	}
	if removed < 2 || rep.NewPacks != 1 || rep.MovedBlobs != 1 {
		t.Fatalf("unexpected purge result: removed=%d rep=%+v", removed, rep)
	}
	if _, err := fs.LookupPath("/.snapshots/s1/secret.txt"); err != meta.ErrNotFound {
		t.Fatalf("secret.txt still visible in snapshot s1! err=%v", err)
	}
	// keep.txt MUST still be readable in both active tree and snapshot s1 after cache clear!
	_ = fs.Cache().ClearCleanCache()
	fs.ResetColdReadState()
	kn, err := fs.LookupPath("/.snapshots/s1/keep.txt")
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(keepData))
	if _, err := fs.ReadAt(ctx, kn.Ino, got, 0); err != nil || !bytes.Equal(got, keepData) {
		t.Fatalf("keep.txt corrupted after purge repack: err=%v", err)
	}
}

func TestOffloadHollowIgnoreAndRestore(t *testing.T) {
	ctx := context.Background()
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence = 0
	fs, _ := newTestFS(t, pcfg)

	work := t.TempDir()
	src := filepath.Join(work, "myproj")
	mnt := filepath.Join(work, "mnt")
	_ = os.MkdirAll(filepath.Join(src, "assets"), 0o755)
	_ = os.MkdirAll(filepath.Join(src, "target", "debug"), 0o755)
	_ = os.MkdirAll(filepath.Join(src, "node_modules", "pkg"), 0o755)
	_ = os.MkdirAll(mnt, 0o755)

	assetData, _ := crypto.RandomBytes(50 * 1024)
	_ = os.WriteFile(filepath.Join(src, "assets", "hero.png"), assetData, 0o644)
	_ = os.WriteFile(filepath.Join(src, "target", "debug", "huge.rlib"), bytes.Repeat([]byte{9}, 80*1024), 0o644)
	_ = os.WriteFile(filepath.Join(src, "node_modules", "pkg", "index.js"), []byte("module.exports={}"), 0o644)

	res, err := fs.OffloadLocalDirWithOptions(OffloadOptions{
		SrcDir:     src,
		MountPoint: mnt,
		Policy:     PolicyIgnoreLocal,
	})
	if err != nil {
		t.Fatal(err)
	}
	// With ignore-local policy, only assets/hero.png uploads; target/ and node_modules/ stay LOCAL_ONLY!
	if res.Files != 1 || res.LocalOnlyFiles != 2 {
		t.Fatalf("expected 1 uploadable + 2 local-only files, got %+v", res)
	}
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	st, _ := fs.Meta().Stats()
	if st.PackBytes > 60*1024 {
		t.Fatalf("ignored build artifacts leaked into cloud packs! packBytes=%d", st.PackBytes)
	}

	// Evict cloud file, then restore the whole folder back to a real local directory!
	_, _, _ = fs.Evict("/")
	restoredFiles, _, err := fs.RestoreLocalDir(ctx, src)
	if err != nil {
		t.Fatal(err)
	}
	if restoredFiles != 3 { // hero.png (from cloud) + 2 local-only files!
		t.Fatalf("expected 3 restored files, got %d", restoredFiles)
	}
	fi, err := os.Lstat(src)
	if err != nil || fi.Mode()&os.ModeSymlink != 0 || !fi.IsDir() {
		t.Fatalf("expected real restored directory at %s, got mode %v err=%v", src, fi.Mode(), err)
	}
	got, err := os.ReadFile(filepath.Join(src, "assets", "hero.png"))
	if err != nil || !bytes.Equal(got, assetData) {
		t.Fatalf("restored hero.png mismatch err=%v", err)
	}
}

type delayGCBackend struct {
	store.Backend
	putDelay     time.Duration
	delDelay     time.Duration
	maxDelInFl   atomic.Int64
	curDelInFl   atomic.Int64
	maxPutInFl   atomic.Int64
	curPutInFl   atomic.Int64
}

func (d *delayGCBackend) PutPack(ctx context.Context, packID string, data []byte) (string, error) {
	c := d.curPutInFl.Add(1)
	for {
		prev := d.maxPutInFl.Load()
		if c <= prev || d.maxPutInFl.CompareAndSwap(prev, c) {
			break
		}
	}
	defer d.curPutInFl.Add(-1)
	if d.putDelay > 0 {
		time.Sleep(d.putDelay)
	}
	return d.Backend.PutPack(ctx, packID, data)
}

func (d *delayGCBackend) Delete(ctx context.Context, remoteID string) error {
	c := d.curDelInFl.Add(1)
	for {
		prev := d.maxDelInFl.Load()
		if c <= prev || d.maxDelInFl.CompareAndSwap(prev, c) {
			break
		}
	}
	defer d.curDelInFl.Add(-1)
	if d.delDelay > 0 {
		time.Sleep(d.delDelay)
	}
	return d.Backend.Delete(ctx, remoteID)
}

func (d *delayGCBackend) Trash(ctx context.Context, remoteID string) error {
	return d.Delete(ctx, remoteID)
}

func TestGCWaveStreamingBoundedMemoryAndConcurrentDelete(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	m, err := meta.Open(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	c, err := cache.New(filepath.Join(tmp, "staging"), filepath.Join(tmp, "cache"), 16<<20)
	if err != nil {
		t.Fatal(err)
	}
	inner, err := store.NewLocalDir(filepath.Join(tmp, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	b := &delayGCBackend{Backend: inner}
	var key [32]byte
	for i := range key {
		key[i] = byte(i + 7)
	}
	pcfg := pack.DefaultConfig()
	pcfg.TargetPackSize = 128 * 1024
	pcfg.ChunkSize = 64 * 1024
	pcfg.Quiescence = 0
	pcfg.TinyQuiescence = 0
	pcfg.MaxUploads = 4
	fs := New(DefaultConfig(), pcfg, key, m, c, b)
	defer fs.Stop()

	// Seed 16 separate 128 KiB packs (each containing 4 x 32 KiB incompressible files), then delete 75% (3 of 4)
	// in every pack -> 16 sparse packs (25% live = 32 KiB live each = 512 KiB live total -> 4 compacted packs).
	surviving := make(map[string][]byte)
	for p := 0; p < 16; p++ {
		dir, err := fs.Mkdir(1, fmt.Sprintf("grp_%02d", p), 0o755)
		if err != nil {
			t.Fatal(err)
		}
		for f := 0; f < 4; f++ {
			fn, err := fs.CreateFile(dir.Ino, fmt.Sprintf("f_%d.bin", f), 0o644)
			if err != nil {
				t.Fatal(err)
			}
			raw, _ := crypto.RandomBytes(32 * 1024)
			if _, err := fs.WriteAt(ctx, fn.Ino, raw, 0); err != nil {
				t.Fatal(err)
			}
			fs.CloseFile(fn.Ino)
			if f == 0 {
				surviving[fmt.Sprintf("/grp_%02d/f_%d.bin", p, f)] = raw
			}
		}
		if err := fs.FlushAll(ctx); err != nil {
			t.Fatal(err)
		}
		for f := 1; f < 4; f++ {
			if err := fs.Unlink(dir.Ino, fmt.Sprintf("f_%d.bin", f)); err != nil {
				t.Fatal(err)
			}
		}
	}

	// Enable 60ms simulated cloud RTT for PutPack & Delete, with tiny 160 KiB MaxMemoryBytes (forces ~4 streaming waves!).
	b.putDelay = 60 * time.Millisecond
	b.delDelay = 60 * time.Millisecond
	b.maxPutInFl.Store(0)
	b.maxDelInFl.Store(0)

	t0 := time.Now()
	rep, err := fs.RunGC(ctx, GCOptions{
		MinLiveRatio:   0.60,
		TargetPackSize: 128 * 1024,
		MaxMemoryBytes: 160 * 1024, // tiny wave budget -> forces multi-wave streaming!
		AllowRepack:    true,
		Permanent:      true,
		SkipSnapshot:   true,
	})
	dt := time.Since(t0)
	if err != nil {
		t.Fatalf("wave GC failed: %v", err)
	}
	// Serial would be: 4 PutPacks (240ms) + 16 Deletes (960ms) = 1200ms+.
	// Concurrent 4-upload + 8-delete must achieve real parallelism!
	if b.maxDelInFl.Load() < 4 {
		t.Fatalf("expected concurrent cloud pack deletes (>=4 in-flight), got max=%d", b.maxDelInFl.Load())
	}
	if b.maxPutInFl.Load() < 2 {
		t.Fatalf("expected concurrent compacted pack uploads (>=2 in-flight), got max=%d", b.maxPutInFl.Load())
	}
	if rep.SparsePacks != 16 || rep.NewPacks > 5 {
		t.Fatalf("unexpected wave repack result (wave fragmentation?): %+v", rep)
	}
	t.Logf("[WAVE GC PASS] 16 sparse -> %d compacted packs in %v (maxPutParallel=%d maxDelParallel=%d reclaimed=%.1f KiB)",
		rep.NewPacks, dt, b.maxPutInFl.Load(), b.maxDelInFl.Load(), float64(rep.ReclaimedBytes)/1024)

	// Evict cache and verify all 16 surviving files are 100% bit-exact from compacted packs!
	_, _, _ = fs.Evict("/")
	for pth, want := range surviving {
		n, err := fs.LookupPath(pth)
		if err != nil {
			t.Fatalf("lookup %s: %v", pth, err)
		}
		got := make([]byte, len(want))
		if _, err := fs.ReadAt(ctx, n.Ino, got, 0); err != nil || !bytes.Equal(got, want) {
			t.Fatalf("corrupted %s after wave GC: err=%v", pth, err)
		}
	}
}

func TestGCBatchCommitOver1000DeadBlobs(t *testing.T) {
	ctx := context.Background()
	pcfg := pack.DefaultConfig()
	pcfg.TargetPackSize = 4 << 20
	pcfg.Quiescence = 0
	fs, _ := newTestFS(t, pcfg)

	dir, _ := fs.Mkdir(1, "many", 0o755)
	keep := make(map[string][]byte)
	total := 1000 // spans 3 SQL DELETE ... RETURNING batches (sqlBatchSize=400)
	if testing.Short() {
		total = 450 // still crosses sqlBatchSize=400 multi-batch boundary while keeping Tier-0 fast!
	}
	for i := 0; i < total; i++ {
		name := fmt.Sprintf("f_%04d.dat", i)
		fn, err := fs.CreateFile(dir.Ino, name, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		raw := []byte(fmt.Sprintf("hollow-batch-gc-unique-payload-%06d-pad", i))
		if _, err := fs.WriteAt(ctx, fn.Ino, raw, 0); err != nil {
			t.Fatal(err)
		}
		fs.CloseFile(fn.Ino)
		if i < 50 {
			keep[name] = raw
		}
	}
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	for i := 50; i < total; i++ {
		if err := fs.Unlink(dir.Ino, fmt.Sprintf("f_%04d.dat", i)); err != nil {
			t.Fatal(err)
		}
	}
	rep, err := fs.RunGC(ctx, GCOptions{
		MinLiveRatio: 0.60,
		AllowRepack:  true,
		Permanent:    true,
		SkipSnapshot: true,
	})
	if err != nil {
		t.Fatalf("RunGC: %v", err)
	}
	if rep.DeletedBlobs != total-50 || rep.MovedBlobs != 50 {
		t.Fatalf("expected %d deleted / 50 moved blobs, got %+v", total-50, rep)
	}
	_, _, _ = fs.Evict("/")
	for name, want := range keep {
		n, err := fs.LookupPath("/many/" + name)
		if err != nil {
			t.Fatalf("lookup %s: %v", name, err)
		}
		got := make([]byte, len(want))
		if _, err := fs.ReadAt(ctx, n.Ino, got, 0); err != nil || !bytes.Equal(got, want) {
			t.Fatalf("surviving %s corrupted after batch GC: err=%v", name, err)
		}
	}
}

func TestRemovePathRecursiveAndSafety(t *testing.T) {
	ctx := context.Background()
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence = 0
	fs, _ := newTestFS(t, pcfg)

	// 1. Refuse root / and /.snapshots
	if _, err := fs.RemovePath("/", true); err == nil {
		t.Fatal("expected error removing root /")
	}
	if _, err := fs.RemovePath("/.snapshots", true); err == nil {
		t.Fatal("expected error removing /.snapshots")
	}

	// 2. Build nested tree with both clean cloud files AND dirty staged files
	root, _ := fs.Mkdir(1, "proj", 0o755)
	sub, _ := fs.Mkdir(root.Ino, "node_modules", 0o755)
	for i := 0; i < 20; i++ {
		fn, _ := fs.CreateFile(sub.Ino, fmt.Sprintf("clean_%02d.js", i), 0o644)
		_, _ = fs.WriteAt(ctx, fn.Ino, bytes.Repeat([]byte{'c'}, 4096), 0)
		fs.CloseFile(fn.Ino)
	}
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		fn, _ := fs.CreateFile(sub.Ino, fmt.Sprintf("dirty_%02d.js", i), 0o644)
		_, _ = fs.WriteAt(ctx, fn.Ino, bytes.Repeat([]byte{'d'}, 4096), 0)
		fs.CloseFile(fn.Ino)
	}
	// Warm dirCache
	if _, err := fs.LookupDirIno("/proj/node_modules"); err != nil {
		t.Fatal(err)
	}

	// 3. Non-recursive RemovePath on non-empty dir must fail with ErrNotEmpty
	if _, err := fs.RemovePath("/proj/node_modules", false); err == nil {
		t.Fatal("expected ErrNotEmpty for non-recursive RemovePath on non-empty dir")
	}

	// 4. Recursive RemovePath deletes all 30 files + 1 dir atomically and frees all 10 dirty staging files!
	res, err := fs.RemovePath("/proj/node_modules", true)
	if err != nil {
		t.Fatalf("RemovePath(-r): %v", err)
	}
	if res.DeletedFiles != 30 || res.DeletedDirs != 1 || res.FreedStagingBytes != 10*4096 {
		t.Fatalf("unexpected RemoveResult: %+v", res)
	}
	// Verify dirCache was invalidated cleanly
	if _, err := fs.LookupDirIno("/proj/node_modules"); err == nil {
		t.Fatal("dirCache returned stale deleted directory!")
	}
	if sb := dirBytes(fs.Cache().StagingDir()); sb != 0 {
		t.Fatalf("staging leaked %d bytes after RemovePath(-r)", sb)
	}

	// 5. Active offload root protection: refuse deleting /offloads/app or /offloads, ALLOW /offloads/app/cache!
	work := t.TempDir()
	mnt := filepath.Join(work, "mnt")
	src := filepath.Join(work, "app")
	_ = os.MkdirAll(mnt, 0o755)
	_ = os.MkdirAll(filepath.Join(src, "cache"), 0o755)
	_ = os.WriteFile(filepath.Join(src, "main.go"), []byte("package main"), 0o644)
	_ = os.WriteFile(filepath.Join(src, "cache", "tmp.bin"), bytes.Repeat([]byte{'z'}, 8192), 0o644)

	if _, err := fs.OffloadLocalDirWithOptions(OffloadOptions{
		SrcDir:       src,
		MountPoint:   mnt,
		VaultRelPath: "/offloads/app",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := fs.RemovePath("/offloads/app", true); err == nil {
		t.Fatal("expected error removing active offload root /offloads/app")
	}
	if _, err := fs.RemovePath("/offloads", true); err == nil {
		t.Fatal("expected error removing parent containing active offload root")
	}
	// Subdirectory inside offloaded project MUST succeed!
	subRes, err := fs.RemovePath("/offloads/app/cache", true)
	if err != nil || subRes.DeletedFiles != 1 || subRes.DeletedDirs != 1 {
		t.Fatalf("expected RemovePath on offload subdir to succeed, got %+v err=%v", subRes, err)
	}
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
}
