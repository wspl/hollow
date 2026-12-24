package vfs

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
)

func newSlowTestFS(t *testing.T, pcfg pack.Config, latency time.Duration) (*FS, *store.LocalDir) {
	t.Helper()
	dir := t.TempDir()
	m, err := meta.Open(filepath.Join(dir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	c, err := cache.New(filepath.Join(dir, "staging"), filepath.Join(dir, "cache"), 64*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	b, err := store.NewLocalDir(filepath.Join(dir, "cloud"), latency)
	if err != nil {
		t.Fatal(err)
	}
	var mk [32]byte
	mk[0] = 0x55
	mk[31] = 0xAA
	fs := New(DefaultConfig(), pcfg, mk, m, c, b)
	return fs, b
}

func shaHex(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

func countStagingEntries(stagingDir string) (files int, dirs int) {
	_ = filepath.WalkDir(stagingDir, func(p string, d os.DirEntry, err error) error {
		if err != nil || p == stagingDir {
			return nil
		}
		if d.IsDir() {
			dirs++
		} else {
			files++
		}
		return nil
	})
	return
}

// Scenario 1: AI batch-offloads 5 old projects with shared node_modules, .gitignore trap (.env + weights),
// empty __init__.py files, symlinks, all 3 policies, --evict, and verifies zero staging leaks & cross-project dedup.
func TestWeird_AIBatchOffloadDedupAndGitignoreSafety(t *testing.T) {
	ctx := context.Background()
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence = 0
	pcfg.TinyQuiescence = 0
	pcfg.TargetPackSize = 8 * 1024 * 1024
	pcfg.Compression = crypto.CompressionFast
	fs, _ := newSlowTestFS(t, pcfg, 0)

	work := t.TempDir()
	mnt := filepath.Join(work, "mnt")
	_ = os.MkdirAll(mnt, 0o755)

	// Shared dependencies repeated verbatim across projects (tests cross-project BLAKE3 dedup).
	sharedDeps := make(map[string][]byte)
	for i := 0; i < 20; i++ {
		sharedDeps[fmt.Sprintf("dep_%02d.js", i)], _ = crypto.RandomBytes(32 * 1024) // 640 KiB incompressible per proj
	}
	sharedWeights, _ := crypto.RandomBytes(512 * 1024)

	makeProj := func(name string) (string, map[string]string) {
		p := filepath.Join(work, name)
		_ = os.MkdirAll(filepath.Join(p, "src"), 0o755)
		_ = os.MkdirAll(filepath.Join(p, "node_modules", "shared"), 0o755)
		_ = os.MkdirAll(filepath.Join(p, "target", "debug"), 0o755)
		want := make(map[string]string)
		write := func(rel string, data []byte) {
			full := filepath.Join(p, rel)
			_ = os.WriteFile(full, data, 0o644)
			want[filepath.ToSlash(rel)] = shaHex(data)
		}
		// .gitignore lists .env, weights.safetensors, target/, node_modules/ -- Hollow MUST NOT blindly honor .gitignore!
		write(".gitignore", []byte(".env\nweights.safetensors\ntarget/\nnode_modules/\n"))
		write(".env", []byte("API_SECRET="+name+"_super_secret_token_999\n"))
		write("weights.safetensors", sharedWeights)
		write("src/__init__.py", nil) // 0-byte file!
		write("src/main.rs", []byte("fn main() { println!(\""+name+"\"); }\n"))
		for k, v := range sharedDeps {
			write(filepath.Join("node_modules", "shared", k), v)
		}
		write("target/debug/app.rlib", bytes.Repeat([]byte(name), 20*1024))
		_ = os.Symlink("src/main.rs", filepath.Join(p, "main_link.rs"))
		return p, want
	}

	// 1. Offload 3 projects with default PolicyUpload + EvictAfterUpload=true!
	var wantP1 map[string]string
	var p1 string
	for i := 1; i <= 3; i++ {
		p, w := makeProj(fmt.Sprintf("proj%d", i))
		if i == 1 {
			p1, wantP1 = p, w
		}
		res, err := fs.OffloadLocalDirWithOptions(OffloadOptions{
			SrcDir:           p,
			MountPoint:       mnt,
			Policy:           PolicyUpload,
			EvictAfterUpload: true,
		})
		if err != nil {
			t.Fatalf("offload proj%d: %v", i, err)
		}
		if res.Files != 26 || res.DroppedFiles != 0 || res.LocalOnlyFiles != 0 {
			t.Fatalf("proj%d expected 26 faithful files, got %+v", i, res)
		}
	}

	// 2. Dry-run + real offload proj4 with PolicyDropCaches (drops target/ and node_modules/, keeps .env & weights!).
	p4, _ := makeProj("proj4")
	dry4, err := fs.OffloadLocalDirWithOptions(OffloadOptions{
		SrcDir:           p4,
		MountPoint:       mnt,
		Policy:           PolicyDropCaches,
		EvictAfterUpload: true,
		DryRun:           true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if dry4.DroppedFiles != 21 || dry4.Files != 5 {
		t.Fatalf("proj4 dry-run expected 21 dropped + 5 upload (.gitignore/.env/weights/__init__/main.rs), got %+v", dry4)
	}
	// Dry-run MUST NOT move p4!
	if fi, err := os.Lstat(p4); err != nil || fi.Mode()&os.ModeSymlink != 0 {
		t.Fatalf("dry-run mutated %s!", p4)
	}
	res4, err := fs.OffloadLocalDirWithOptions(OffloadOptions{
		SrcDir:           p4,
		MountPoint:       mnt,
		Policy:           PolicyDropCaches,
		EvictAfterUpload: true,
	})
	if err != nil || res4.DroppedFiles != 21 || res4.Files != 5 {
		t.Fatalf("proj4 drop-caches failed: %+v err=%v", res4, err)
	}

	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}

	// Verify staging is 100% EMPTY (0 files AND 0 leftover import_* skeleton dirs!) and cache is 0 bytes!
	sf, sd := countStagingEntries(fs.Cache().StagingDir())
	if sf != 0 || sd != 0 {
		t.Fatalf("staging leaked after evict offload: files=%d dirs=%d", sf, sd)
	}
	if fs.Cache().CacheBytes() != 0 {
		t.Fatalf("expected 0 clean cache bytes with EvictAfterUpload=true, got %d", fs.Cache().CacheBytes())
	}

	// Verify cross-project BLAKE3 dedup saved massive bandwidth!
	// 3 projects * ~1.15 MiB shared random data = ~3.45 MiB raw, but only ~1.2 MiB should be uploaded!
	st, _ := fs.Meta().Stats()
	if st.PackBytes > 2*1024*1024 {
		t.Fatalf("cross-project dedup failed! expected <2 MiB packed, got %.2f MiB", float64(st.PackBytes)/(1<<20))
	}

	// Verify jobs report completed + significant dedup savings on proj2 & proj3!
	jobs := fs.ListJobs()
	if len(jobs) != 4 {
		t.Fatalf("expected 4 jobs, got %d", len(jobs))
	}
	var totalDedup int64
	for _, j := range jobs {
		if j.State != "completed" || j.ProgressPct != 100.0 {
			t.Fatalf("expected completed 100%% job, got %+v", j)
		}
		totalDedup += j.DedupedBytes
	}
	if totalDedup < 2*1024*1024 {
		t.Fatalf("expected >=2 MiB deduped across proj2/proj3/proj4, got %d bytes", totalDedup)
	}

	// Verify ListOffloadSummaries shows cloud_only for all 4 projects (even with 0-byte __init__.py)!
	sums, err := fs.ListOffloadSummaries()
	if err != nil || len(sums) != 4 {
		t.Fatalf("ListOffloadSummaries got %d err=%v", len(sums), err)
	}
	for _, s := range sums {
		if s.Status != "cloud_only" || s.DirtyFiles != 0 {
			t.Fatalf("expected cloud_only offload summary, got %+v", s)
		}
	}

	// Cold-read proj1's .env, weights.safetensors, and node_modules directly from cloud packs!
	for _, rel := range []string{".env", "weights.safetensors", "node_modules/shared/dep_00.js", "target/debug/app.rlib"} {
		n, err := fs.LookupPath(filepath.ToSlash(filepath.Join("offloads", filepath.Base(p1), rel)))
		if err != nil {
			t.Fatalf("lookup proj1/%s: %v", rel, err)
		}
		buf := make([]byte, n.Size)
		if _, err := fs.ReadAt(ctx, n.Ino, buf, 0); err != nil {
			t.Fatalf("cold read proj1/%s: %v", rel, err)
		}
		if shaHex(buf) != wantP1[rel] {
			t.Fatalf("proj1/%s SHA mismatch!", rel)
		}
	}
	// Verify proj4 dropped target/ and node_modules/ while keeping .env & weights.safetensors!
	if _, err := fs.LookupPath("/offloads/proj4/target"); err == nil {
		t.Fatal("proj4/target should have been dropped!")
	}
	if _, err := fs.LookupPath("/offloads/proj4/.env"); err != nil {
		t.Fatal("proj4/.env was wrongly dropped!")
	}
	if _, err := fs.LookupPath("/offloads/proj4/weights.safetensors"); err != nil {
		t.Fatal("proj4/weights.safetensors was wrongly dropped!")
	}
}

// Scenario 2: Chaotic mid-upload mutations inside an actively uploading offloaded directory:
// delete, overwrite via WriteHandle, truncate-to-0, grow small->large (>ChunkSize), rename, add new files,
// and hold an open WriteHandle throughout active uploads.
func TestWeird_ChaoticMidUploadMutations(t *testing.T) {
	skipInShort(t, "Tier-1 Weird Scenarios")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pcfg := pack.DefaultConfig()
	pcfg.ChunkSize = 512 * 1024       // 512 KiB chunks so growing to 1.5 MiB crosses large-file boundary!
	pcfg.TargetPackSize = 1024 * 1024 // 1 MiB packs so multiple packs upload concurrently!
	pcfg.MaxUploads = 2
	pcfg.Quiescence = 50 * time.Millisecond
	pcfg.TinyQuiescence = 50 * time.Millisecond

	fs, _ := newSlowTestFS(t, pcfg, 120*time.Millisecond)
	fs.Start(ctx)
	defer fs.Stop()

	work := t.TempDir()
	src := filepath.Join(work, "chaos_proj")
	mnt := filepath.Join(work, "mnt")
	_ = os.MkdirAll(src, 0o755)
	_ = os.MkdirAll(mnt, 0o755)

	want := make(map[string][]byte)
	for i := 0; i < 60; i++ {
		name := fmt.Sprintf("f_%02d.bin", i)
		d, _ := crypto.RandomBytes(96 * 1024) // 60 * 96 KiB = 5.76 MiB (~6 packs)
		_ = os.WriteFile(filepath.Join(src, name), d, 0o644)
		want[name] = d
	}

	res, err := fs.OffloadLocalDirWithOptions(OffloadOptions{
		SrcDir:           src,
		MountPoint:       mnt,
		Policy:           PolicyUpload,
		EvictAfterUpload: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	rootNode, err := fs.LookupPath(res.VaultPath)
	if err != nil {
		t.Fatal(err)
	}

	// Let packer start uploading initial packs...
	time.Sleep(100 * time.Millisecond)

	// 1. Delete f_00..f_09 mid-upload!
	for i := 0; i < 10; i++ {
		name := fmt.Sprintf("f_%02d.bin", i)
		if err := fs.Unlink(rootNode.Ino, name); err != nil {
			t.Fatalf("mid-upload unlink %s: %v", name, err)
		}
		delete(want, name)
	}

	// 2. Open f_10 with WriteHandle and hold it OPEN while mutating slowly across uploads!
	n10, err := fs.Lookup(rootNode.Ino, "f_10.bin")
	if err != nil {
		t.Fatal(err)
	}
	wh10, err := fs.OpenWrite(ctx, n10.Ino)
	if err != nil {
		t.Fatalf("OpenWrite f_10 mid-upload: %v", err)
	}
	_ = wh10.Truncate(0)
	slowPayload, _ := crypto.RandomBytes(120 * 1024)
	_, _ = wh10.WriteAt(slowPayload[:40*1024], 0)

	// 3. Overwrite f_11..f_19 mid-upload via WriteHandle!
	for i := 11; i < 20; i++ {
		name := fmt.Sprintf("f_%02d.bin", i)
		n, err := fs.Lookup(rootNode.Ino, name)
		if err != nil {
			t.Fatal(err)
		}
		wh, err := fs.OpenWrite(ctx, n.Ino)
		if err != nil {
			t.Fatalf("OpenWrite %s: %v", name, err)
		}
		_ = wh.Truncate(0)
		nd := []byte(fmt.Sprintf("OVERWRITTEN_MID_UPLOAD_%02d_", i))
		nd = append(nd, bytes.Repeat([]byte{byte(i)}, 30*1024)...)
		if _, err := wh.WriteAt(nd, 0); err != nil {
			t.Fatal(err)
		}
		if err := wh.Close(); err != nil {
			t.Fatal(err)
		}
		want[name] = nd
	}

	// 4. Truncate f_20..f_22 to 0 bytes mid-upload!
	for i := 20; i < 23; i++ {
		name := fmt.Sprintf("f_%02d.bin", i)
		n, _ := fs.Lookup(rootNode.Ino, name)
		if err := fs.Truncate(ctx, n.Ino, 0); err != nil {
			t.Fatalf("truncate %s: %v", name, err)
		}
		want[name] = nil
	}

	// 5. Grow f_25 from 96 KiB (small file) -> 1.5 MiB (large multi-chunk file > ChunkSize) mid-upload!
	n25, _ := fs.Lookup(rootNode.Ino, "f_25.bin")
	bigGrown, _ := crypto.RandomBytes(1536 * 1024)
	wh25, err := fs.OpenWrite(ctx, n25.Ino)
	if err != nil {
		t.Fatal(err)
	}
	_ = wh25.Truncate(0)
	if _, err := wh25.WriteAt(bigGrown, 0); err != nil {
		t.Fatal(err)
	}
	if err := wh25.Close(); err != nil {
		t.Fatal(err)
	}
	want["f_25.bin"] = bigGrown

	// 6. Rename f_26..f_28 into a brand new subdirectory!
	subDir, err := fs.Mkdir(rootNode.Ino, "moved", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	movedWant := make(map[string][]byte)
	for i := 26; i < 29; i++ {
		oldName := fmt.Sprintf("f_%02d.bin", i)
		newName := fmt.Sprintf("m_%02d.bin", i)
		if err := fs.Rename(rootNode.Ino, oldName, subDir.Ino, newName); err != nil {
			t.Fatalf("rename %s: %v", oldName, err)
		}
		movedWant[newName] = want[oldName]
		delete(want, oldName)
	}

	// 7. Create 15 brand-new files inside the offloaded folder mid-upload!
	for i := 0; i < 15; i++ {
		name := fmt.Sprintf("new_%02d.txt", i)
		n, err := fs.CreateFile(rootNode.Ino, name, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		d := []byte(fmt.Sprintf("brand new file %d created mid-upload\n", i))
		_, _ = fs.WriteAt(ctx, n.Ino, d, 0)
		fs.CloseFile(n.Ino)
		want[name] = d
	}

	// Finish writing slow open handle f_10 and close it!
	time.Sleep(180 * time.Millisecond)
	_, _ = wh10.WriteAt(slowPayload[40*1024:], 40*1024)
	if err := wh10.Close(); err != nil {
		t.Fatal(err)
	}
	want["f_10.bin"] = slowPayload

	// Flush everything cleanly!
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatalf("FlushAll after mid-upload chaos: %v", err)
	}

	// Check job converged to 100% completed with 10 skipped (deleted) files and 0 subtree dirty!
	jst, err := fs.GetJob(res.JobID)
	if err != nil {
		t.Fatal(err)
	}
	if jst.State != "completed" || jst.ProgressPct != 100.0 || jst.SkippedFiles != 10 || jst.SubtreeDirtyFiles != 0 {
		t.Fatalf("unexpected post-chaos job status: %+v", jst)
	}

	// Wipe local cache completely & verify EVERY surviving/overwritten/truncated/grown/moved/new file bit-exact!
	_ = fs.Cache().ClearCleanCache()
	fs.ResetColdReadState()
	sf, sd := countStagingEntries(fs.Cache().StagingDir())
	if sf != 0 || sd != 0 {
		t.Fatalf("staging leaked after mid-upload chaos: files=%d dirs=%d", sf, sd)
	}

	for name, expected := range want {
		n, err := fs.Lookup(rootNode.Ino, name)
		if err != nil {
			t.Fatalf("missing %s after chaos: %v", name, err)
		}
		if n.Size != int64(len(expected)) {
			t.Fatalf("%s size=%d want %d", name, n.Size, len(expected))
		}
		if len(expected) > 0 {
			got := make([]byte, len(expected))
			if _, err := fs.ReadAt(ctx, n.Ino, got, 0); err != nil || !bytes.Equal(got, expected) {
				t.Fatalf("%s content mismatch after chaos (err=%v)", name, err)
			}
		}
	}
	for name, expected := range movedWant {
		n, err := fs.Lookup(subDir.Ino, name)
		if err != nil {
			t.Fatalf("missing moved/%s: %v", name, err)
		}
		got := make([]byte, len(expected))
		if _, err := fs.ReadAt(ctx, n.Ino, got, 0); err != nil || !bytes.Equal(got, expected) {
			t.Fatalf("moved/%s mismatch: %v", name, err)
		}
	}
	for i := 0; i < 10; i++ {
		if _, err := fs.Lookup(rootNode.Ino, fmt.Sprintf("f_%02d.bin", i)); err == nil {
			t.Fatalf("deleted f_%02d.bin reappeared!", i)
		}
	}
}

// Scenario 3: Cancel + Restore RIGHT IN THE MIDDLE of an active --evict upload
// (mix of already-evicted CLOUD_ONLY files + still-dirty staging files + in-flight large file).
func TestWeird_MidUploadCancelAndRestoreNoLeaks(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pcfg := pack.DefaultConfig()
	pcfg.ChunkSize = 512 * 1024
	pcfg.TargetPackSize = 512 * 1024
	pcfg.MaxUploads = 1
	pcfg.Quiescence = 20 * time.Millisecond
	pcfg.TinyQuiescence = 20 * time.Millisecond

	fs, _ := newSlowTestFS(t, pcfg, 120*time.Millisecond)
	fs.Start(ctx)
	defer fs.Stop()

	work := t.TempDir()
	src := filepath.Join(work, "regret_proj")
	mnt := filepath.Join(work, "mnt")
	_ = os.MkdirAll(filepath.Join(src, "nested"), 0o755)
	_ = os.MkdirAll(mnt, 0o755)

	want := make(map[string]string)
	for i := 0; i < 30; i++ {
		rel := fmt.Sprintf("nested/file_%02d.bin", i)
		d, _ := crypto.RandomBytes(100 * 1024)
		_ = os.WriteFile(filepath.Join(src, rel), d, 0o644)
		want[rel] = shaHex(d)
	}
	big, _ := crypto.RandomBytes(1500 * 1024)
	_ = os.WriteFile(filepath.Join(src, "big.bin"), big, 0o644)
	want["big.bin"] = shaHex(big)

	res, err := fs.OffloadLocalDirWithOptions(OffloadOptions{
		SrcDir:           src,
		MountPoint:       mnt,
		Policy:           PolicyUpload,
		EvictAfterUpload: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Wait until AT LEAST 1 pack has synced & evicted to cloud, while plenty of files remain dirty!
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		st, _ := fs.GetJob(res.JobID)
		if st.SyncedFiles > 0 && st.RemainingFiles > 0 {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	midSt, _ := fs.GetJob(res.JobID)
	putsAtCancel := fs.Backend().Stats().PutRequests.Load()
	t.Logf("canceling+restoring mid-upload at synced=%d/%d remaining=%d puts=%d", midSt.SyncedFiles, midSt.InitialFiles, midSt.RemainingFiles, putsAtCancel)

	canceledSt, err := fs.CancelJob(ctx, res.JobID, true)
	if err != nil {
		t.Fatalf("CancelJob(restore=true): %v", err)
	}
	if canceledSt.State != "canceled" {
		t.Fatalf("expected canceled state, got %+v", canceledSt)
	}

	// Wait for any in-flight packer upload goroutine to finish cleanly.
	for fs.Packer().ActiveUploads() > 0 {
		time.Sleep(20 * time.Millisecond)
	}
	putsAfterCancel := fs.Backend().Stats().PutRequests.Load()
	// With MaxUploads=1 bounded dispatch, at most 1 already-in-flight pack may complete after cancel!
	if putsAfterCancel-putsAtCancel > 1 {
		t.Fatalf("cancel leaked %d queued pack PUTs after cancel (before=%d after=%d)!", putsAfterCancel-putsAtCancel, putsAtCancel, putsAfterCancel)
	}
	t.Logf("verified bounded cancellation: PUTs before cancel=%d, after cancel=%d (total packs avoided!)", putsAtCancel, putsAfterCancel)

	// Verify src is once again a REAL local directory (NOT symlink) and ALL 31 files are SHA-256 bit-exact!
	fi, err := os.Lstat(src)
	if err != nil || fi.Mode()&os.ModeSymlink != 0 || !fi.IsDir() {
		t.Fatalf("expected real restored dir at %s, got mode=%v err=%v", src, fi.Mode(), err)
	}
	for rel, expectedHash := range want {
		b, err := os.ReadFile(filepath.Join(src, rel))
		if err != nil {
			t.Fatalf("missing restored %s: %v", rel, err)
		}
		if shaHex(b) != expectedHash {
			t.Fatalf("corrupted restored %s!", rel)
		}
	}

	// Verify ZERO staging files or leftover import_* dirs leaked!
	sf, sd := countStagingEntries(fs.Cache().StagingDir())
	if sf != 0 || sd != 0 {
		t.Fatalf("staging leaked after mid-upload cancel+restore: files=%d dirs=%d", sf, sd)
	}
}

// Scenario 4: Cancel Project A (restore=false) must NOT cause FlushAll() to hang/loop on Project B!
func TestWeird_CancelWithoutRestoreDoesNotBlockOtherFlush(t *testing.T) {
	ctx := context.Background()
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence = 0
	fs, _ := newSlowTestFS(t, pcfg, 0)

	work := t.TempDir()
	mnt := filepath.Join(work, "mnt")
	pA := filepath.Join(work, "projA")
	pB := filepath.Join(work, "projB")
	_ = os.MkdirAll(mnt, 0o755)
	_ = os.MkdirAll(pA, 0o755)
	_ = os.MkdirAll(pB, 0o755)
	_ = os.WriteFile(filepath.Join(pA, "a.txt"), []byte("AAA"), 0o644)
	_ = os.WriteFile(filepath.Join(pB, "b.txt"), []byte("BBB"), 0o644)

	resA, err := fs.OffloadLocalDirWithOptions(OffloadOptions{SrcDir: pA, MountPoint: mnt, EvictAfterUpload: true})
	if err != nil {
		t.Fatal(err)
	}
	resB, err := fs.OffloadLocalDirWithOptions(OffloadOptions{SrcDir: pB, MountPoint: mnt, EvictAfterUpload: true})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := fs.CancelJob(ctx, resA.JobID, false); err != nil {
		t.Fatal(err)
	}

	// FlushAll MUST terminate cleanly (not loop forever on canceled projA) and upload projB!
	fctx, fcancel := context.WithTimeout(ctx, 5*time.Second)
	defer fcancel()
	if err := fs.FlushAll(fctx); err != nil {
		t.Fatalf("FlushAll failed/hung with canceled job: %v", err)
	}
	stA, _ := fs.GetJob(resA.JobID)
	stB, _ := fs.GetJob(resB.JobID)
	if stA.State != "canceled" || stA.SyncedFiles != 0 {
		t.Fatalf("projA should remain canceled & unsynced, got %+v", stA)
	}
	if stB.State != "completed" || stB.SyncedFiles != 1 {
		t.Fatalf("projB should be completed, got %+v", stB)
	}
	// projA file must STILL be readable via VFS from staging!
	na, err := fs.LookupPath("/offloads/projA/a.txt")
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 3)
	if _, err := fs.ReadAt(ctx, na.Ino, buf, 0); err != nil || string(buf) != "AAA" {
		t.Fatalf("canceled projA file unreadable: %q err=%v", string(buf), err)
	}
}

// Scenario 5: Two-tier quiescence prevents intermittent 1 KB writes from shattering into tiny packs.
func TestWeird_TwoTierQuiescencePrevents1KBPackStorm(t *testing.T) {
	skipInShort(t, "Tier-1 Weird Scenarios")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pcfg := pack.DefaultConfig()
	pcfg.Quiescence = 100 * time.Millisecond
	pcfg.TinyQuiescence = 600 * time.Millisecond
	pcfg.TinyBatchThreshold = 1024 * 1024 // 1 MiB
	fs, _ := newSlowTestFS(t, pcfg, 0)
	fs.Start(ctx)
	defer fs.Stop()

	dir, _ := fs.Mkdir(1, "notes", 0o755)
	// Write 6 x 1 KB files spaced 150ms apart (each gap > Quiescence 100ms, but < TinyQuiescence 600ms!).
	for i := 0; i < 6; i++ {
		n, _ := fs.CreateFile(dir.Ino, fmt.Sprintf("note_%02d.txt", i), 0o644)
		_, _ = fs.WriteAt(ctx, n.Ino, bytes.Repeat([]byte{byte('a' + i)}, 1024), 0)
		fs.CloseFile(n.Ino)
		time.Sleep(150 * time.Millisecond)
	}

	// Right after the last write (200ms after first gaps > Quiescence), ZERO tiny packs should have been prematurely uploaded!
	stMid, _ := fs.Meta().Stats()
	if stMid.PackCount != 0 {
		t.Fatalf("two-tier quiescence failed: uploaded %d premature tiny packs before TinyQuiescence!", stMid.PackCount)
	}

	// Wait for TinyQuiescence + ticker -> ALL 6 tiny files should coalesce into 1 single pack!
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		st, _ := fs.Meta().Stats()
		if st.DirtyFiles == 0 && st.PackCount > 0 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	stEnd, _ := fs.Meta().Stats()
	if stEnd.DirtyFiles != 0 || stEnd.PackCount != 1 {
		t.Fatalf("expected 1 coalesced pack after TinyQuiescence, got dirty=%d packs=%d", stEnd.DirtyFiles, stEnd.PackCount)
	}
}

// Scenario 6: 50 separate 100%-live tiny packs -> GC Small-Pack Compaction merges them into 1 pack,
// drastically reducing cold-read HTTP GETs, stays idempotent on 2nd run, and recovers cleanly on blank machine.
func TestWeird_Tiny1KBPackCompactionAndColdReadSpeedup(t *testing.T) {
	skipInShort(t, "Tier-1 Weird Scenarios")
	ctx := context.Background()
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence = 0
	pcfg.TinyQuiescence = 0
	fs, backend := newSlowTestFS(t, pcfg, 0)

	dirs := make([]*meta.Inode, 4)
	for d := 0; d < 4; d++ {
		dirs[d], _ = fs.Mkdir(1, fmt.Sprintf("dir_%d", d), 0o755)
	}

	// Simulate 50 days of daily 1 KB-4 KB edits flushed separately -> 50 separate 100%-live tiny packs!
	want := make(map[string][]byte)
	for i := 0; i < 50; i++ {
		dIdx := i % 4
		name := fmt.Sprintf("item_%02d.bin", i)
		payload, _ := crypto.RandomBytes(3 * 1024)
		n, _ := fs.CreateFile(dirs[dIdx].Ino, name, 0o644)
		_, _ = fs.WriteAt(ctx, n.Ino, payload, 0)
		fs.CloseFile(n.Ino)
		if err := fs.FlushAll(ctx); err != nil {
			t.Fatal(err)
		}
		want[fmt.Sprintf("/dir_%d/%s", dIdx, name)] = payload
	}

	stBefore, _ := fs.Meta().Stats()
	if stBefore.PackCount != 50 {
		t.Fatalf("expected 50 fragmented tiny packs before GC, got %d", stBefore.PackCount)
	}

	// Measure cold-read GET count for dir_0 (13 files scattered across 13 separate tiny packs) BEFORE compaction!
	_ = fs.Cache().ClearCleanCache()
	fs.ResetColdReadState()
	getsBefore := backend.Stats().GetRequests.Load()
	for i := 0; i < 50; i += 4 {
		p := fmt.Sprintf("/dir_0/item_%02d.bin", i)
		n, _ := fs.LookupPath(p)
		buf := make([]byte, len(want[p]))
		if _, err := fs.ReadAt(ctx, n.Ino, buf, 0); err != nil || !bytes.Equal(buf, want[p]) {
			t.Fatalf("pre-compact read %s failed: %v", p, err)
		}
	}
	coldGetsFragmented := backend.Stats().GetRequests.Load() - getsBefore
	if coldGetsFragmented < 10 {
		t.Fatalf("expected >=10 GETs on fragmented packs, got %d", coldGetsFragmented)
	}

	// Run GC with MinPackSize = 4 MiB -> merges all 50 tiny packs into 1 single pack!
	dry, err := fs.RunGC(ctx, GCOptions{DryRun: true, AllowRepack: true, MinLiveRatio: 0.60, MinPackSize: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	if dry.TinyPacks != 50 || dry.DeadPacks != 0 || dry.SparsePacks != 0 {
		t.Fatalf("expected dry-run TinyPacks=50, got %+v", dry)
	}
	rep, err := fs.RunGC(ctx, GCOptions{AllowRepack: true, MinLiveRatio: 0.60, MinPackSize: 4 << 20, Permanent: true})
	if err != nil {
		t.Fatal(err)
	}
	if rep.TinyPacks != 50 || rep.NewPacks != 1 || rep.MovedBlobs != 50 || !rep.SnapshotUploaded {
		t.Fatalf("unexpected tiny-pack compaction report: %+v", rep)
	}
	stAfter, _ := fs.Meta().Stats()
	if stAfter.PackCount != 1 {
		t.Fatalf("expected 1 pack after tiny compaction, got %d", stAfter.PackCount)
	}

	// Running GC a 2nd time MUST be an idempotent 0-work no-op (single lone tiny pack must NOT repack itself)!
	putsBefore := backend.Stats().PutRequests.Load()
	rep2, err := fs.RunGC(ctx, GCOptions{AllowRepack: true, MinLiveRatio: 0.60, MinPackSize: 4 << 20, Permanent: true})
	if err != nil {
		t.Fatal(err)
	}
	if rep2.TinyPacks != 0 || rep2.NewPacks != 0 || backend.Stats().PutRequests.Load() != putsBefore {
		t.Fatalf("2nd GC was not idempotent! rep2=%+v", rep2)
	}

	// Measure cold-read GET count for ALL 50 files AFTER compaction -> should be <= 2 GETs total!
	_ = fs.Cache().ClearCleanCache()
	fs.ResetColdReadState()
	getsAfterStart := backend.Stats().GetRequests.Load()
	for p, expected := range want {
		n, err := fs.LookupPath(p)
		if err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, len(expected))
		if _, err := fs.ReadAt(ctx, n.Ino, buf, 0); err != nil || !bytes.Equal(buf, expected) {
			t.Fatalf("post-compact cold read %s failed: %v", p, err)
		}
	}
	coldGetsCompacted := backend.Stats().GetRequests.Load() - getsAfterStart
	t.Logf("tiny-pack compaction cold GETs: %d (13 files fragmented) -> %d (ALL 50 files compacted)", coldGetsFragmented, coldGetsCompacted)
	if coldGetsCompacted > 2 {
		t.Fatalf("expected <=2 GETs for all 50 compacted files, got %d", coldGetsCompacted)
	}

	// Verify blank-machine recovery after tiny-pack compaction!
	recDir := t.TempDir()
	_, cloudFiles, err := RecoverMetaDB(ctx, fs.masterKey, backend, filepath.Join(recDir, "meta.db"), "")
	if err != nil || cloudFiles != 50 {
		t.Fatalf("post-compaction recover expected 50 files, got %d err=%v", cloudFiles, err)
	}
}

// Scenario 7: Edit/patch a file inside an --evict offloaded directory AFTER it was evicted to CLOUD_ONLY
// and its original staging/import_* directory was completely pruned!
func TestWeird_EvictedOffloadFileReEditedAndReSynced(t *testing.T) {
	ctx := context.Background()
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence = 0
	fs, _ := newSlowTestFS(t, pcfg, 0)

	work := t.TempDir()
	src := filepath.Join(work, "patchme")
	mnt := filepath.Join(work, "mnt")
	_ = os.MkdirAll(src, 0o755)
	_ = os.MkdirAll(mnt, 0o755)

	orig := bytes.Repeat([]byte("A"), 4096)
	_ = os.WriteFile(filepath.Join(src, "doc.txt"), orig, 0o644)

	res, err := fs.OffloadLocalDirWithOptions(OffloadOptions{
		SrcDir:           src,
		MountPoint:       mnt,
		EvictAfterUpload: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	if sf, sd := countStagingEntries(fs.Cache().StagingDir()); sf != 0 || sd != 0 {
		t.Fatalf("expected 0 staging entries after evict, got %d/%d", sf, sd)
	}

	// Now patch bytes [100..110) and append at offset 4096 on the CLOUD_ONLY file!
	n, err := fs.LookupPath(res.VaultPath + "/doc.txt")
	if err != nil {
		t.Fatal(err)
	}
	if n.State != meta.StateCloudOnly {
		t.Fatalf("expected CLOUD_ONLY before re-edit, got %s", n.State)
	}
	if _, err := fs.WriteAt(ctx, n.Ino, []byte("PATCHED123"), 100); err != nil {
		t.Fatalf("re-edit pwrite on evicted offload file failed: %v", err)
	}
	if _, err := fs.WriteAt(ctx, n.Ino, []byte("_TAIL"), 4096); err != nil {
		t.Fatalf("re-edit append failed: %v", err)
	}
	fs.CloseFile(n.Ino)
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}

	// Verify re-synced file is evicted again (EvictOnSync preserved) and reads bit-exact!
	n2, _ := fs.LookupPath(res.VaultPath + "/doc.txt")
	if n2.State != meta.StateCloudOnly {
		t.Fatalf("expected CLOUD_ONLY after re-sync, got %s", n2.State)
	}
	want := make([]byte, 4096+5)
	copy(want, orig)
	copy(want[100:110], []byte("PATCHED123"))
	copy(want[4096:], []byte("_TAIL"))
	got := make([]byte, len(want))
	if _, err := fs.ReadAt(ctx, n2.Ino, got, 0); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("re-edited cold read mismatch err=%v", err)
	}
}

// Scenario 8: Double-offload rejection and same-basename collision rollback safety!
func TestWeird_DoubleOffloadAndSameBasenameCollision(t *testing.T) {
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence = 0
	fs, _ := newSlowTestFS(t, pcfg, 0)

	work := t.TempDir()
	mnt := filepath.Join(work, "mnt")
	p1 := filepath.Join(work, "teamA", "app")
	p2 := filepath.Join(work, "teamB", "app")
	_ = os.MkdirAll(mnt, 0o755)
	_ = os.MkdirAll(p1, 0o755)
	_ = os.MkdirAll(p2, 0o755)
	_ = os.WriteFile(filepath.Join(p1, "id.txt"), []byte("teamA"), 0o644)
	_ = os.WriteFile(filepath.Join(p2, "id.txt"), []byte("teamB"), 0o644)

	if _, err := fs.OffloadLocalDirWithOptions(OffloadOptions{SrcDir: p1, MountPoint: mnt}); err != nil {
		t.Fatal(err)
	}
	// Double offload of already-offloaded symlink MUST fail cleanly!
	if _, err := fs.OffloadLocalDirWithOptions(OffloadOptions{SrcDir: p1, MountPoint: mnt}); err == nil {
		t.Fatal("expected error double-offloading symlink")
	}
	// Same basename collision without custom VaultRelPath MUST fail cleanly AND leave p2 untouched!
	if _, err := fs.OffloadLocalDirWithOptions(OffloadOptions{SrcDir: p2, MountPoint: mnt}); err == nil {
		t.Fatal("expected vault path collision error for second 'app'")
	}
	got, err := os.ReadFile(filepath.Join(p2, "id.txt"))
	if err != nil || string(got) != "teamB" {
		t.Fatalf("p2 damaged after collision rejection! got=%q err=%v", string(got), err)
	}
	// With explicit VaultRelPath it MUST succeed!
	if _, err := fs.OffloadLocalDirWithOptions(OffloadOptions{SrcDir: p2, MountPoint: mnt, VaultRelPath: "/offloads/teamB-app"}); err != nil {
		t.Fatalf("explicit vault path offload failed: %v", err)
	}
}

// Scenario 9: Multi-goroutine chaos (concurrent writes, cold reads, deletes, snapshots, AND tiny+sparse GC) under -race!
func TestWeird_ConcurrentReadWriteDeleteAndTinyGCChaos(t *testing.T) {
	skipInShort(t, "Tier-1 Weird Scenarios")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pcfg := pack.DefaultConfig()
	pcfg.TargetPackSize = 256 * 1024
	pcfg.Quiescence = 25 * time.Millisecond
	pcfg.TinyQuiescence = 25 * time.Millisecond
	fs, _ := newSlowTestFS(t, pcfg, 5*time.Millisecond)
	fs.Start(ctx)
	defer fs.Stop()

	dir, _ := fs.Mkdir(1, "chaos", 0o755)
	var errCount atomic.Int64
	var wg sync.WaitGroup

	// 6 writer/reader/deleter workers
	for w := 0; w < 6; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(100 + w)))
			for i := 0; i < 20; i++ {
				name := fmt.Sprintf("w%d_f%02d.dat", w, i%8)
				data := bytes.Repeat([]byte{byte(w*17 + i)}, 4096+rng.Intn(8192))
				n, err := fs.Lookup(dir.Ino, name)
				if err != nil {
					n, err = fs.CreateFile(dir.Ino, name, 0o644)
					if err != nil {
						continue
					}
				}
				wh, err := fs.OpenWrite(ctx, n.Ino)
				if err != nil {
					continue
				}
				_ = wh.Truncate(0)
				if _, err := wh.WriteAt(data, 0); err != nil {
					errCount.Add(1)
				}
				_ = wh.Close()

				// Read back immediately
				buf := make([]byte, len(data))
				if _, err := fs.ReadAt(ctx, n.Ino, buf, 0); err == nil && !bytes.Equal(buf, data) {
					// Note: single writer per filename, so content MUST match!
					t.Errorf("corrupted read on %s", name)
					errCount.Add(1)
				}
				if i%5 == 4 {
					_ = fs.Unlink(dir.Ino, name)
				}
				time.Sleep(10 * time.Millisecond)
			}
		}()
	}

	// 1 live GC + tiny-pack compactor worker
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 6; i++ {
			time.Sleep(60 * time.Millisecond)
			_, _ = fs.RunGC(ctx, GCOptions{
				AllowRepack:  true,
				MinLiveRatio: 0.70,
				MinPackSize:  128 * 1024,
				SkipSnapshot: true,
				Permanent:    true,
			})
		}
	}()

	// 1 snapshot creator/deleter worker
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 4; i++ {
			time.Sleep(80 * time.Millisecond)
			sn := fmt.Sprintf("s_%d", i)
			_, _ = fs.Meta().CreateSnapshot(sn, "chaos")
			time.Sleep(40 * time.Millisecond)
			_ = fs.Meta().DeleteSnapshot(sn)
		}
	}()

	wg.Wait()
	if errCount.Load() != 0 {
		t.Fatalf("encountered %d errors during concurrent chaos", errCount.Load())
	}
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatalf("final FlushAll after chaos: %v", err)
	}
}

// Scenario 10: Parallel batch offload of 2 identical projects with MaxUploads=2 on a slow backend.
// Verifies deadlock-free in-flight BLAKE3 blob reservation prevents Pack #2 from re-uploading
// duplicate blobs while Pack #1 is still in flight!
func TestWeird_ParallelBatchInFlightDedup(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pcfg := pack.DefaultConfig()
	pcfg.TargetPackSize = 1024 * 1024 // 1 MiB packs so proj1 and proj2 land in separate concurrent packs
	pcfg.MaxUploads = 2
	pcfg.Quiescence = 20 * time.Millisecond
	pcfg.TinyQuiescence = 20 * time.Millisecond
	fs, backend := newSlowTestFS(t, pcfg, 150*time.Millisecond)
	fs.Start(ctx)
	defer fs.Stop()

	work := t.TempDir()
	mnt := filepath.Join(work, "mnt")
	p1 := filepath.Join(work, "dup_proj_1")
	p2 := filepath.Join(work, "dup_proj_2")
	_ = os.MkdirAll(mnt, 0o755)
	_ = os.MkdirAll(p1, 0o755)
	_ = os.MkdirAll(p2, 0o755)

	// 12 x 100 KiB = 1.2 MiB identical incompressible files in BOTH projects!
	for i := 0; i < 12; i++ {
		d, _ := crypto.RandomBytes(100 * 1024)
		name := fmt.Sprintf("blob_%02d.bin", i)
		_ = os.WriteFile(filepath.Join(p1, name), d, 0o644)
		_ = os.WriteFile(filepath.Join(p2, name), d, 0o644)
	}

	if _, err := fs.OffloadLocalDirWithOptions(OffloadOptions{SrcDir: p1, MountPoint: mnt, EvictAfterUpload: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := fs.OffloadLocalDirWithOptions(OffloadOptions{SrcDir: p2, MountPoint: mnt, EvictAfterUpload: true}); err != nil {
		t.Fatal(err)
	}

	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}

	// Without in-flight dedup, 2.4 MiB would be uploaded across 3 packs.
	// WITH in-flight dedup, total uploaded bytes must be <= 1.35 MiB (1x copy only!) and 0 dead blobs!
	putBytes := backend.Stats().PutBytes.Load()
	if putBytes > 1400*1024 {
		t.Fatalf("in-flight parallel dedup failed: uploaded %.2f MiB for 1.2 MiB unique data!", float64(putBytes)/(1<<20))
	}
	dry, _ := fs.RunGC(ctx, GCOptions{DryRun: true, AllowRepack: true})
	if dry.DeletedBlobs != 0 {
		t.Fatalf("parallel dedup left %d dead duplicate blobs!", dry.DeletedBlobs)
	}
	t.Logf("parallel in-flight dedup PASS: uploaded only %.2f MiB for 2.4 MiB across 2 concurrent projects (0 dead blobs)", float64(putBytes)/(1<<20))
}

// Scenario 11: Full-stack VFS test of Hollow S3-GDSF + Sequential DRAM Bypass + Head/Tail Frame Priority + Restart Persistence.
// Under a tight 4 MiB SSD cache, verifies:
//  1. Streaming a 16 MiB movie (4x SSD cache!) writes 0 bytes to SSD (SeqBypass in DRAM ring!).
//  2. Scanning 6 MiB of cold archive files does NOT evict hot thumbnails or Head/Tail frames of large media!
//  3. Stopping & restarting FS restores S3-GDSF index from cache_index.json with 0 backend GETs on hot working set!
func TestWeird_S3GDSFScanResistanceHeadTailAndRestart(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "meta.db")
	stgDir := filepath.Join(dir, "staging")
	cacheDir := filepath.Join(dir, "cache")
	cloudDir := filepath.Join(dir, "cloud")

	m, err := meta.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	c, err := cache.New(stgDir, cacheDir, 4*1024*1024) // tight 4 MiB SSD cache
	if err != nil {
		t.Fatal(err)
	}
	c.SetRAMCap(16 * 1024 * 1024) // 16 MiB DRAM ring for sequential streaming
	b, err := store.NewLocalDir(cloudDir, 0)
	if err != nil {
		t.Fatal(err)
	}
	var mk [32]byte
	mk[0] = 0x33
	mk[31] = 0xCC

	pcfg := pack.DefaultConfig()
	pcfg.ChunkSize = 1 * 1024 * 1024
	pcfg.TargetPackSize = 4 * 1024 * 1024
	pcfg.Quiescence = 0
	pcfg.KeepInCache = false // start purely cold!

	fs := New(DefaultConfig(), pcfg, mk, m, c, b)
	fs1Closed := false
	closeFS1 := func() {
		if !fs1Closed {
			fs1Closed = true
			fs.Stop()
			_ = m.Close()
		}
	}
	t.Cleanup(closeFS1)

	// Populate:
	// - 20 hot thumbnails (100 KiB each = 2.0 MiB)
	// - 2 large media files (8 MiB each = 16 MiB = 4x SSD cache!)
	// - 60 cold archive files (100 KiB each = 6.0 MiB = 1.5x SSD cache!)
	galDir, _ := fs.Mkdir(1, "gallery", 0o755)
	medDir, _ := fs.Mkdir(1, "media", 0o755)
	coldDir, _ := fs.Mkdir(1, "cold", 0o755)

	thumbWant := make(map[int64][]byte)
	for i := 0; i < 20; i++ {
		d, _ := crypto.RandomBytes(100 * 1024)
		n, _ := fs.CreateFile(galDir.Ino, fmt.Sprintf("t_%02d.jpg", i), 0o644)
		_, _ = fs.WriteAt(ctx, n.Ino, d, 0)
		fs.CloseFile(n.Ino)
		thumbWant[n.Ino] = d
	}
	mediaInos := make([]int64, 2)
	mediaData := make([][]byte, 2)
	for i := 0; i < 2; i++ {
		d, _ := crypto.RandomBytes(8 * 1024 * 1024)
		n, _ := fs.CreateFile(medDir.Ino, fmt.Sprintf("movie_%d.mp4", i), 0o644)
		_, _ = fs.WriteAt(ctx, n.Ino, d, 0)
		fs.CloseFile(n.Ino)
		mediaInos[i] = n.Ino
		mediaData[i] = d
	}
	coldInos := make([]int64, 60)
	for i := 0; i < 60; i++ {
		d, _ := crypto.RandomBytes(100 * 1024)
		n, _ := fs.CreateFile(coldDir.Ino, fmt.Sprintf("c_%02d.bin", i), 0o644)
		_, _ = fs.WriteAt(ctx, n.Ino, d, 0)
		fs.CloseFile(n.Ino)
		coldInos[i] = n.Ino
	}
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	_ = fs.Cache().ClearCleanCache()
	fs.ResetColdReadState()

	// Step A: Warm up hot gallery (2 passes -> promotes to Main!) + Finder Head/Tail scan of 2 movies!
	buf := make([]byte, 128*1024)
	for pass := 0; pass < 2; pass++ {
		for ino, want := range thumbWant {
			got := make([]byte, len(want))
			if _, err := fs.ReadAt(ctx, ino, got, 0); err != nil || !bytes.Equal(got, want) {
				t.Fatalf("warmup thumb %d failed: %v", ino, err)
			}
		}
	}
	for i, ino := range mediaInos {
		// Head 64 KiB + Tail 64 KiB (Finder / MP4 moov atom scan!)
		if _, err := fs.ReadAt(ctx, ino, buf[:64*1024], 0); err != nil || !bytes.Equal(buf[:64*1024], mediaData[i][:64*1024]) {
			t.Fatalf("media head %d failed", i)
		}
		tailOff := int64(len(mediaData[i])) - 64*1024
		if _, err := fs.ReadAt(ctx, ino, buf[:64*1024], tailOff); err != nil || !bytes.Equal(buf[:64*1024], mediaData[i][tailOff:]) {
			t.Fatalf("media tail %d failed", i)
		}
	}

	ssdWrBeforeStream := fs.Cache().Stats().SSDWriteBytes

	// Step B: Stream BOTH 8 MiB movies sequentially (16 MiB = 4x SSD cache!)
	streamBuf := make([]byte, 256*1024)
	for i, ino := range mediaInos {
		for off := int64(0); off < int64(len(mediaData[i])); off += int64(len(streamBuf)) {
			n, err := fs.ReadAt(ctx, ino, streamBuf, off)
			if err != nil || !bytes.Equal(streamBuf[:n], mediaData[i][off:off+int64(n)]) {
				t.Fatalf("stream movie %d at %d failed: %v", i, off, err)
			}
		}
	}
	ssdWrDuringStream := fs.Cache().Stats().SSDWriteBytes - ssdWrBeforeStream
	if ssdWrDuringStream > 2*1024*1024 {
		t.Fatalf("16 MiB sequential stream wrote too much to SSD: %.2f MiB (stats=%+v)", float64(ssdWrDuringStream)/(1<<20), fs.Cache().Stats())
	}

	// Wait for any Step B async lookahead prefetch goroutines to finish before counting Step C GETs.
	fs.WaitPrefetch()

	// Step C: Cold grep scan of 60 x 100 KiB = 6 MiB (1.5x SSD cache).
	// Even though Step B's 16 MiB movie stream flushed unread KindPrefetch cold neighbors out of DRAM,
	// eviction-aware shouldFetchWholePack MUST recover in <= 4 backend GETs (not 59 single-blob GETs!).
	getsBeforeColdScan := b.Stats().GetRequests.Load()
	for _, ino := range coldInos {
		tmp := make([]byte, 100*1024)
		if _, err := fs.ReadAt(ctx, ino, tmp, 0); err != nil {
			t.Fatalf("cold scan %d: %v", ino, err)
		}
	}
	coldScanGets := b.Stats().GetRequests.Load() - getsBeforeColdScan
	// 60 cold files span 2 x 4 MiB small packs (Pack 1 shared with gallery & DRAM-evicted during movie stream,
	// Pack 2 pure cold) -> max 2 GETs per pack = 4 GETs total (vs 23+ single-blob GETs without eviction-aware re-prefetch!).
	if coldScanGets > 4 {
		t.Fatalf("cold scan of 60 files across 2 packs after DRAM eviction took %d GETs (expected <= 4 via eviction-aware whole-pack re-prefetch!)", coldScanGets)
	}

	// Step D: Post-scan! Re-read ALL 20 hot gallery thumbs + ALL 4 Head/Tail frames -> MUST be 0 backend GETs!
	getsBeforePost := b.Stats().GetRequests.Load()
	for ino, want := range thumbWant {
		g0 := b.Stats().GetRequests.Load()
		got := make([]byte, len(want))
		if _, err := fs.ReadAt(ctx, ino, got, 0); err != nil || !bytes.Equal(got, want) {
			t.Fatalf("post-scan thumb %d mismatch", ino)
		}
		if g1 := b.Stats().GetRequests.Load(); g1 != g0 {
			t.Logf("MISS on thumb ino=%d (+%d GETs)", ino, g1-g0)
		}
	}
	for i, ino := range mediaInos {
		g0 := b.Stats().GetRequests.Load()
		if _, err := fs.ReadAt(ctx, ino, buf[:64*1024], 0); err != nil || !bytes.Equal(buf[:64*1024], mediaData[i][:64*1024]) {
			t.Fatalf("post-scan media head %d failed", i)
		}
		if g1 := b.Stats().GetRequests.Load(); g1 != g0 {
			t.Logf("MISS on media head %d (+%d GETs)", i, g1-g0)
		}
		g0 = b.Stats().GetRequests.Load()
		tailOff := int64(len(mediaData[i])) - 64*1024
		if _, err := fs.ReadAt(ctx, ino, buf[:64*1024], tailOff); err != nil || !bytes.Equal(buf[:64*1024], mediaData[i][tailOff:]) {
			t.Fatalf("post-scan media tail %d failed", i)
		}
		if g1 := b.Stats().GetRequests.Load(); g1 != g0 {
			t.Logf("MISS on media tail %d (+%d GETs)", i, g1-g0)
		}
	}
	fs.WaitPrefetch()
	postScanGets := b.Stats().GetRequests.Load() - getsBeforePost
	if postScanGets != 0 {
		t.Fatalf("expected 0 cloud GETs on hot working set after 16 MiB movie + 6 MiB cold scan, got %d (stats=%+v)", postScanGets, fs.Cache().Stats())
	}

	// Step E: Clean shutdown -> persist cache_index.json -> restart brand new FS -> 0 cloud GETs on hot working set!
	closeFS1()

	m2, err := meta.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer m2.Close()
	c2, err := cache.New(stgDir, cacheDir, 4*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	fs2 := New(DefaultConfig(), pcfg, mk, m2, c2, b)
	defer fs2.Stop()

	getsBeforeRestartRead := b.Stats().GetRequests.Load()
	for ino, want := range thumbWant {
		got := make([]byte, len(want))
		if _, err := fs2.ReadAt(ctx, ino, got, 0); err != nil || !bytes.Equal(got, want) {
			t.Fatalf("post-restart thumb %d failed", ino)
		}
	}
	for i, ino := range mediaInos {
		tailOff := int64(len(mediaData[i])) - 64*1024
		if _, err := fs2.ReadAt(ctx, ino, buf[:64*1024], tailOff); err != nil || !bytes.Equal(buf[:64*1024], mediaData[i][tailOff:]) {
			t.Fatalf("post-restart media tail %d failed", i)
		}
	}
	if restartGets := b.Stats().GetRequests.Load() - getsBeforeRestartRead; restartGets != 0 {
		t.Fatalf("expected 0 cloud GETs after restart from persisted cache_index.json, got %d", restartGets)
	}
	t.Logf("FULL-STACK S3-GDSF PASS: 16 MiB movie stream SSD writes=%.2f MiB, post-scan GETs=0, post-restart GETs=0, cache=%+v",
		float64(ssdWrDuringStream)/(1<<20), c2.Stats())
}

// Scenario 12 (Tier-0 regression from Oracle01 step 3154):
// If a file is moved (`Rename`) OUT of an offloaded directory while its offload job is still
// running, restoring or canceling the offload directory MUST NOT poison that moved file in
// canceledInos (which would otherwise permanently blackhole it from FlushAll and leak staging).
func TestWeird_OffloadRenameOutThenRestoreDoesNotPoisonUpload(t *testing.T) {
	ctx := context.Background()
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence = 0
	fs, _ := newSlowTestFS(t, pcfg, 0)

	work := t.TempDir()
	mnt := filepath.Join(work, "mnt")
	src := filepath.Join(work, "proj_move")
	_ = os.MkdirAll(mnt, 0o755)
	_ = os.MkdirAll(src, 0o755)

	movedPayload, _ := crypto.RandomBytes(320 * 1024)
	stayPayload, _ := crypto.RandomBytes(16 * 1024)
	_ = os.WriteFile(filepath.Join(src, "move_me.bin"), movedPayload, 0o644)
	_ = os.WriteFile(filepath.Join(src, "stay.bin"), stayPayload, 0o644)

	if _, err := fs.OffloadLocalDirWithOptions(OffloadOptions{
		SrcDir:           src,
		MountPoint:       mnt,
		VaultRelPath:     "/offloads/proj_move",
		Policy:           PolicyUpload,
		EvictAfterUpload: true,
	}); err != nil {
		t.Fatalf("OffloadLocalDirWithOptions: %v", err)
	}

	offDir, err := fs.LookupPath("/offloads/proj_move")
	if err != nil {
		t.Fatal(err)
	}
	keepDir, err := fs.Mkdir(1, "kept", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	// Move move_me.bin OUT of the offloaded subtree before RestoreLocalDir runs.
	if err := fs.Rename(offDir.Ino, "move_me.bin", keepDir.Ino, "rescued.bin"); err != nil {
		t.Fatalf("Rename out of offload: %v", err)
	}

	// Restore the offloaded directory (cancels its running job + deletes offload subtree).
	restoredFiles, _, err := fs.RestoreLocalDir(ctx, src)
	if err != nil {
		t.Fatalf("RestoreLocalDir: %v", err)
	}
	if restoredFiles != 1 {
		t.Fatalf("expected 1 remaining file restored (stay.bin), got %d", restoredFiles)
	}
	gotStay, err := os.ReadFile(filepath.Join(src, "stay.bin"))
	if err != nil || !bytes.Equal(gotStay, stayPayload) {
		t.Fatalf("restored stay.bin mismatch: err=%v len=%d", err, len(gotStay))
	}

	// FlushAll MUST upload rescued.bin cleanly and leave 0 bytes in staging!
	fctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := fs.FlushAll(fctx); err != nil {
		t.Fatalf("FlushAll: %v", err)
	}
	rescued, err := fs.LookupPath("/kept/rescued.bin")
	if err != nil {
		t.Fatalf("LookupPath(/kept/rescued.bin): %v", err)
	}
	if rescued.State == meta.StateLocalDirty {
		t.Fatalf("rescued.bin was poisoned in canceledInos and NEVER uploaded! node=%+v", rescued)
	}
	if sb := dirBytes(fs.Cache().StagingDir()); sb != 0 {
		t.Fatalf("staging leaked %d bytes after FlushAll", sb)
	}
	// Evict and verify cloud cold read of rescued.bin is 100% bit-exact!
	_, _, _ = fs.Evict("/")
	gotMoved, err := readAllVFS(ctx, fs, rescued.Ino, rescued.Size, 64*1024)
	if err != nil || !bytes.Equal(gotMoved, movedPayload) {
		t.Fatalf("cold cloud read of rescued.bin mismatch: err=%v len=%d/%d", err, len(gotMoved), len(movedPayload))
	}
}

// Scenario 13 (Tier-0 regression from Oracle02 concurrent chaos):
// Concurrent Evict("/") and Pin(hydrate=true) MUST use atomic CompareAndSetState so they can NEVER
// clobber a concurrent writer's StateLocalDirty transition (silent data loss + staging leak).
func TestWeird_EvictAndPinNeverClobberConcurrentDirtyWrite(t *testing.T) {
	ctx := context.Background()
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence = 0
	fs, _ := newSlowTestFS(t, pcfg, 10*time.Millisecond)

	// Seed 20 clean cached files so Evict and Pin(hydrate=true) iterate over a real subtree.
	inos := make([]int64, 20)
	for i := range inos {
		n, err := fs.CreateFile(1, fmt.Sprintf("cas_%02d.bin", i), 0o644)
		if err != nil {
			t.Fatal(err)
		}
		inos[i] = n.Ino
		if _, err := fs.WriteAt(ctx, n.Ino, bytes.Repeat([]byte{byte(i + 1)}, 8192), 0); err != nil {
			t.Fatal(err)
		}
		fs.CloseFile(n.Ino)
	}
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}

	// Hammer concurrent Evict("/"), Pin(hydrate=true/false), and WriteAt across all 20 files!
	want := make([][]byte, len(inos))
	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(2)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_, _, _ = fs.Evict("/")
			}
		}
	}()
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_, _ = fs.Pin(ctx, "/", true, true)
				_, _ = fs.Pin(ctx, "/", false, false)
			}
		}
	}()

	for round := 0; round < 3; round++ {
		for i, ino := range inos {
			payload := bytes.Repeat([]byte{byte(0x40 + round*30 + i)}, 12288)
			if _, err := fs.WriteAt(ctx, ino, payload, 0); err != nil {
				t.Fatalf("WriteAt round=%d i=%d: %v", round, i, err)
			}
			fs.CloseFile(ino)
			want[i] = payload
		}
	}
	close(stop)
	wg.Wait()

	// Unpin all, FlushAll, Evict("/"), and verify 0 leaked staging bytes + 100% bit-exact latest writes!
	_, _ = fs.Pin(ctx, "/", false, false)
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatalf("FlushAll: %v", err)
	}
	if sb := dirBytes(fs.Cache().StagingDir()); sb != 0 {
		t.Fatalf("staging leaked %d bytes after Evict/Pin+Write race!", sb)
	}
	_, _, _ = fs.Evict("/")
	for i, ino := range inos {
		got, err := readAllVFS(ctx, fs, ino, int64(len(want[i])), 8192)
		if err != nil || !bytes.Equal(got, want[i]) {
			t.Fatalf("file %d corrupted/lost after Evict/Pin+Write race! err=%v len=%d/%d", i, err, len(got), len(want[i]))
		}
	}
}

// Scenario 14 (Tier-0 regression from 309 GiB live offload):
// Parallel upload of identical large (>ChunkSize) files MUST use in-flight blob reservation so
// concurrent large batches never upload redundant duplicate packs (0 dead packs created!).
func TestWeird_ParallelLargeFileInFlightDedupZeroDeadPacks(t *testing.T) {
	ctx := context.Background()
	pcfg := pack.DefaultConfig()
	pcfg.ChunkSize = 256 * 1024
	pcfg.TargetPackSize = 512 * 1024 // groupTargetBytes = 2 MiB -> each 2.2 MiB file gets its own parallel worker!
	pcfg.Quiescence = 0
	pcfg.TinyQuiescence = 0
	pcfg.MaxUploads = 4
	fs, backend := newSlowTestFS(t, pcfg, 60*time.Millisecond)

	// Create 4 identical 2.2 MiB large files (9 chunks each) so all 4 upload concurrently across 4 slots.
	payload, _ := crypto.RandomBytes(2200 * 1024)
	inos := make([]int64, 4)
	for i := range inos {
		n, err := fs.CreateFile(1, fmt.Sprintf("dup_large_%d.npz", i), 0o644)
		if err != nil {
			t.Fatal(err)
		}
		inos[i] = n.Ino
		if _, err := fs.WriteAt(ctx, n.Ino, payload, 0); err != nil {
			t.Fatal(err)
		}
		fs.CloseFile(n.Ino)
	}

	if err := fs.FlushAll(ctx); err != nil {
		t.Fatalf("FlushAll: %v", err)
	}

	// Verify ZERO dead packs created and dramatic PUT savings vs naive 4x upload!
	gcRep, err := fs.RunGC(ctx, GCOptions{DryRun: true, AllowRepack: false})
	if err != nil {
		t.Fatal(err)
	}
	if gcRep.DeadPacks != 0 {
		t.Fatalf("parallel large-file dedup leaked %d duplicate dead packs!", gcRep.DeadPacks)
	}
	puts := backend.Stats().PutRequests.Load()
	// 1 unique 2.2 MiB file = 5 packs (4 x 512 KiB + 1 x 152 KiB). Without in-flight dedup: up to 20 PUTs!
	if puts > 8 {
		t.Fatalf("expected in-flight dedup to keep PUTs near 5 (1 unique copy), got %d PUTs", puts)
	}
	t.Logf("[LARGE IN-FLIGHT DEDUP PASS] 4x 2.2 MiB identical files -> %d PUTs, 0 dead packs!", puts)

	// Evict and verify all 4 files read back 100% bit-exact from cloud!
	_, _, _ = fs.Evict("/")
	for i, ino := range inos {
		got, err := readAllVFS(ctx, fs, ino, int64(len(payload)), 64*1024)
		if err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("file %d cold readback mismatch: err=%v len=%d/%d", i, err, len(got), len(payload))
		}
	}
}

// Scenario 15 (Tier-0 regression from 309 GiB live offload):
// Multi-file large batching packs consecutive medium/large files (>ChunkSize) into shared
// TargetPackSize packs (eliminating per-file tiny tail packs), while separate small/large queues
// prevent large directories from starving small files into 1-blob packs.
func TestWeird_MultiFileLargeBatchingEliminatesTinyTailPacks(t *testing.T) {
	ctx := context.Background()
	pcfg := pack.DefaultConfig()
	pcfg.ChunkSize = 256 * 1024
	pcfg.TargetPackSize = 1024 * 1024
	pcfg.Quiescence = 0
	pcfg.TinyQuiescence = 0
	pcfg.MaxUploads = 2
	fs, _ := newSlowTestFS(t, pcfg, 0)

	// Create 16 files of 320 KiB (>256 KiB ChunkSize -> each would have been a 320 KiB tiny pack previously!)
	// plus 20 small files of 40 KiB interleaved in the same directory.
	dir, _ := fs.Mkdir(1, "mixed", 0o755)
	want := make(map[int64][]byte)
	for i := 0; i < 16; i++ {
		n, _ := fs.CreateFile(dir.Ino, fmt.Sprintf("a_large_%02d.bin", i), 0o644)
		raw, _ := crypto.RandomBytes(320 * 1024)
		_, _ = fs.WriteAt(ctx, n.Ino, raw, 0)
		fs.CloseFile(n.Ino)
		want[n.Ino] = raw
	}
	for i := 0; i < 20; i++ {
		n, _ := fs.CreateFile(dir.Ino, fmt.Sprintf("b_small_%02d.bin", i), 0o644)
		raw, _ := crypto.RandomBytes(40 * 1024)
		_, _ = fs.WriteAt(ctx, n.Ino, raw, 0)
		fs.CloseFile(n.Ino)
		want[n.Ino] = raw
	}

	if err := fs.FlushAll(ctx); err != nil {
		t.Fatalf("FlushAll: %v", err)
	}
	st, err := fs.Meta().Stats()
	if err != nil {
		t.Fatal(err)
	}
	// Total raw = 16*320 KiB (5.0 MiB) + 20*40 KiB (0.78 MiB) = 5.78 MiB.
	// Previously: 16 separate 320 KiB large packs + 1 small pack = 17 packs!
	// With multi-file large batching: <= 8 packs (~6-7 full ~1 MiB packs)!
	if st.PackCount > 9 {
		t.Fatalf("expected multi-file large batching to pack 5.78 MiB into <=9 packs, got %d packs!", st.PackCount)
	}
	t.Logf("[MULTI-FILE LARGE BATCH PASS] 16x320 KiB large + 20x40 KiB small (5.78 MiB) -> only %d packs!", st.PackCount)

	_, _, _ = fs.Evict("/")
	for ino, expected := range want {
		got, err := readAllVFS(ctx, fs, ino, int64(len(expected)), 64*1024)
		if err != nil || !bytes.Equal(got, expected) {
			t.Fatalf("ino %d cold readback mismatch: err=%v len=%d/%d", ino, err, len(got), len(expected))
		}
	}
}

// Scenario 16 (Regression from deterministic harsh-cloud benchmark):
// Sequential streaming of a multi-pack large file when DRAM cap comfortably fits packs
// MUST prefetch whole packs (1 GET per pack) and NEVER double-count seen packs or shatter
// upcoming packs into per-chunk GETs when remaining lookahead budget is partial.
func TestWeird_SequentialPrefetchWholePackNoShatter(t *testing.T) {
	ctx := context.Background()
	pcfg := pack.DefaultConfig()
	pcfg.ChunkSize = 256 * 1024       // 256 KiB chunks
	pcfg.TargetPackSize = 1024 * 1024 // 1 MiB packs (4 chunks/pack)
	pcfg.Quiescence = 0
	pcfg.TinyQuiescence = 0
	pcfg.MaxUploads = 2
	fs, sb := newSlowTestFS(t, pcfg, 5*time.Millisecond)
	// 4 MiB DRAM cap -> 2 MiB lookahead budget = 2 full 1 MiB packs in flight
	fs.Cache().SetRAMCap(4 * 1024 * 1024)

	n, err := fs.CreateFile(1, "stream.bin", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	// 4 MiB file = 16 chunks of 256 KiB across 4 packs of 1 MiB.
	raw, _ := crypto.RandomBytes(4 * 1024 * 1024)
	if _, err := fs.WriteAt(ctx, n.Ino, raw, 0); err != nil {
		t.Fatal(err)
	}
	fs.CloseFile(n.Ino)
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	_, _, _ = fs.Evict("/")
	getsBefore := sb.Stats().GetRequests.Load()

	got, err := readAllVFS(ctx, fs, n.Ino, int64(len(raw)), 256*1024)
	if err != nil || !bytes.Equal(got, raw) {
		t.Fatalf("cold sequential readback mismatch: err=%v len=%d/%d", err, len(got), len(raw))
	}
	fs.WaitPrefetch()
	gets := sb.Stats().GetRequests.Load() - getsBefore
	// Expected: 1 initial head frame GET + 4 whole-pack GETs = 5 GETs (previously 17-18 GETs when shattered!).
	if gets > 7 {
		t.Fatalf("sequential prefetch shattered packs into %d GETs (expected <= 7 for 4 packs)", gets)
	}
	t.Logf("[SEQ PREFETCH WHOLE-PACK PASS] 4 MiB (16 chunks / 4 packs) read sequentially in %d GETs", gets)
}

// Scenario 17 (Production regression from 317 GiB live offload of 105k files):
// When > smallQueryLimit (4,000+) tiny files (e.g. Python .venv/.pyc) collectively sum to less
// than TargetPackSize (32 MiB), the background packer MUST still drain them via maxFilesPerSmallPack
// and never permanently stall waiting for a 32 MiB pack that 4,000 tiny files can never fill.
func TestWeird_ManyTinyFilesUnderTargetPackSizeNoStarvation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pcfg := pack.DefaultConfig()
	pcfg.ChunkSize = 4 * 1024 * 1024
	pcfg.TargetPackSize = 32 * 1024 * 1024 // 32 MiB target (> total size of 4,500 tiny files!)
	pcfg.Quiescence = 100 * time.Millisecond
	pcfg.TinyQuiescence = 100 * time.Millisecond
	pcfg.MaxUploads = 2
	fs, _ := newSlowTestFS(t, pcfg, 0)

	// Build an offload folder of 4,500 unique tiny files (~1 KiB each = ~4.4 MiB total, + 100 zero-byte files).
	const totalFiles = 4500
	srcDir := filepath.Join(t.TempDir(), "venv_pyc")
	mntDir := filepath.Join(t.TempDir(), "mnt")
	_ = os.MkdirAll(srcDir, 0o755)
	_ = os.MkdirAll(mntDir, 0o755)
	pad := bytes.Repeat([]byte("pyc"), 340) // 1,020 bytes
	for i := 0; i < totalFiles; i++ {
		p := filepath.Join(srcDir, fmt.Sprintf("m_%05d.pyc", i))
		var data []byte
		if i >= 100 {
			data = append([]byte(fmt.Sprintf("%05d:", i)), pad...)
		}
		if err := os.WriteFile(p, data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	res, err := fs.OffloadLocalDirWithOptions(OffloadOptions{
		SrcDir:           srcDir,
		MountPoint:       mntDir,
		Policy:           PolicyUpload,
		EvictAfterUpload: true,
	})
	if err != nil || res.Files != totalFiles {
		t.Fatalf("offload failed: res=%+v err=%v", res, err)
	}

	// Start background packer ONLY (do NOT call FlushAll!).
	fs.Start(ctx)
	defer fs.Stop()

	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		st, err := fs.Meta().Stats()
		if err != nil {
			t.Fatal(err)
		}
		if st.DirtyFiles == 0 && fs.Packer().ActiveUploads() == 0 {
			if st.PackCount < 2 || st.PackCount > 6 {
				t.Fatalf("unexpected pack count %d for %d unique tiny files", st.PackCount, totalFiles)
			}
			t.Logf("[TINY-FILE NO-STARVATION PASS] %d unique tiny files (4.4 MiB < 32 MiB pack) auto-drained into %d packs!", totalFiles, st.PackCount)
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	st, _ := fs.Meta().Stats()
	t.Fatalf("background packer stalled on tiny files: %d/%d dirty files still stuck!", st.DirtyFiles, totalFiles)
}

// A server never stops writing. Flush has to upload what is there when it begins, and end.
func TestFlushEndsWhileFilesKeepComing(t *testing.T) {
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence, pcfg.TinyQuiescence = 50*time.Millisecond, 50*time.Millisecond
	fs, _ := newSlowTestFS(t, pcfg, 200*time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	fs.Start(ctx)
	defer fs.Stop()
	write := func(name string) int64 {
		n, err := fs.CreateFile(1, name, 0o644)
		if err != nil {
			t.Error(err)
			return 0
		}
		if _, err := fs.WriteAt(ctx, n.Ino, []byte(name), 0); err != nil {
			t.Error(err)
		}
		fs.CloseFile(n.Ino)
		return n.Ino
	}
	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			case <-time.After(5 * time.Millisecond):
				write(fmt.Sprintf("later-%d", i))
			}
		}
	}()
	defer func() { close(stop); <-stopped }()
	for round := range 3 {
		var inos []int64
		for i := range 50 {
			inos = append(inos, write(fmt.Sprintf("before-%d-%d", round, i)))
		}
		start := time.Now()
		if err := fs.FlushAll(ctx); err != nil {
			t.Fatalf("flush did not end after %v: %v", time.Since(start).Round(time.Millisecond), err)
		}
		t.Logf("flush took %v", time.Since(start).Round(time.Millisecond))
		for _, ino := range inos {
			if n, err := fs.Meta().GetInode(ino); err != nil || n.State == meta.StateLocalDirty {
				t.Fatalf("file %d from before the flush is not uploaded (%v)", ino, err)
			}
		}
	}
}
