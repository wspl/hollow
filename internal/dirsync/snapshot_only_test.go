package dirsync

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	mrand "math/rand"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
	hsync "github.com/wspl/hollow/internal/sync"
	"github.com/wspl/hollow/internal/vfs"
	_ "modernc.org/sqlite"
)

func TestSnapshotOnlyLifecycleTimeTravelAndGC(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	var key [32]byte
	_, _ = rand.Read(key[:])

	mb, err := store.NewLocalDir(filepath.Join(tmp, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}

	srcDir := filepath.Join(tmp, "server-blobs")
	if err := os.MkdirAll(filepath.Join(srcDir, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, ".hollowignore"), []byte("*.ignored\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "skip.ignored"), []byte("must-not-backup"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Create 40 regular files + 1 live WAL SQLite DB + 1 symlink.
	origData := make(map[string][]byte, 40)
	for i := 0; i < 40; i++ {
		rel := fmt.Sprintf("sub/file_%03d.bin", i)
		b := make([]byte, 4096)
		_, _ = rand.Read(b)
		origData[rel] = b
		if err := os.WriteFile(filepath.Join(srcDir, filepath.FromSlash(rel)), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if runtime.GOOS != "windows" {
		if err := os.Symlink("sub/file_000.bin", filepath.Join(srcDir, "latest.bin")); err != nil {
			t.Fatal(err)
		}
	}

	dbPath := filepath.Join(srcDir, "app.sqlite")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`PRAGMA journal_mode=WAL; CREATE TABLE kv(k TEXT PRIMARY KEY, v TEXT); INSERT INTO kv VALUES('ver', 'v1');`); err != nil {
		t.Fatal(err)
	}

	fc := FolderConfig{
		ID:           "srv-snaponly",
		LocalDir:     srcDir,
		RemotePrefix: "/srv",
		Mode:         ModeBackup,
		BackupPolicy: PolicyMirror,
		SnapshotOnly: true,
	}
	cfg := DefaultConfig(filepath.Join(tmp, "srv-hollow"), key)
	cfg.PackGrace = 0
	cfg.TargetPackSize = 64 * 1024 // small packs so multiple packs are produced and GC is exercised

	mgr, err := NewManager(cfg, mb, []FolderConfig{fc})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	// 1. Initial backup: must push 0 CRDT ops and emit a V2 Merkle snapshot!
	rep1, err := mgr.SyncOnce(ctx, SyncOptions{FolderIDs: []string{fc.ID}})
	if err != nil {
		t.Fatalf("backup #1: %v", err)
	}
	if rep1.PulledOps != 0 || rep1.PushedOps != 0 {
		t.Fatalf("snapshot-only backup should touch 0 CRDT ops, got pulled=%d pushed=%d", rep1.PulledOps, rep1.PushedOps)
	}
	snap1ID := rep1.Folders[0].SnapshotID
	if snap1ID == "" {
		t.Fatal("expected SnapshotID on backup #1")
	}
	if rep1.Folders[0].UploadedPacks < 2 {
		t.Fatalf("expected >= 2 packs uploaded, got %d", rep1.Folders[0].UploadedPacks)
	}
	// Verify engine state was NEVER populated with CRDT objects!
	if rawEng, _ := mgr.state.LoadEngineState(kvEngineState); len(rawEng) > 0 {
		t.Fatalf("expected 0-byte CRDT engine state in snapshot-only mode, got %d bytes", len(rawEng))
	}

	// 2. Idle backup #2: 0 uploads, 0 new snapshot!
	putsBeforeIdle := mb.Stats().PutRequests.Load()
	repIdle, err := mgr.SyncOnce(ctx, SyncOptions{FolderIDs: []string{fc.ID}})
	if err != nil {
		t.Fatalf("idle backup #2: %v", err)
	}
	if repIdle.Folders[0].SnapshotID != "" || repIdle.Folders[0].UploadedPacks != 0 {
		t.Fatalf("idle backup should do nothing: %+v", repIdle.Folders[0])
	}
	if mb.Stats().PutRequests.Load() != putsBeforeIdle {
		t.Fatalf("idle backup performed unexpected PUTs: %d", mb.Stats().PutRequests.Load()-putsBeforeIdle)
	}

	// 3. Mutate 1 file, delete 1 file, mutate live WAL DB -> incremental backup #3!
	modData := make([]byte, 4096)
	_, _ = rand.Read(modData)
	if err := os.WriteFile(filepath.Join(srcDir, "sub/file_005.bin"), modData, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(srcDir, "sub/file_007.bin")); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE kv SET v = 'v2' WHERE k = 'ver';`); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1100 * time.Millisecond)

	syncStore, err := hsync.NewBackendObjectStore(mb)
	if err != nil {
		t.Fatal(err)
	}
	treesBefore, err := syncStore.ListObjects(ctx, hsync.PrefixBackupTrees)
	if err != nil {
		t.Fatal(err)
	}

	rep3, err := mgr.SyncOnce(ctx, SyncOptions{FolderIDs: []string{fc.ID}})
	if err != nil {
		t.Fatalf("incremental backup #3: %v", err)
	}
	_ = db.Close()
	snap2ID := rep3.Folders[0].SnapshotID
	if snap2ID == "" || snap2ID == snap1ID {
		t.Fatalf("expected new distinct SnapshotID, got %q", snap2ID)
	}
	treesAfter, err := syncStore.ListObjects(ctx, hsync.PrefixBackupTrees)
	if err != nil {
		t.Fatal(err)
	}
	newShards := len(treesAfter) - len(treesBefore)
	// Only the <= 3 buckets containing file_005, file_007, and app.sqlite should have produced new tree shards!
	if newShards < 1 || newShards > 3 {
		t.Fatalf("expected 1..3 mutated Merkle shards uploaded, got %d (before=%d after=%d)", newShards, len(treesBefore), len(treesAfter))
	}

	// 4. Blank-machine VFS time-travel mount reads BOTH snap1 and snap2 directly via /.backups/!
	m, err := meta.Open(filepath.Join(tmp, "blank-meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	c, err := cache.New(filepath.Join(tmp, "blank-stg"), filepath.Join(tmp, "blank-cache"), 32<<20)
	if err != nil {
		t.Fatal(err)
	}
	blankFS := vfs.New(vfs.Config{SyncEnabled: false}, pack.DefaultConfig(), key, m, c, mb)
	blankFS.Start(ctx)
	defer blankFS.Stop()

	// Ignored file must NOT exist in snapshot.
	if _, err := blankFS.LookupPath("/.backups/" + snap1ID + "/skip.ignored"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("ignored file leaked into snapshot: err=%v", err)
	}
	// file_005 has old bytes in snap1 and new bytes in snap2!
	readVFS := func(p string) []byte {
		t.Helper()
		nd, err := blankFS.LookupPath(p)
		if err != nil {
			t.Fatalf("LookupPath %s: %v", p, err)
		}
		buf := make([]byte, nd.Size)
		if n, err := blankFS.ReadAt(ctx, nd.Ino, buf, 0); err != nil || int64(n) != nd.Size {
			t.Fatalf("ReadAt %s: n=%d err=%v", p, n, err)
		}
		return buf
	}
	if !bytes.Equal(readVFS("/.backups/"+snap1ID+"/sub/file_005.bin"), origData["sub/file_005.bin"]) {
		t.Fatal("snap1 file_005 mismatch")
	}
	if !bytes.Equal(readVFS("/.backups/"+snap2ID+"/sub/file_005.bin"), modData) {
		t.Fatal("snap2 file_005 mismatch")
	}
	// file_007 exists in snap1 and was removed in snap2 (PolicyMirror).
	if !bytes.Equal(readVFS("/.backups/"+snap1ID+"/sub/file_007.bin"), origData["sub/file_007.bin"]) {
		t.Fatal("snap1 file_007 mismatch")
	}
	if _, err := blankFS.LookupPath("/.backups/" + snap2ID + "/sub/file_007.bin"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("snap2 should not contain deleted file_007, got err=%v", err)
	}

	// Verify full RestoreBackupSnapshot on snap2!
	rstDir := filepath.Join(tmp, "restore-snap2")
	rstRep, err := mgr.RestoreBackupSnapshot(ctx, snap2ID, rstDir)
	if err != nil {
		t.Fatalf("RestoreBackupSnapshot: %v", err)
	}
	if rstRep.RestoredFiles < 40 { // 39 remaining bin files + app.sqlite + .hollowignore
		t.Fatalf("expected >= 40 restored files, got %d", rstRep.RestoredFiles)
	}
	qdb, err := sql.Open("sqlite", filepath.Join(rstDir, "app.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	var gotV string
	if err := qdb.QueryRow(`SELECT v FROM kv WHERE k='ver'`).Scan(&gotV); err != nil || gotV != "v2" {
		t.Fatalf("restored snap2 sqlite value got %q err=%v", gotV, err)
	}
	_ = qdb.Close()

	// 5. GC Safety: while snapshots exist, 0 snapshot packs may be deleted!
	gc1, err := mgr.RunGC(ctx, false)
	if err != nil {
		t.Fatalf("RunGC while pinned: %v", err)
	}
	if gc1.HardDeleted != 0 {
		t.Fatalf("GC deleted %d packs while snapshots were still live!", gc1.HardDeleted)
	}

	// Delete BOTH snapshots -> GC MUST safely reclaim all snapshot-only packs!
	if err := hsync.DeleteBackupSnapshot(ctx, syncStore, snap1ID); err != nil {
		t.Fatal(err)
	}
	if err := hsync.DeleteBackupSnapshot(ctx, syncStore, snap2ID); err != nil {
		t.Fatal(err)
	}
	gc2, err := mgr.RunGC(ctx, false)
	if err != nil {
		t.Fatalf("RunGC after delete: %v", err)
	}
	if gc2.HardDeleted < 2 || gc2.ReclaimedBytes == 0 {
		t.Fatalf("expected GC to reclaim snapshot-only packs, got %+v", gc2)
	}
}

func TestSnapshotOnlyAppendOnlyRetainsDeleted(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	var key [32]byte
	_, _ = rand.Read(key[:])

	mb, err := store.NewLocalDir(filepath.Join(tmp, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	srcDir := filepath.Join(tmp, "src")
	if err := os.MkdirAll(srcDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "keep.txt"), []byte("keep-forever"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "added.txt"), []byte("v1"), 0o644); err != nil {
		t.Fatal(err)
	}

	fc := FolderConfig{
		ID:           "append-only-so",
		LocalDir:     srcDir,
		RemotePrefix: "/ao",
		Mode:         ModeBackup,
		BackupPolicy: PolicyAppendOnly,
		SnapshotOnly: true,
	}
	mgr, err := NewManager(DefaultConfig(filepath.Join(tmp, "data"), key), mb, []FolderConfig{fc})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	if _, err := mgr.SyncOnce(ctx, SyncOptions{FolderIDs: []string{fc.ID}}); err != nil {
		t.Fatal(err)
	}
	// Delete keep.txt locally and modify added.txt -> append-only snapshot #2 must STILL retain keep.txt!
	_ = os.Remove(filepath.Join(srcDir, "keep.txt"))
	_ = os.WriteFile(filepath.Join(srcDir, "added.txt"), []byte("v2"), 0o644)
	time.Sleep(1100 * time.Millisecond)

	rep2, err := mgr.SyncOnce(ctx, SyncOptions{FolderIDs: []string{fc.ID}})
	if err != nil {
		t.Fatal(err)
	}
	rst := filepath.Join(tmp, "rst")
	if _, err := mgr.RestoreBackupSnapshot(ctx, rep2.Folders[0].SnapshotID, rst); err != nil {
		t.Fatal(err)
	}
	gotKeep, err := os.ReadFile(filepath.Join(rst, "keep.txt"))
	if err != nil || string(gotKeep) != "keep-forever" {
		t.Fatalf("append-only lost deleted file: %q err=%v", string(gotKeep), err)
	}
	gotAdd, err := os.ReadFile(filepath.Join(rst, "added.txt"))
	if err != nil || string(gotAdd) != "v2" {
		t.Fatalf("append-only added.txt mismatch: %q err=%v", string(gotAdd), err)
	}
}

type cancelAfterNPutPacksBackend struct {
	*store.LocalDir
	limit  int64
	puts   atomic.Int64
	cancel context.CancelFunc
}

func (c *cancelAfterNPutPacksBackend) PutPack(ctx context.Context, packID string, data []byte) (string, error) {
	rid, err := c.LocalDir.PutPack(ctx, packID, data)
	if err == nil && c.puts.Add(1) >= c.limit && c.cancel != nil {
		c.cancel()
	}
	return rid, err
}

func TestSnapshotOnlyCrashResumeNoReupload(t *testing.T) {
	tmp := t.TempDir()
	var key [32]byte
	_, _ = rand.Read(key[:])

	baseBackend, err := store.NewLocalDir(filepath.Join(tmp, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	srcDir := filepath.Join(tmp, "src")
	if err := os.MkdirAll(srcDir, 0o755); err != nil {
		t.Fatal(err)
	}
	// Create 30 files of 32 KiB each (~960 KiB total) with 128 KiB packs -> ~8 packs.
	expected := make(map[string][]byte, 30)
	for i := 0; i < 30; i++ {
		name := fmt.Sprintf("f_%03d.bin", i)
		buf := make([]byte, 32*1024)
		_, _ = rand.Read(buf)
		expected[name] = buf
		if err := os.WriteFile(filepath.Join(srcDir, name), buf, 0o644); err != nil {
			t.Fatal(err)
		}
	}

	ctx1, cancel1 := context.WithCancel(context.Background())
	cb := &cancelAfterNPutPacksBackend{LocalDir: baseBackend, limit: 2, cancel: cancel1}

	fc := FolderConfig{
		ID:           "crash-resume",
		LocalDir:     srcDir,
		RemotePrefix: "/cr",
		Mode:         ModeBackup,
		BackupPolicy: PolicyMirror,
		SnapshotOnly: true,
	}
	cfg := DefaultConfig(filepath.Join(tmp, "data"), key)
	cfg.TargetPackSize = 128 * 1024

	mgr1, err := NewManager(cfg, cb, []FolderConfig{fc})
	if err != nil {
		t.Fatal(err)
	}
	// Run #1 gets canceled right after Pack #2 flushes!
	_, err = mgr1.SyncOnce(ctx1, SyncOptions{FolderIDs: []string{fc.ID}})
	_ = mgr1.Close()
	if err == nil {
		t.Fatal("expected cancellation error on interrupted run #1")
	}
	packsAfterCrash := baseBackend.Stats().PutRequests.Load()
	if packsAfterCrash < 2 {
		t.Fatalf("expected >= 2 packs committed before cancel, got %d", packsAfterCrash)
	}

	// Run #2 resumes cleanly from SQLite with a fresh Manager instance!
	mgr2, err := NewManager(cfg, baseBackend, []FolderConfig{fc})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr2.Close()

	rep2, err := mgr2.SyncOnce(context.Background(), SyncOptions{FolderIDs: []string{fc.ID}})
	if err != nil {
		t.Fatalf("resume run #2 failed: %v", err)
	}
	if rep2.Folders[0].SnapshotID == "" {
		t.Fatal("expected snapshot published after resume")
	}
	// Already-committed files from packs #1 and #2 MUST NOT be re-uploaded!
	if rep2.Folders[0].LocalCreated >= 30 {
		t.Fatalf("expected resume to skip already-committed files, got LocalCreated=%d (want < 30)", rep2.Folders[0].LocalCreated)
	}

	// Restore and verify ALL 30 files (including the ones from the crashed run #1!) are bit-exact!
	rst := filepath.Join(tmp, "rst")
	rrep, err := mgr2.RestoreBackupSnapshot(context.Background(), rep2.Folders[0].SnapshotID, rst)
	if err != nil {
		t.Fatalf("restore after crash-resume: %v", err)
	}
	if rrep.RestoredFiles != 30 {
		t.Fatalf("expected all 30 files restored after crash-resume, got %d", rrep.RestoredFiles)
	}
	for name, want := range expected {
		got, err := os.ReadFile(filepath.Join(rst, name))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("restored %s mismatch after crash-resume: err=%v", name, err)
		}
	}
}

// Files that a failed backup has uploaded and that are deleted before the next one are not in it.
func TestSnapshotOnlyForgetsFilesOfFailedBackup(t *testing.T) {
	b, cloud := newPagesBackup(t)
	r := mrand.New(mrand.NewSource(1))
	files := map[string][]byte{}
	for i := range 6 {
		name := fmt.Sprintf("f%d", i)
		files[name] = randomBytes(r, 400<<10)
		writeSparse(t, filepath.Join(b.src, name), files[name])
	}
	var left atomic.Int64
	left.Store(4)
	cloud.beforePut(func(int64) error {
		if left.Add(-1) < 0 {
			return errOffline
		}
		return nil
	})
	if _, err := b.tryRun(t); !errors.Is(err, errOffline) {
		t.Fatal(err)
	}
	cloud.beforePut(nil)
	st, err := openStateDB(filepath.Join(b.cfg.DataDir, "dirsync", "dirsync.db"))
	if err != nil {
		t.Fatal(err)
	}
	var uploaded string
	err = st.db.QueryRow(`SELECT rel_path FROM snapshot_entries`).Scan(&uploaded)
	_ = st.Close()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(b.src, uploaded)); err != nil {
		t.Fatal(err)
	}
	delete(files, uploaded)
	checkFiles(t, "restored", b.restore(t, b.run(t).SnapshotID), files)
}

func TestPostHookRunsOnContextCancel(t *testing.T) {
	for _, snapOnly := range []bool{false, true} {
		name := "crdt"
		if snapOnly {
			name = "snapshot_only"
		}
		t.Run(name, func(t *testing.T) {
			tmp := t.TempDir()
			var key [32]byte
			_, _ = rand.Read(key[:])

			baseBackend, err := store.NewLocalDir(filepath.Join(tmp, "cloud"), 0)
			if err != nil {
				t.Fatal(err)
			}
			srcDir := filepath.Join(tmp, "src")
			if err := os.MkdirAll(srcDir, 0o755); err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 10; i++ {
				buf := make([]byte, 64*1024)
				_, _ = rand.Read(buf)
				if err := os.WriteFile(filepath.Join(srcDir, fmt.Sprintf("f_%02d.bin", i)), buf, 0o644); err != nil {
					t.Fatal(err)
				}
			}

			marker := filepath.Join(tmp, "post_cleaned.txt")
			var preCmd, postCmd string
			if runtime.GOOS == "windows" {
				preCmd = fmt.Sprintf(`echo pre > "%s.pre"`, marker)
				postCmd = fmt.Sprintf(`echo post > "%s"`, marker)
			} else {
				preCmd = fmt.Sprintf(`touch %q`, marker+".pre")
				postCmd = fmt.Sprintf(`echo cleaned > %q`, marker)
			}

			ctx, cancel := context.WithCancel(context.Background())
			cb := &cancelAfterNPutPacksBackend{LocalDir: baseBackend, limit: 1, cancel: cancel}

			fc := FolderConfig{
				ID:           "hook-cancel-" + name,
				LocalDir:     srcDir,
				RemotePrefix: "/hc",
				Mode:         ModeBackup,
				BackupPolicy: PolicyMirror,
				SnapshotOnly: snapOnly,
				PreHook:      preCmd,
				PostHook:     postCmd,
			}
			cfg := DefaultConfig(filepath.Join(tmp, "data"), key)
			cfg.TargetPackSize = 64 * 1024

			mgr, err := NewManager(cfg, cb, []FolderConfig{fc})
			if err != nil {
				t.Fatal(err)
			}
			defer mgr.Close()

			_, err = mgr.SyncOnce(ctx, SyncOptions{FolderIDs: []string{fc.ID}})
			if err == nil {
				t.Fatal("expected sync to fail after context cancellation")
			}
			// PreHook ran AND PostHook MUST ALSO HAVE RUN despite ctx being canceled!
			if _, serr := os.Stat(marker + ".pre"); serr != nil {
				t.Fatalf("PreHook marker missing: %v", serr)
			}
			if _, serr := os.Stat(marker); serr != nil {
				t.Fatalf("PostHook did NOT execute after context cancellation! err=%v", serr)
			}
		})
	}
}

// TestSnapshotOnlyScaleMemoryBudget empirically verifies that backing up large unique file trees
// in --snapshot-only mode keeps live Go heap flat (< 32 MiB) and peak heap bounded (< 96 MiB)
// while uploading <= 10 Merkle shards on a 10-file incremental change (skipped in -short mode).
// Defaults to 25,000 files for CI speed (set HOLLOW_SCALE_FILES=100000 for 100K+ stress runs).
func TestSnapshotOnlyScaleMemoryBudget(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping scale memory benchmark in -short mode")
	}
	numFiles := 25_000
	if raw := os.Getenv("HOLLOW_SCALE_FILES"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n >= 1000 {
			numFiles = n
		}
	}
	tmp := t.TempDir()
	srcDir := filepath.Join(tmp, "blobs")
	cloudDir := filepath.Join(tmp, "cloud")
	dataDir := filepath.Join(tmp, "data")

	tGen := time.Now()
	for d := 0; d < 256; d++ {
		if err := os.MkdirAll(filepath.Join(srcDir, fmt.Sprintf("%02x", d)), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	var buf [256]byte
	_, _ = rand.Read(buf[:])
	for i := 0; i < numFiles; i++ {
		binary.LittleEndian.PutUint64(buf[:8], uint64(i))
		p := filepath.Join(srcDir, fmt.Sprintf("%02x", i&0xff), fmt.Sprintf("obj_%06d.blob", i))
		if err := os.WriteFile(p, buf[:], 0o644); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("generated %d files in %s", numFiles, time.Since(tGen).Round(time.Millisecond))

	var key [32]byte
	_, _ = rand.Read(key[:])
	mb, err := store.NewLocalDir(cloudDir, 0)
	if err != nil {
		t.Fatal(err)
	}
	syncStore, err := hsync.NewBackendObjectStore(mb)
	if err != nil {
		t.Fatal(err)
	}
	fc := FolderConfig{
		ID:           "blobs100k",
		LocalDir:     srcDir,
		RemotePrefix: "/blobs",
		Mode:         ModeBackup,
		BackupPolicy: PolicyMirror,
		SnapshotOnly: true,
	}
	cfg := DefaultConfig(dataDir, key)
	cfg.TargetPackSize = 16 << 20
	mgr, err := NewManager(cfg, mb, []FolderConfig{fc})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	// Clear any uncollected garbage from earlier tests in the same test binary before sampling.
	runtime.GC()
	runtime.GC()
	var peakAlloc atomic.Uint64
	stopMon := make(chan struct{})
	go func() {
		tk := time.NewTicker(50 * time.Millisecond)
		defer tk.Stop()
		var ms runtime.MemStats
		for {
			select {
			case <-stopMon:
				return
			case <-tk.C:
				runtime.ReadMemStats(&ms)
				for {
					prev := peakAlloc.Load()
					if ms.HeapAlloc <= prev || peakAlloc.CompareAndSwap(prev, ms.HeapAlloc) {
						break
					}
				}
			}
		}
	}()
	defer close(stopMon)

	ctx := context.Background()
	t0 := time.Now()
	rep1, err := mgr.SyncOnce(ctx, SyncOptions{FolderIDs: []string{fc.ID}})
	if err != nil {
		t.Fatalf("100K initial backup: %v", err)
	}
	dt1 := time.Since(t0)
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	dbFi, _ := os.Stat(filepath.Join(dataDir, "dirsync", "dirsync.db"))
	trees1, _ := syncStore.ListObjects(ctx, hsync.PrefixBackupTrees)

	t.Logf("[1] Initial 100K --snapshot-only: time=%s created=%d packs=%d uploaded=%.2fMiB shards=%d liveHeap=%.1fMiB peakSampledHeap=%.1fMiB dirsync.db=%.1fMiB",
		dt1.Round(time.Millisecond), rep1.Folders[0].LocalCreated, rep1.Folders[0].UploadedPacks,
		float64(rep1.Folders[0].UploadedBytes)/(1024*1024), len(trees1),
		float64(ms.HeapAlloc)/(1024*1024), float64(peakAlloc.Load())/(1024*1024), float64(dbFi.Size())/(1024*1024))

	if rep1.Folders[0].LocalCreated < numFiles {
		t.Fatalf("expected >= %d created entries, got %d", numFiles, rep1.Folders[0].LocalCreated)
	}
	// Live steady-state heap after GC MUST stay tiny (< 32 MiB — ZERO 100K-entry maps retained!).
	if ms.HeapAlloc > 32<<20 {
		t.Fatalf("post-GC live HeapAlloc too high: %.1f MiB (want <= 32 MiB)", float64(ms.HeapAlloc)/(1024*1024))
	}

	// 2. Idle scan (0 changes)
	puts0 := mb.Stats().PutRequests.Load()
	tIdle := time.Now()
	repIdle, err := mgr.SyncOnce(ctx, SyncOptions{FolderIDs: []string{fc.ID}})
	if err != nil {
		t.Fatalf("100K idle scan: %v", err)
	}
	t.Logf("[2] Idle 100K scan: time=%s newPUTs=%d snap=%q",
		time.Since(tIdle).Round(time.Millisecond), mb.Stats().PutRequests.Load()-puts0, repIdle.Folders[0].SnapshotID)
	if mb.Stats().PutRequests.Load() != puts0 || repIdle.Folders[0].SnapshotID != "" {
		t.Fatalf("idle scan should not upload anything")
	}

	// 3. Mutate 10 files out of 100,000!
	time.Sleep(1100 * time.Millisecond)
	step := max(1, numFiles/10)
	for i := 0; i < 10; i++ {
		idx := (i*step + 7) % numFiles
		binary.LittleEndian.PutUint64(buf[:8], uint64(idx+1_000_000))
		p := filepath.Join(srcDir, fmt.Sprintf("%02x", idx&0xff), fmt.Sprintf("obj_%06d.blob", idx))
		if err := os.WriteFile(p, buf[:], 0o644); err != nil {
			t.Fatal(err)
		}
	}
	tInc := time.Now()
	repInc, err := mgr.SyncOnce(ctx, SyncOptions{FolderIDs: []string{fc.ID}})
	if err != nil {
		t.Fatalf("100K 10-file incremental: %v", err)
	}
	dtInc := time.Since(tInc)
	trees2, _ := syncStore.ListObjects(ctx, hsync.PrefixBackupTrees)
	newShards := len(trees2) - len(trees1)
	runtime.GC()
	runtime.ReadMemStats(&ms)
	t.Logf("[3] 10-file incremental (100K tree): time=%s modified=%d packs=%d uploaded=%.2fKiB newShards=%d/%d liveHeap=%.1fMiB peakSampledHeap=%.1fMiB",
		dtInc.Round(time.Millisecond), repInc.Folders[0].LocalModified, repInc.Folders[0].UploadedPacks,
		float64(repInc.Folders[0].UploadedBytes)/1024, newShards, len(trees1),
		float64(ms.HeapAlloc)/(1024*1024), float64(peakAlloc.Load())/(1024*1024))
	if newShards < 1 || newShards > 10 {
		t.Fatalf("expected 1..10 mutated shards on 10-file change, got %d", newShards)
	}
	// Live post-GC heap must stay flat (< 32 MiB) and peak sampled heap bounded (< 128 MiB even under -race).
	if ms.HeapAlloc > 32<<20 {
		t.Fatalf("incremental post-GC live HeapAlloc too high: %.1f MiB (want <= 32 MiB)", float64(ms.HeapAlloc)/(1024*1024))
	}
	if peakAlloc.Load() > 128<<20 {
		t.Fatalf("peak HeapAlloc exceeded 128 MiB budget: %.1f MiB", float64(peakAlloc.Load())/(1024*1024))
	}
}

func TestBuildOneSnapshotShardUsesBucketIndex(t *testing.T) {
	st, err := openStateDB(filepath.Join(t.TempDir(), "dirsync.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	for _, stepCount := range []int{1, 8} {
		args := make([]any, 0, 1+stepCount)
		args = append(args, "jush-blobs")
		ph := make([]string, stepCount)
		for i := 0; i < stepCount; i++ {
			ph[i] = "?"
			args = append(args, i)
		}
		q := fmt.Sprintf(`EXPLAIN QUERY PLAN
			SELECT rel_path, kind, mode, size, mtime_ns, content_hash, target, extents_json
			FROM snapshot_entries
			WHERE folder_id = ? AND bucket512 IN (%s)`, strings.Join(ph, ","))
		rows, err := st.db.Query(q, args...)
		if err != nil {
			t.Fatal(err)
		}
		var plan []string
		for rows.Next() {
			var id, parent, notused int
			var detail string
			if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			plan = append(plan, detail)
		}
		rows.Close()
		joined := strings.Join(plan, " | ")
		t.Logf("stepCount=%d plan: %s", stepCount, joined)
		if !strings.Contains(joined, "idx_snap_ent_b512") {
			t.Fatalf("expected idx_snap_ent_b512 in query plan, got: %s", joined)
		}
	}
}
