package dirsync

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/store"
	hsync "github.com/wspl/hollow/internal/sync"
	_ "modernc.org/sqlite"
)

func openTestSQLiteDB(t *testing.T, dbPath string, journalMode string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open sqlite %s: %v", dbPath, err)
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(fmt.Sprintf("PRAGMA journal_mode=%s; PRAGMA busy_timeout=10000; PRAGMA synchronous=NORMAL;", journalMode)); err != nil {
		_ = db.Close()
		t.Fatalf("pragma %s: %v", journalMode, err)
	}
	if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS events (id INTEGER PRIMARY KEY AUTOINCREMENT, payload BLOB NOT NULL);`); err != nil {
		_ = db.Close()
		t.Fatalf("create table: %v", err)
	}
	return db
}

func insertSQLiteRows(t *testing.T, db *sql.DB, count int, payloadBytes int, seed byte) {
	t.Helper()
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}
	stmt, err := tx.Prepare(`INSERT INTO events(payload) VALUES(?)`)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("prepare insert: %v", err)
	}
	buf := make([]byte, payloadBytes)
	for i := 0; i < count; i++ {
		// Deterministic pseudo-random compressible/incompressible mix per row.
		for j := 0; j < len(buf); j++ {
			buf[j] = byte((i*31 + j*17 + int(seed)) & 0xff)
		}
		if _, err := stmt.Exec(buf); err != nil {
			_ = stmt.Close()
			_ = tx.Rollback()
			t.Fatalf("insert row %d: %v", i, err)
		}
	}
	_ = stmt.Close()
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit tx: %v", err)
	}
}

func verifyRestoredSQLiteDB(t *testing.T, dbPath string, minRows int) int {
	t.Helper()
	db, err := sql.Open("sqlite", sqliteFileURI(dbPath, "mode=ro&_pragma=busy_timeout(5000)"))
	if err != nil {
		t.Fatalf("open restored sqlite %s: %v", dbPath, err)
	}
	defer db.Close()
	var check string
	if err := db.QueryRow(`PRAGMA integrity_check`).Scan(&check); err != nil {
		t.Fatalf("integrity_check %s: %v", dbPath, err)
	}
	if check != "ok" {
		t.Fatalf("restored sqlite %s failed integrity_check: %q", dbPath, check)
	}
	var cnt int
	if err := db.QueryRow(`SELECT COUNT(*) FROM events`).Scan(&cnt); err != nil {
		t.Fatalf("count rows %s: %v", dbPath, err)
	}
	if cnt < minRows {
		t.Fatalf("restored sqlite %s expected >= %d rows, got %d", dbPath, minRows, cnt)
	}
	return cnt
}

// Regression test for live server SQLite databases (both WAL and DELETE rollback journal):
//   - Concurrent live writers NEVER cause skipped/deferred DBs or corrupt backups
//   - Transient -wal/-shm/-journal siblings are omitted from snapshots
//   - Uncheckpointed WAL-only writes ARE detected and folded into the backup
//   - Incremental backup upload stays compact via page-for-page sqlite3_backup + FastCDC
//   - Untouched DBs hit the 0-I/O fast path
func TestServerWorkload_LiveSQLiteWALAndRollbackConsistentBackup(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	vaultDir := filepath.Join(tmp, "vault")
	dataDir := filepath.Join(tmp, "data")
	srcDir := filepath.Join(tmp, "server-data")
	if err := os.MkdirAll(srcDir, 0o755); err != nil {
		t.Fatal(err)
	}

	backend, err := store.NewLocalDir(vaultDir, 0)
	if err != nil {
		t.Fatal(err)
	}
	var key [32]byte
	_, _ = rand.Read(key[:])

	walPath := filepath.Join(srcDir, "log.sqlite")
	delPath := filepath.Join(srcDir, "search.sqlite")

	walDB := openTestSQLiteDB(t, walPath, "WAL")
	defer walDB.Close()
	// Prevent auto-checkpoint so writes accumulate in -wal just like a busy server DB.
	_, _ = walDB.Exec(`PRAGMA wal_autocheckpoint=0;`)
	insertSQLiteRows(t, walDB, 1500, 4096, 1) // ~6 MiB main DB
	_, _ = walDB.Exec(`PRAGMA wal_checkpoint(TRUNCATE);`)
	// Seed active WAL frames before backup starts.
	insertSQLiteRows(t, walDB, 20, 4096, 2)

	delDB := openTestSQLiteDB(t, delPath, "DELETE")
	defer delDB.Close()
	insertSQLiteRows(t, delDB, 800, 4096, 3) // ~3.2 MiB rollback-journal DB

	// Start concurrent writers hammering both DBs continuously during Pass 1!
	var stopWriters atomic.Bool
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		payload := bytes.Repeat([]byte("W"), 1024)
		for !stopWriters.Load() {
			_, _ = walDB.Exec(`INSERT INTO events(payload) VALUES(?)`, payload)
			time.Sleep(2 * time.Millisecond)
		}
	}()
	go func() {
		defer wg.Done()
		payload := bytes.Repeat([]byte("D"), 1024)
		for !stopWriters.Load() {
			_, _ = delDB.Exec(`INSERT INTO events(payload) VALUES(?)`, payload)
			time.Sleep(3 * time.Millisecond)
		}
	}()

	fakeNow := time.Now()
	cfg := DefaultConfig(dataDir, key)
	cfg.NowFn = func() time.Time { return fakeNow }
	cfg.Quiescence = 5 * time.Second // prove live SQLite DBs bypass quiescence instead of deferring forever
	fc := FolderConfig{
		ID:           "srv-dbs",
		LocalDir:     srcDir,
		RemotePrefix: "/backups/srv-dbs",
		Mode:         ModeBackup,
		BackupPolicy: PolicyMirror,
		AutoSnapshot: true,
	}
	mgr, err := NewManager(cfg, backend, []FolderConfig{fc})
	if err != nil {
		stopWriters.Store(true)
		wg.Wait()
		t.Fatal(err)
	}
	defer mgr.Close()

	// Pass 1: live concurrent backup under active writes!
	rep1, err := mgr.SyncOnce(ctx, SyncOptions{UseQuiescence: true})
	stopWriters.Store(true)
	wg.Wait()
	if err != nil {
		t.Fatalf("pass 1 live sqlite backup failed: %v", err)
	}
	f1 := rep1.Folders[0]
	if len(f1.DeferredLocked) != 0 {
		t.Fatalf("expected 0 deferred live SQLite DBs, got %v", f1.DeferredLocked)
	}
	if f1.SQLiteSnapshots != 2 {
		t.Fatalf("expected 2 SQLite online snapshots, got %d", f1.SQLiteSnapshots)
	}
	if f1.SnapshotID == "" {
		t.Fatalf("expected snapshot ID on pass 1")
	}

	// Verify transient -wal/-shm/-journal files were NOT backed up, and both restored DBs pass integrity_check.
	rst1 := filepath.Join(tmp, "restore1")
	if _, err := mgr.RestoreBackupSnapshot(ctx, f1.SnapshotID, rst1); err != nil {
		t.Fatalf("restore pass 1: %v", err)
	}
	for _, bad := range []string{"log.sqlite-wal", "log.sqlite-shm", "search.sqlite-journal"} {
		if _, err := os.Stat(filepath.Join(rst1, bad)); !os.IsNotExist(err) {
			t.Fatalf("transient SQLite sibling %s should not be in restored backup", bad)
		}
	}
	walRows1 := verifyRestoredSQLiteDB(t, filepath.Join(rst1, "log.sqlite"), 1520)
	delRows1 := verifyRestoredSQLiteDB(t, filepath.Join(rst1, "search.sqlite"), 800)

	// Settle pass after stopping writers (advance simulated clock past the 2s racy-mtime window).
	fakeNow = time.Now().Add(10 * time.Second)
	if _, err := mgr.SyncOnce(ctx, SyncOptions{UseQuiescence: true}); err != nil {
		t.Fatalf("settle pass failed: %v", err)
	}

	// Pass 2: insert 10 rows ONLY into log.sqlite-wal (no checkpoint -> log.sqlite mtime/size untouched, search.sqlite idle!).
	var preWalCount int
	_ = walDB.QueryRow(`SELECT COUNT(*) FROM events`).Scan(&preWalCount)
	insertSQLiteRows(t, walDB, 10, 2048, 9) // ~20 KiB new data in WAL only
	fakeNow = time.Now().Add(20 * time.Second)

	rep2, err := mgr.SyncOnce(ctx, SyncOptions{UseQuiescence: true})
	if err != nil {
		t.Fatalf("pass 2 WAL incremental backup failed: %v", err)
	}
	f2 := rep2.Folders[0]
	if f2.SQLiteSnapshots != 1 {
		t.Fatalf("expected exactly 1 SQLite snapshot (log.sqlite WAL-only change), got %d", f2.SQLiteSnapshots)
	}
	if f2.SnapshotID == "" {
		t.Fatalf("expected new snapshot ID after WAL-only insert")
	}
	// Incremental upload should be tiny compared to the ~6 MiB DB thanks to page-preserving backup + FastCDC!
	if f2.UploadedBytes > 1536*1024 {
		t.Fatalf("expected compact incremental SQLite upload (< 1.5 MiB), got %.1f KiB", float64(f2.UploadedBytes)/1024)
	}
	t.Logf("live SQLite WAL incremental upload: %.1f KiB (pass1 rows: wal=%d del=%d)", float64(f2.UploadedBytes)/1024, walRows1, delRows1)

	rst2 := filepath.Join(tmp, "restore2")
	if _, err := mgr.RestoreBackupSnapshot(ctx, f2.SnapshotID, rst2); err != nil {
		t.Fatalf("restore pass 2: %v", err)
	}
	walRows2 := verifyRestoredSQLiteDB(t, filepath.Join(rst2, "log.sqlite"), preWalCount+10)
	if walRows2 != preWalCount+10 {
		t.Fatalf("expected exact %d rows after WAL-only backup restore, got %d", preWalCount+10, walRows2)
	}

	// Pass 3: no further writes -> must hit 0-I/O fast path!
	fakeNow = time.Now().Add(30 * time.Second)
	rep3, err := mgr.SyncOnce(ctx, SyncOptions{UseQuiescence: true})
	if err != nil {
		t.Fatalf("pass 3 idle backup failed: %v", err)
	}
	f3 := rep3.Folders[0]
	if f3.SQLiteSnapshots != 0 || f3.UploadedBytes != 0 {
		t.Fatalf("expected 0 SQLite snapshots and 0 uploaded bytes on idle pass 3, got snaps=%d bytes=%d", f3.SQLiteSnapshots, f3.UploadedBytes)
	}
}

// Regression test for large sparse disk images (e.g. loopback XFS / VM images):
//   - Initial backup skips 60 MiB of sparse holes -> uploads only ~4 MiB non-zero extents
//   - 8 scattered 4 KiB writes -> FastCDC uploads compact delta (< 2.5 MiB instead of 32 MiB)
//   - Restore is bit-exact across all 64 MiB AND preserves sparse allocation on disk
//   - 100% all-zero sparse files upload 0 data blobs and restore bit-exact
func TestServerWorkload_SparseDiskImageFastCDCAndSparseRestore(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	vaultDir := filepath.Join(tmp, "vault")
	dataDir := filepath.Join(tmp, "data")
	srcDir := filepath.Join(tmp, "images")
	if err := os.MkdirAll(srcDir, 0o755); err != nil {
		t.Fatal(err)
	}

	// 128 MiB logical sparse disk image:
	//   - First 32 MiB: 8 scattered 256 KiB data blocks (2 MiB data)
	//   - Middle 64 MiB [32..96 MiB): large pure sparse hole (sparse on ext4, XFS, NTFS, and APFS >16 MiB threshold)
	//   - Last 32 MiB: 8 scattered 256 KiB data blocks (2 MiB data)
	// Total = 128 MiB logical, 4 MiB physical data, 124 MiB zeros/holes.
	const logicalSize = 128 * 1024 * 1024
	imgPath := filepath.Join(srcDir, "cloud.xfs")
	f, err := os.Create(imgPath)
	if err != nil {
		t.Fatal(err)
	}
	block := make([]byte, 256*1024)
	dataOffsets := make([]int64, 0, 16)
	for i := 0; i < 8; i++ {
		dataOffsets = append(dataOffsets, int64(i)*4*1024*1024+512*1024)
	}
	for i := 0; i < 8; i++ {
		dataOffsets = append(dataOffsets, 96*1024*1024+int64(i)*4*1024*1024+512*1024)
	}
	for _, off := range dataOffsets {
		_, _ = rand.Read(block)
		if _, err := f.WriteAt(block, off); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
	}
	if err := f.Truncate(logicalSize); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()

	// Also create a 4 MiB 100% all-zero sparse file.
	zeroPath := filepath.Join(srcDir, "all_zero.img")
	zf, err := os.Create(zeroPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := zf.Truncate(4 * 1024 * 1024); err != nil {
		_ = zf.Close()
		t.Fatal(err)
	}
	_ = zf.Close()

	backend, err := store.NewLocalDir(vaultDir, 0)
	if err != nil {
		t.Fatal(err)
	}
	var key [32]byte
	_, _ = rand.Read(key[:])

	cfg := DefaultConfig(dataDir, key)
	fc := FolderConfig{
		ID:           "srv-img",
		LocalDir:     srcDir,
		RemotePrefix: "/backups/images",
		Mode:         ModeBackup,
		BackupPolicy: PolicyMirror,
		AutoSnapshot: true,
	}
	mgr, err := NewManager(cfg, backend, []FolderConfig{fc})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	// Pass 1: initial backup of 128 MiB sparse image + 4 MiB all-zero image.
	rep1, err := mgr.SyncOnce(ctx, SyncOptions{})
	if err != nil {
		t.Fatalf("pass 1 sparse backup failed: %v", err)
	}
	f1 := rep1.Folders[0]
	t.Logf("sparse 128 MiB (4 MiB data) initial upload: %.2f MiB", float64(f1.UploadedBytes)/(1<<20))
	if f1.UploadedBytes > 5*1024*1024 {
		t.Fatalf("sparse holes were NOT elided! uploaded %.2f MiB for 4 MiB of physical data", float64(f1.UploadedBytes)/(1<<20))
	}

	// Mutate 8 scattered 4 KiB pages (32 KiB dirty) across the 128 MiB image.
	time.Sleep(50 * time.Millisecond)
	wf, err := os.OpenFile(imgPath, os.O_RDWR, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	patch := make([]byte, 4096)
	for i := 0; i < 8; i++ {
		_, _ = rand.Read(patch)
		off := dataOffsets[i*2] + 64*1024
		if _, err := wf.WriteAt(patch, off); err != nil {
			_ = wf.Close()
			t.Fatal(err)
		}
	}
	_ = wf.Close()

	// Compute exact BLAKE3 hash of the mutated 128 MiB image on disk.
	wantBytes, err := os.ReadFile(imgPath)
	if err != nil {
		t.Fatal(err)
	}
	wantHash := crypto.HashBytes(wantBytes)

	// Pass 2: incremental backup.
	rep2, err := mgr.SyncOnce(ctx, SyncOptions{})
	if err != nil {
		t.Fatalf("pass 2 sparse incremental backup failed: %v", err)
	}
	f2 := rep2.Folders[0]
	t.Logf("sparse 128 MiB incremental (8x 4 KiB writes) upload: %.2f MiB", float64(f2.UploadedBytes)/(1<<20))
	// With 64-256 KiB FastCDC, 8 scattered writes touch at most ~8-16 chunks (~0.7-2 MiB), vs 32 MiB with 4 MiB fixed chunks!
	if f2.UploadedBytes > 2560*1024 {
		t.Fatalf("incremental sparse write amplification too high: %.2f MiB (expected <= 2.5 MiB)", float64(f2.UploadedBytes)/(1<<20))
	}

	// Restore Snapshot 2 and verify bit-exact equality + sparse allocation on disk!
	rstDir := filepath.Join(tmp, "restore")
	if _, err := mgr.RestoreBackupSnapshot(ctx, f2.SnapshotID, rstDir); err != nil {
		t.Fatalf("restore sparse snapshot: %v", err)
	}
	gotBytes, err := os.ReadFile(filepath.Join(rstDir, "cloud.xfs"))
	if err != nil {
		t.Fatal(err)
	}
	if len(gotBytes) != logicalSize || crypto.HashBytes(gotBytes) != wantHash {
		t.Fatalf("restored sparse cloud.xfs mismatch (len=%d want=%d)", len(gotBytes), logicalSize)
	}
	gotZero, err := os.ReadFile(filepath.Join(rstDir, "all_zero.img"))
	if err != nil {
		t.Fatal(err)
	}
	if len(gotZero) != 4*1024*1024 || !isAllZero(gotZero) {
		t.Fatalf("restored all_zero.img mismatch (len=%d)", len(gotZero))
	}

	// On Unix filesystems supporting sparse allocation, verify the 64 MiB hole was NOT written densely!
	if allocBytes, ok := diskAllocatedBytes(filepath.Join(rstDir, "cloud.xfs")); ok {
		srcAlloc, _ := diskAllocatedBytes(imgPath)
		t.Logf("restored 128 MiB cloud.xfs physical disk allocation: %.2f MiB (source: %.2f MiB)",
			float64(allocBytes)/(1<<20), float64(srcAlloc)/(1<<20))
		if allocBytes >= logicalSize*3/4 {
			t.Fatalf("sparse restore expanded to dense %.2f MiB on disk!", float64(allocBytes)/(1<<20))
		}
	}
}

// Regression test for generic --pre-hook / --post-hook backup execution, env vars, and failure semantics.
func TestServerWorkload_PreAndPostBackupHooks(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	vaultDir := filepath.Join(tmp, "vault")
	dataDir := filepath.Join(tmp, "data")
	srcDir := filepath.Join(tmp, "app")
	postMarker := filepath.Join(tmp, "post_ran.txt")
	if err := os.MkdirAll(srcDir, 0o755); err != nil {
		t.Fatal(err)
	}

	backend, err := store.NewLocalDir(vaultDir, 0)
	if err != nil {
		t.Fatal(err)
	}
	var key [32]byte
	_, _ = rand.Read(key[:])

	var preCmd, postCmd, failPreCmd string
	if runtime.GOOS == "windows" {
		preCmd = `echo %HOLLOW_FOLDER_ID%:%HOLLOW_HOOK_STAGE% > hook_generated.txt`
		postCmd = fmt.Sprintf(`echo %%HOLLOW_HOOK_STAGE%% > "%s"`, postMarker)
		failPreCmd = `exit /B 7`
	} else {
		preCmd = `printf '%s:%s' "$HOLLOW_FOLDER_ID" "$HOLLOW_HOOK_STAGE" > hook_generated.txt`
		postCmd = fmt.Sprintf(`printf '%%s' "$HOLLOW_HOOK_STAGE" > %q`, postMarker)
		failPreCmd = `echo "pre-hook abort" >&2; exit 7`
	}

	cfg := DefaultConfig(dataDir, key)
	fc := FolderConfig{
		ID:           "hook-app",
		LocalDir:     srcDir,
		RemotePrefix: "/backups/hook-app",
		Mode:         ModeBackup,
		BackupPolicy: PolicyMirror,
		AutoSnapshot: true,
		PreHook:      preCmd,
		PostHook:     postCmd,
	}
	mgr, err := NewManager(cfg, backend, []FolderConfig{fc})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	rep, err := mgr.SyncOnce(ctx, SyncOptions{})
	if err != nil {
		t.Fatalf("backup with pre/post hooks failed: %v", err)
	}
	if rep.Folders[0].SnapshotID == "" {
		t.Fatalf("expected snapshot created after pre-hook generated file")
	}

	// Verify PostHook ran with HOLLOW_HOOK_STAGE=post.
	postRaw, err := os.ReadFile(postMarker)
	if err != nil {
		t.Fatalf("expected post-hook marker %s: %v", postMarker, err)
	}
	if strings.TrimSpace(string(postRaw)) != "post" {
		t.Fatalf("unexpected post-hook output %q", string(postRaw))
	}

	// Restore snapshot and verify PreHook's generated file is inside the snapshot.
	rst := filepath.Join(tmp, "restore")
	if _, err := mgr.RestoreBackupSnapshot(ctx, rep.Folders[0].SnapshotID, rst); err != nil {
		t.Fatal(err)
	}
	preRaw, err := os.ReadFile(filepath.Join(rst, "hook_generated.txt"))
	if err != nil {
		t.Fatalf("expected pre-hook generated file in snapshot: %v", err)
	}
	if strings.TrimSpace(string(preRaw)) != "hook-app:pre" {
		t.Fatalf("unexpected pre-hook content %q", string(preRaw))
	}

	// Failing PreHook must abort backup cleanly without running PostHook.
	_ = os.Remove(postMarker)
	fcFail := fc
	fcFail.PreHook = failPreCmd
	if err := mgr.SetFolders([]FolderConfig{fcFail}); err != nil {
		t.Fatal(err)
	}
	if rep, err := mgr.SyncOnce(ctx, SyncOptions{}); err != nil || rep.Err() == nil || rep.Folders[0].SnapshotID != "" {
		t.Fatalf("expected failing pre-hook to abort backup: %v, %+v", err, rep)
	}
	if _, err := os.Stat(postMarker); !os.IsNotExist(err) {
		t.Fatalf("post-hook should not run when pre-hook fails")
	}
}

// Regression test for Version-2 Merkle-sharded BackupSnapshot:
//   - Large trees (> BackupMerkleShardThreshold) automatically shard into content-addressed trees/<hash>.tree.enc
//   - Adding 1 file uploads ONLY 1 mutated shard (reusing 15/16 unchanged shards!)
//   - ListBackupSnapshots downloads 0 tree shards
//   - RestoreBackupSnapshot restores BOTH V1 inline and V2 Merkle snapshots bit-exact
//   - GC EachBackupShard deduplicates shard reads across multiple snapshots
//   - Deleting old snapshots + PruneShards reclaims orphaned shards cleanly
func TestServerWorkload_MerkleShardedSnapshotDedupAndGC(t *testing.T) {
	origThresh := hsync.BackupMerkleShardThreshold
	hsync.BackupMerkleShardThreshold = 64
	defer func() { hsync.BackupMerkleShardThreshold = origThresh }()

	ctx := context.Background()
	tmp := t.TempDir()
	vaultDir := filepath.Join(tmp, "vault")
	dataDir := filepath.Join(tmp, "data")
	srcDir := filepath.Join(tmp, "blobs-src")
	if err := os.MkdirAll(filepath.Join(srcDir, "blobs"), 0o755); err != nil {
		t.Fatal(err)
	}

	// Create 400 immutable hashed files (well above test threshold 64 -> 16 Merkle shards).
	const baseFiles = 400
	expectedData := make(map[string][]byte, baseFiles+2)
	for i := 0; i < baseFiles; i++ {
		name := fmt.Sprintf("blobs/%04x_%04d.bin", i*2654435761&0xffff, i)
		payload := []byte(fmt.Sprintf("immutable-blob-payload-%04d-%s", i, strings.Repeat("x", 128)))
		if err := os.WriteFile(filepath.Join(srcDir, filepath.FromSlash(name)), payload, 0o644); err != nil {
			t.Fatal(err)
		}
		expectedData[name] = payload
	}

	backend, err := store.NewLocalDir(vaultDir, 0)
	if err != nil {
		t.Fatal(err)
	}
	var key [32]byte
	_, _ = rand.Read(key[:])

	cfg := DefaultConfig(dataDir, key)
	fc := FolderConfig{
		ID:           "blobstore",
		LocalDir:     srcDir,
		RemotePrefix: "/backups/blobstore",
		Mode:         ModeBackup,
		BackupPolicy: PolicyMirror,
		AutoSnapshot: true,
	}
	mgr, err := NewManager(cfg, backend, []FolderConfig{fc})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	// Snapshot 1: 400 files -> V2 Merkle-sharded (16 shards).
	rep1, err := mgr.SyncOnce(ctx, SyncOptions{})
	if err != nil {
		t.Fatalf("snapshot 1 failed: %v", err)
	}
	snap1ID := rep1.Folders[0].SnapshotID
	if snap1ID == "" {
		t.Fatal("expected snap1 ID")
	}
	syncStore, err := hsync.NewBackendObjectStore(backend)
	if err != nil {
		t.Fatal(err)
	}
	trees1, err := syncStore.ListObjects(ctx, hsync.PrefixBackupTrees)
	if err != nil {
		t.Fatal(err)
	}
	if len(trees1) != 16 {
		t.Fatalf("expected 16 Merkle tree shards after snap1, got %d", len(trees1))
	}

	// Add 1 single new file -> Snapshot 2 must reuse 15/16 shards and upload ONLY 1 new shard!
	extraName := "blobs/ffff_0400.bin"
	extraData := []byte("brand-new-blob-400-" + strings.Repeat("y", 128))
	if err := os.WriteFile(filepath.Join(srcDir, filepath.FromSlash(extraName)), extraData, 0o644); err != nil {
		t.Fatal(err)
	}
	expectedData[extraName] = extraData

	putsBeforeSnap2 := backend.Stats().PutRequests.Load()
	rep2, err := mgr.SyncOnce(ctx, SyncOptions{})
	if err != nil {
		t.Fatalf("snapshot 2 failed: %v", err)
	}
	snap2ID := rep2.Folders[0].SnapshotID
	if snap2ID == "" || snap2ID == snap1ID {
		t.Fatalf("expected distinct snap2 ID, got %q", snap2ID)
	}
	trees2, err := syncStore.ListObjects(ctx, hsync.PrefixBackupTrees)
	if err != nil {
		t.Fatal(err)
	}
	if len(trees2) != 17 {
		t.Fatalf("expected exactly 17 total shards (15 reused + 1 old + 1 new), got %d", len(trees2))
	}
	putsSnap2 := backend.Stats().PutRequests.Load() - putsBeforeSnap2
	t.Logf("Merkle incremental snapshot (1 file added to %d): shards %d -> %d, total cloud PUTs (pack+journal+shard+root) = %d",
		baseFiles, len(trees1), len(trees2), putsSnap2)
	if putsSnap2 > 6 {
		t.Fatalf("too many PUTs (%d) for 1-file Merkle incremental backup (expected <= 6)", putsSnap2)
	}

	// ListBackupSnapshots must read ONLY the 2 root manifests (0 tree shard GETs!).
	getsBeforeList := backend.Stats().GetRequests.Load()
	list, err := mgr.ListBackupSnapshots(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	getsList := backend.Stats().GetRequests.Load() - getsBeforeList
	if len(list) != 2 {
		t.Fatalf("expected 2 snapshots listed, got %d", len(list))
	}
	if getsList != 2 {
		t.Fatalf("ListBackupSnapshots should download ONLY 2 root manifests (0 shards), did %d GETs", getsList)
	}

	// EachBackupShard (GC) must deduplicate shared shards across Snap 1 & Snap 2:
	// 2 root GETs + 17 unique shard GETs = 19 GETs (NOT 2 + 32 = 34 GETs!).
	getsBeforeGC := backend.Stats().GetRequests.Load()
	pinned, err := liveBlobs(ctx, syncStore, key)
	if err != nil {
		t.Fatalf("EachBackupShard failed: %v", err)
	}
	getsGC := backend.Stats().GetRequests.Load() - getsBeforeGC
	if getsGC != 19 {
		t.Fatalf("expected GC to fetch 2 roots + 17 deduplicated shards = 19 GETs, got %d", getsGC)
	}
	if len(pinned) < baseFiles+1 {
		t.Fatalf("expected >= %d pinned blobs, got %d", baseFiles+1, len(pinned))
	}

	// Restore Snapshot 1 (400 files) and Snapshot 2 (401 files) and verify bit-exact contents!
	rst1 := filepath.Join(tmp, "restore-snap1")
	r1, err := mgr.RestoreBackupSnapshot(ctx, snap1ID, rst1)
	if err != nil {
		t.Fatalf("restore snap1: %v", err)
	}
	if r1.RestoredFiles != baseFiles {
		t.Fatalf("snap1 expected %d files, got %d", baseFiles, r1.RestoredFiles)
	}
	if _, err := os.Stat(filepath.Join(rst1, filepath.FromSlash(extraName))); !os.IsNotExist(err) {
		t.Fatalf("snap1 should not contain %s", extraName)
	}

	rst2 := filepath.Join(tmp, "restore-snap2")
	r2, err := mgr.RestoreBackupSnapshot(ctx, snap2ID, rst2)
	if err != nil {
		t.Fatalf("restore snap2: %v", err)
	}
	if r2.RestoredFiles != baseFiles+1 {
		t.Fatalf("snap2 expected %d files, got %d", baseFiles+1, r2.RestoredFiles)
	}
	for rel, want := range expectedData {
		got, err := os.ReadFile(filepath.Join(rst2, filepath.FromSlash(rel)))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("snap2 restored file %s mismatch: err=%v", rel, err)
		}
	}

	// Delete Snapshot 1 and prune unreferenced tree shards -> must delete ONLY the 1 orphaned shard!
	if err := mgr.DeleteBackupSnapshot(ctx, snap1ID); err != nil {
		t.Fatal(err)
	}
	pruned, err := (&hsync.VaultReader{Backend: backend, Store: syncStore, MasterKey: key}).PruneShards(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	if pruned != 1 {
		t.Fatalf("expected exactly 1 orphaned tree shard pruned, got %d", pruned)
	}
	treesAfterPrune, err := syncStore.ListObjects(ctx, hsync.PrefixBackupTrees)
	if err != nil {
		t.Fatal(err)
	}
	if len(treesAfterPrune) != 16 {
		t.Fatalf("expected 16 live tree shards remaining, got %d", len(treesAfterPrune))
	}

	// Verify Snapshot 2 still restores bit-exact after pruning Snapshot 1's orphaned shard!
	rst2b := filepath.Join(tmp, "restore-snap2-after-prune")
	if _, err := mgr.RestoreBackupSnapshot(ctx, snap2ID, rst2b); err != nil {
		t.Fatalf("restore snap2 after prune failed: %v", err)
	}
	gotExtra, err := os.ReadFile(filepath.Join(rst2b, filepath.FromSlash(extraName)))
	if err != nil || !bytes.Equal(gotExtra, extraData) {
		t.Fatalf("snap2 extra file corrupted after prune")
	}

	// Verify V1 inline snapshot coexists cleanly alongside V2 Merkle snapshot!
	smallSnap := &hsync.BackupSnapshot{
		Version:      hsync.BackupSnapshotVersionInline,
		ID:           "small-v1-compat",
		RemotePrefix: "/small",
		DeviceID:     "dev-compat",
		CreatedNS:    time.Now().UnixNano(),
		TreeHash:     "abc123",
		FileCount:    1,
		TotalBytes:   5,
		Entries: []hsync.BackupEntry{{
			RelPath: "hi.txt",
			Size:    5,
			Extents: []hsync.ExtentRef{{FileOffset: 0, Length: 5, BlobHash: "deadbeef"}},
		}},
	}
	if _, err := hsync.PutBackupSnapshot(ctx, syncStore, key, smallSnap); err != nil {
		t.Fatalf("put V1 inline snapshot: %v", err)
	}
	gotV1, _, err := hsync.GetBackupSnapshot(ctx, syncStore, key, smallSnap.ID)
	if err != nil || gotV1.Version != hsync.BackupSnapshotVersionInline || len(gotV1.Entries) != 1 {
		t.Fatalf("V1 inline roundtrip failed: snap=%+v err=%v", gotV1, err)
	}
	pinnedMixed, err := liveBlobs(ctx, syncStore, key)
	if err != nil || !pinnedMixed["deadbeef"] || len(pinnedMixed) < baseFiles+2 {
		t.Fatalf("mixed V1+V2 GC pin collection failed: len=%d err=%v", len(pinnedMixed), err)
	}
	// Avoid unused import warning for math/big if needed.
	_ = big.NewInt(0)
}
