package vfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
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

// =============================================================================
// LAYER 3: DETERMINISTIC Nth-FAULT & MID-OPERATION POWER-LOSS CRASH SWEEP
//
// Systematically fails the 1st, 2nd, ..., Nth cloud I/O boundary one by one,
// and simulates sudden kill -9 / power-loss at every critical persistence
// boundary (post-PutPack/pre-CommitPack, post-CommitPack/pre-RemoveStaging,
// post-CommitGC/pre-Snapshot/Delete, mid-WriteHandle, mid-CoW, corrupt index.json,
// and full disaster recovery from cloud metadata snapshot).
// =============================================================================

type nthFaultBackend struct {
	inner     store.Backend
	failAt    atomic.Int64 // 1-based call index to fail; 0 = disabled
	callCount atomic.Int64
	lastOpMu  sync.Mutex
	lastOp    string
	onOp      func(op string, seq int64) error // optional hook (e.g. snapshot crash state!)
}

func (b *nthFaultBackend) intercept(op string) error {
	seq := b.callCount.Add(1)
	b.lastOpMu.Lock()
	b.lastOp = op
	b.lastOpMu.Unlock()
	if b.onOp != nil {
		if err := b.onOp(op, seq); err != nil {
			return err
		}
	}
	if target := b.failAt.Load(); target > 0 && seq == target {
		return fmt.Errorf("injected Nth-fault #%d on %s", seq, op)
	}
	return nil
}

func (b *nthFaultBackend) PutPack(ctx context.Context, packID string, data []byte) (string, error) {
	if err := b.intercept("PutPack:" + packID); err != nil {
		return "", err
	}
	return b.inner.PutPack(ctx, packID, data)
}

func (b *nthFaultBackend) GetRange(ctx context.Context, remoteID string, offset, length int64) ([]byte, error) {
	if err := b.intercept("GetRange:" + remoteID); err != nil {
		return nil, err
	}
	return b.inner.GetRange(ctx, remoteID, offset, length)
}

func (b *nthFaultBackend) Trash(ctx context.Context, remoteID string) error {
	if err := b.intercept("Trash:" + remoteID); err != nil {
		return err
	}
	return b.inner.Trash(ctx, remoteID)
}

func (b *nthFaultBackend) Untrash(ctx context.Context, remoteID string) error {
	if err := b.intercept("Untrash:" + remoteID); err != nil {
		return err
	}
	return b.inner.Untrash(ctx, remoteID)
}

func (b *nthFaultBackend) Delete(ctx context.Context, remoteID string) error {
	if err := b.intercept("Delete:" + remoteID); err != nil {
		return err
	}
	return b.inner.Delete(ctx, remoteID)
}

func (b *nthFaultBackend) PutSnapshot(ctx context.Context, name string, r io.Reader, size int64) (string, error) {
	if err := b.intercept("PutSnapshot:" + name); err != nil {
		return "", err
	}
	return b.inner.PutSnapshot(ctx, name, r, size)
}

func (b *nthFaultBackend) ListSnapshots(ctx context.Context) ([]store.SnapshotInfo, error) {
	if err := b.intercept("ListSnapshots"); err != nil {
		return nil, err
	}
	return b.inner.ListSnapshots(ctx)
}

func (b *nthFaultBackend) ListPacks(ctx context.Context) ([]store.SnapshotInfo, error) {
	if err := b.intercept("ListPacks"); err != nil {
		return nil, err
	}
	return b.inner.ListPacks(ctx)
}

func (b *nthFaultBackend) Stats() *store.Stats { return b.inner.Stats() }

func copyDirRecursive(src, dst string) error {
	return filepath.Walk(src, func(p string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, p)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if info.IsDir() {
			return os.MkdirAll(target, info.Mode())
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		return os.WriteFile(target, data, info.Mode())
	})
}

func openCrashFS(t *testing.T, root string, masterKey [32]byte, backend store.Backend) (*meta.Store, *cache.Store, *FS) {
	t.Helper()
	m, err := meta.Open(filepath.Join(root, "meta.db"))
	if err != nil {
		t.Fatalf("meta.Open: %v", err)
	}
	c, err := cache.New(filepath.Join(root, "staging"), filepath.Join(root, "cache"), 4<<20)
	if err != nil {
		_ = m.Close()
		t.Fatalf("cache.New: %v", err)
	}
	c.SetRAMCap(2 << 20)
	c.SetMinFreeBytes(0)
	pcfg := pack.DefaultConfig()
	pcfg.TargetPackSize = 512 << 10
	pcfg.ChunkSize = 256 << 10
	pcfg.Quiescence = 50 * time.Millisecond
	pcfg.TinyQuiescence = 50 * time.Millisecond
	pcfg.KeepInCache = true
	pcfg.MaxUploads = 1 // deterministic cloud I/O sequence for Nth-fault sweep!
	f := New(DefaultConfig(), pcfg, masterKey, m, c, backend)
	f.RecoverOnStartup()
	return m, c, f
}

// TestCrash01_NthCloudIOFaultSweep fails EVERY single cloud I/O call (1..N) one by one across a full
// write + large-file + snapshot + overwrite + delete + live-GC + snapshot-meta + cold-read workflow!
func TestCrash01_NthCloudIOFaultSweep(t *testing.T) {
	skipInShort(t, "Tier-1 Nth-Cloud-IO 18-pass sweep")
	ctx := context.Background()
	var mk [32]byte
	mk[0] = 0x77

	runWorkflow := func(failAt int64) (totalCalls int64, failedOp string) {
		dir := t.TempDir()
		loc, err := store.NewLocalDir(filepath.Join(dir, "cloud"), 0)
		if err != nil {
			t.Fatal(err)
		}
		fb := &nthFaultBackend{inner: loc}
		fb.failAt.Store(failAt)
		m, c, fs := openCrashFS(t, dir, mk, fb)
		defer func() {
			fs.Stop()
			_ = c.SaveIndex()
			_ = m.Close()
		}()

		smallA := bytes.Repeat([]byte("A"), 48*1024)
		smallB := bytes.Repeat([]byte("B"), 48*1024)
		smallC := bytes.Repeat([]byte("C"), 48*1024)
		smallA2 := bytes.Repeat([]byte("Z"), 64*1024)
		large1 := bytes.Repeat([]byte("L"), 320*1024) // > 256 KiB chunk -> multi-extent large file!

		d, _ := fs.Mkdir(1, "w", 0o755)
		na, _ := fs.CreateFile(d.Ino, "a.bin", 0o644)
		nb, _ := fs.CreateFile(d.Ino, "b.bin", 0o644)
		nc, _ := fs.CreateFile(d.Ino, "c.bin", 0o644)
		nl, _ := fs.CreateFile(d.Ino, "large.bin", 0o644)
		_, _ = fs.WriteAt(ctx, na.Ino, smallA, 0)
		fs.CloseFile(na.Ino)
		_, _ = fs.WriteAt(ctx, nb.Ino, smallB, 0)
		fs.CloseFile(nb.Ino)
		_, _ = fs.WriteAt(ctx, nc.Ino, smallC, 0)
		fs.CloseFile(nc.Ino)
		_, _ = fs.WriteAt(ctx, nl.Ino, large1, 0)
		fs.CloseFile(nl.Ino)

		_ = fs.FlushAll(ctx)
		if failAt > 0 && fb.callCount.Load() >= failAt {
			// Heal cloud and retry — system MUST recover cleanly from ANY mid-workflow fault!
			fb.failAt.Store(0)
			if err := fs.FlushAll(ctx); err != nil {
				t.Fatalf("[failAt=%d op=%s] recovery FlushAll(1) failed: %v", failAt, fb.lastOp, err)
			}
		}

		_, err = m.CreateSnapshot("s1", "nth")
		if err != nil {
			t.Fatalf("[failAt=%d] CreateSnapshot: %v", failAt, err)
		}

		// Overwrite a.bin, unlink c.bin -> makes original pack sparse/dead!
		_, _ = fs.WriteAt(ctx, na.Ino, smallA2, 0)
		fs.CloseFile(na.Ino)
		_ = fs.Unlink(d.Ino, "c.bin")

		_ = fs.FlushAll(ctx)
		if failAt > 0 && fb.failAt.Load() > 0 && fb.callCount.Load() >= failAt {
			fb.failAt.Store(0)
			if err := fs.FlushAll(ctx); err != nil {
				t.Fatalf("[failAt=%d op=%s] recovery FlushAll(2) failed: %v", failAt, fb.lastOp, err)
			}
		}

		// Run full GC WITH mandatory cloud SnapshotMeta (SkipSnapshot=false)!
		_, gcErr := fs.RunGC(ctx, GCOptions{
			MinLiveRatio:   0.95,
			MinPackSize:    512 << 10,
			TargetPackSize: 512 << 10,
			AllowRepack:    true,
			Permanent:      true,
			SkipSnapshot:   false,
		})
		if gcErr != nil && failAt == 0 {
			t.Fatalf("[baseline] RunGC failed: %v", gcErr)
		}
		if failAt > 0 && fb.failAt.Load() > 0 && fb.callCount.Load() >= failAt {
			fb.failAt.Store(0)
			if _, err := fs.RunGC(ctx, GCOptions{
				MinLiveRatio:   0.95,
				MinPackSize:    512 << 10,
				TargetPackSize: 512 << 10,
				AllowRepack:    true,
				Permanent:      true,
				SkipSnapshot:   false,
			}); err != nil {
				t.Fatalf("[failAt=%d op=%s] recovery RunGC failed: %v", failAt, fb.lastOp, err)
			}
		}

		// Evict and cold-read EVERY surviving file + snapshot!
		_, _, _ = fs.Evict("/")
		verifyCold := func(rel string, want []byte) {
			n, err := fs.LookupPath(rel)
			if err != nil {
				t.Fatalf("[failAt=%d] LookupPath(%s): %v", failAt, rel, err)
			}
			got, err := readAllVFS(ctx, fs, n.Ino, n.Size, 64*1024)
			if err != nil {
				if failAt > 0 && fb.failAt.Load() > 0 && fb.callCount.Load() >= failAt {
					// Fault fired during cold read -> heal and retry!
					fb.failAt.Store(0)
					got, err = readAllVFS(ctx, fs, n.Ino, n.Size, 64*1024)
				}
			}
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("[failAt=%d op=%s] cold verify %s failed: err=%v len=%d/%d",
					failAt, fb.lastOp, rel, err, len(got), len(want))
			}
		}
		verifyCold("/w/a.bin", smallA2)
		verifyCold("/w/b.bin", smallB)
		verifyCold("/w/large.bin", large1)
		verifyCold("/.snapshots/s1/w/a.bin", smallA)
		verifyCold("/.snapshots/s1/w/c.bin", smallC)

		// Post-recovery invariants!
		if err := m.IntegrityCheck(); err != nil {
			t.Fatalf("[failAt=%d] SQLite IntegrityCheck failed: %v", failAt, err)
		}
		if sb := dirBytes(c.StagingDir()); sb != 0 {
			t.Fatalf("[failAt=%d] leaked staging bytes after recovery: %d", failAt, sb)
		}
		return fb.callCount.Load(), fb.lastOp
	}

	// Pass 0: baseline discover total cloud I/O count N
	N, _ := runWorkflow(0)
	if N < 6 {
		t.Fatalf("expected >= 6 cloud I/O boundaries in baseline workflow, got %d", N)
	}
	// Sweep failAt = 1 .. N!
	for k := int64(1); k <= N; k++ {
		runWorkflow(k)
	}
	t.Logf("[CRASH-01 Nth-CLOUD-IO FAULT SWEEP] Swept ALL %d/%d cloud I/O boundaries (PutPack, GetRange, PutSnapshot, Delete) -> 100%% clean recovery, 0 data loss, 0 staging leaks!", N, N)
}

// TestCrash02_MidOperationPowerLossBoundaries simulates sudden kill -9 / power-loss at all 7
// critical persistence boundaries and verifies RecoverOnStartup + global invariants on reboot!
func TestCrash02_MidOperationPowerLossBoundaries(t *testing.T) {
	ctx := context.Background()
	var mk [32]byte
	mk[0] = 0x88

	// -------------------------------------------------------------------------
	// Boundary 1: Crash AFTER PutPack uploaded to cloud, BEFORE CommitPack commits SQLite!
	// -------------------------------------------------------------------------
	t.Run("B1_PostPutPack_PreCommitPack_CloudOrphan", func(t *testing.T) {
		dir := t.TempDir()
		loc, _ := store.NewLocalDir(filepath.Join(dir, "cloud"), 0)
		crashDir := t.TempDir()
		crashed := false

		// Custom backend that lets PutPack write to cloud, then snapshots disk & returns error to simulate crash!
		b := &nthFaultBackend{inner: loc}
		m, _, fs := openCrashFS(t, dir, mk, b)
		d, _ := fs.Mkdir(1, "b1", 0o755)
		payload, _ := crypto.RandomBytes(120 * 1024)
		fn, _ := fs.CreateFile(d.Ino, "important.bin", 0o644)
		_, _ = fs.WriteAt(ctx, fn.Ino, payload, 0)
		fs.CloseFile(fn.Ino)

		// Intercept: actually write pack to cloud, snapshot crashed disk (SQLite still dirty!), then fail PutPack!
		b.onOp = func(op string, seq int64) error {
			if !crashed && len(op) > 8 && op[:8] == "PutPack:" {
				crashed = true
				pid := op[8:]
				_, _ = loc.PutPack(ctx, pid, bytes.Repeat([]byte{0xee}, 64*1024)) // cloud orphan pack exists!
				_ = copyDirRecursive(dir, crashDir)
				return errors.New("simulated sudden power loss after PutPack before CommitPack")
			}
			return nil
		}
		_ = fs.FlushAll(ctx)
		fs.Stop()
		_ = m.Close()

		// Reboot from crashed disk snapshot!
		loc2, _ := store.NewLocalDir(filepath.Join(crashDir, "cloud"), 0)
		m2, c2, fs2 := openCrashFS(t, crashDir, mk, loc2)
		defer func() { fs2.Stop(); _ = c2.SaveIndex(); _ = m2.Close() }()

		if err := fs2.FlushAll(ctx); err != nil {
			t.Fatalf("[B1 FAIL] post-crash FlushAll: %v", err)
		}
		rep, err := fs2.RunGC(ctx, GCOptions{ScanCloudOrphans: true, OrphanMinAge: new(time.Duration), Permanent: true, SkipSnapshot: true})
		if err != nil {
			t.Fatalf("[B1 FAIL] orphan GC: %v", err)
		}
		if rep.CloudOrphans != 1 {
			t.Errorf("[B1 FAIL] expected 1 cloud orphan reclaimed, got %d", rep.CloudOrphans)
		}
		_, _, _ = fs2.Evict("/")
		n, err := fs2.LookupPath("/b1/important.bin")
		if err != nil {
			t.Fatalf("[B1 FAIL] LookupPath: %v", err)
		}
		got, err := readAllVFS(ctx, fs2, n.Ino, n.Size, 64*1024)
		if err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("[B1 FAIL] data mismatch post-crash: err=%v", err)
		}
		t.Logf("[B1 PASS] Post-PutPack/Pre-CommitPack crash -> 100%% data preserved, %d cloud orphan reclaimed!", rep.CloudOrphans)
	})

	// -------------------------------------------------------------------------
	// Boundary 2: Crash AFTER CommitPack commits SQLite, BEFORE RemoveStagingFile runs!
	// -------------------------------------------------------------------------
	t.Run("B2_PostCommitPack_PreRemoveStaging_OrphanCleanup", func(t *testing.T) {
		dir := t.TempDir()
		loc, _ := store.NewLocalDir(filepath.Join(dir, "cloud"), 0)
		m, c, fs := openCrashFS(t, dir, mk, loc)

		payload, _ := crypto.RandomBytes(96 * 1024)
		fn, _ := fs.CreateFile(1, "committed.bin", 0o644)
		_, _ = fs.WriteAt(ctx, fn.Ino, payload, 0)
		fs.CloseFile(fn.Ino)
		if err := fs.FlushAll(ctx); err != nil {
			t.Fatal(err)
		}
		// Simulate sudden kill -9 right after CommitPack committed SQLite but BEFORE staging/ino_<N> was deleted,
		// PLUS an orphan staging file for a deleted inode ino_99999!
		_ = os.WriteFile(c.StagingFilePath(fn.Ino, ""), payload, 0o600)
		_ = os.WriteFile(c.StagingFilePath(99999, ""), bytes.Repeat([]byte{0xab}, 64*1024), 0o600)
		fs.Stop()
		_ = m.Close()

		// Reboot -> RecoverOnStartup MUST reclaim BOTH orphaned staging files!
		loc2, _ := store.NewLocalDir(filepath.Join(dir, "cloud"), 0)
		m2, c2, fs2 := openCrashFS(t, dir, mk, loc2)
		defer func() { fs2.Stop(); _ = c2.SaveIndex(); _ = m2.Close() }()

		if sb := dirBytes(c2.StagingDir()); sb != 0 {
			t.Errorf("[B2 FAIL] RecoverOnStartup left %d orphaned staging bytes on disk after post-CommitPack crash!", sb)
		}
		_, _, _ = fs2.Evict("/")
		got, err := readAllVFS(ctx, fs2, fn.Ino, int64(len(payload)), 64*1024)
		if err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("[B2 FAIL] data mismatch: err=%v", err)
		}
		t.Logf("[B2 PASS] Post-CommitPack/Pre-RemoveStaging crash -> orphan staging reclaimed (0B), data 100%% intact!")
	})

	// -------------------------------------------------------------------------
	// Boundary 3: Crash AFTER CommitGC commits SQLite, BEFORE SnapshotMeta/Delete old packs!
	// -------------------------------------------------------------------------
	t.Run("B3_PostCommitGC_PreDeleteOldPacks", func(t *testing.T) {
		dir := t.TempDir()
		loc, _ := store.NewLocalDir(filepath.Join(dir, "cloud"), 0)
		b := &nthFaultBackend{inner: loc}
		m, _, fs := openCrashFS(t, dir, mk, b)

		pA, _ := crypto.RandomBytes(80 * 1024)
		pB, _ := crypto.RandomBytes(80 * 1024)
		na, _ := fs.CreateFile(1, "keep.bin", 0o644)
		nb, _ := fs.CreateFile(1, "drop.bin", 0o644)
		_, _ = fs.WriteAt(ctx, na.Ino, pA, 0)
		fs.CloseFile(na.Ino)
		_, _ = fs.WriteAt(ctx, nb.Ino, pB, 0)
		fs.CloseFile(nb.Ino)
		_ = fs.FlushAll(ctx)
		_ = fs.Unlink(1, "drop.bin")

		// Fail on PutSnapshot right AFTER CommitGC has already switched SQLite to new compacted pack!
		b.onOp = func(op string, seq int64) error {
			if len(op) >= 11 && op[:11] == "PutSnapshot" {
				return errors.New("simulated crash right after CommitGC before SnapshotMeta/Delete")
			}
			return nil
		}
		_, gcErr := fs.RunGC(ctx, GCOptions{MinLiveRatio: 0.9, AllowRepack: true, Permanent: true, SkipSnapshot: false})
		if gcErr == nil {
			t.Fatal("expected GC abort on snapshot failure")
		}
		fs.Stop()
		_ = m.Close()

		// Reboot -> old un-deleted pack is now a cloud orphan, keep.bin points to new pack -> ScanCloudOrphans cleans old pack!
		loc2, _ := store.NewLocalDir(filepath.Join(dir, "cloud"), 0)
		m2, c2, fs2 := openCrashFS(t, dir, mk, loc2)
		defer func() { fs2.Stop(); _ = c2.SaveIndex(); _ = m2.Close() }()

		rep, err := fs2.RunGC(ctx, GCOptions{ScanCloudOrphans: true, OrphanMinAge: new(time.Duration), Permanent: true, SkipSnapshot: true})
		if err != nil {
			t.Fatalf("[B3 FAIL] post-crash orphan GC: %v", err)
		}
		if rep.CloudOrphans < 1 {
			t.Errorf("[B3 FAIL] expected >=1 old un-deleted pack reclaimed as orphan, got %d", rep.CloudOrphans)
		}
		_, _, _ = fs2.Evict("/")
		got, err := readAllVFS(ctx, fs2, na.Ino, int64(len(pA)), 64*1024)
		if err != nil || !bytes.Equal(got, pA) {
			t.Fatalf("[B3 FAIL] keep.bin corrupted after GC crash: err=%v", err)
		}
		t.Logf("[B3 PASS] Post-CommitGC/Pre-Delete crash -> keep.bin 100%% intact, %d obsolete cloud pack(s) cleaned!", rep.CloudOrphans)
	})

	// -------------------------------------------------------------------------
	// Boundary 4: Crash MID-WriteHandle (kill -9 before Close!) — both New file & CloudOnly CoW overwrite!
	// -------------------------------------------------------------------------
	t.Run("B4_MidWriteHandle_Kill9_NewAndCoW", func(t *testing.T) {
		dir := t.TempDir()
		loc, _ := store.NewLocalDir(filepath.Join(dir, "cloud"), 0)
		m, _, fs := openCrashFS(t, dir, mk, loc)

		// Existing committed cloud file (100 KiB)
		origCloud, _ := crypto.RandomBytes(100 * 1024)
		fCloud, _ := fs.CreateFile(1, "existing_cloud.bin", 0o644)
		_, _ = fs.WriteAt(ctx, fCloud.Ino, origCloud, 0)
		fs.CloseFile(fCloud.Ino)
		_ = fs.FlushAll(ctx)
		_, _, _ = fs.Evict("/")

		// Brand-new file opened via WriteHandle -> write 180 KiB (SQLite still sees size=0!), DO NOT Close!
		newPayload, _ := crypto.RandomBytes(180 * 1024)
		fNew, _ := fs.CreateFile(1, "mid_new.bin", 0o644)
		whNew, err := fs.OpenWrite(ctx, fNew.Ino)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = whNew.WriteAt(newPayload, 0)

		// Existing CloudOnly file opened via WriteHandle -> CoW-materialized (marked dirty) + write 120 KiB, DO NOT Close!
		cowPayload := bytes.Repeat([]byte("P"), 120*1024)
		whCow, err := fs.OpenWrite(ctx, fCloud.Ino)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = whCow.WriteAt(cowPayload, 0)

		// Second existing CloudOnly file where crash happens right after CoW os.Rename BEFORE MarkDirty!
		origUnmarked, _ := crypto.RandomBytes(80 * 1024)
		fUnmarked, _ := fs.CreateFile(1, "pre_markdirty_cow.bin", 0o644)
		_, _ = fs.WriteAt(ctx, fUnmarked.Ino, origUnmarked, 0)
		fs.CloseFile(fUnmarked.Ino)
		_ = fs.FlushAll(ctx)
		_, _, _ = fs.Evict("/")
		// Plant partial staging copy while SQLite is still StateCloudOnly (simulating crash between os.Rename & MarkDirty)
		_ = os.WriteFile(filepath.Join(dir, "staging", fmt.Sprintf("ino_%d", fUnmarked.Ino)), bytes.Repeat([]byte("Q"), 90*1024), 0o600)

		// Simulate sudden kill -9: copy raw disk WITHOUT calling whNew.Close() / whCow.Close() / fs.Stop()!
		crashDir := t.TempDir()
		if err := copyDirRecursive(dir, crashDir); err != nil {
			t.Fatal(err)
		}
		_ = whNew.Close()
		_ = whCow.Close()
		fs.Stop()
		_ = m.Close()

		// Reboot on crashed snapshot!
		loc2, _ := store.NewLocalDir(filepath.Join(crashDir, "cloud"), 0)
		m2, c2, fs2 := openCrashFS(t, crashDir, mk, loc2)
		defer func() { fs2.Stop(); _ = c2.SaveIndex(); _ = m2.Close() }()

		if err := fs2.FlushAll(ctx); err != nil {
			t.Fatalf("[B4 FAIL] post-kill9 FlushAll: %v", err)
		}
		if sb := dirBytes(c2.StagingDir()); sb != 0 {
			t.Errorf("[B4 FAIL] leaked %d staging bytes after mid-WriteHandle kill-9 recovery!", sb)
		}
		// 1. New file MUST have reconciled size=180 KiB and flushed intact!
		nNew, err := fs2.LookupPath("/mid_new.bin")
		if err != nil {
			t.Fatalf("[B4 FAIL] Lookup mid_new.bin: %v", err)
		}
		gotNew, err := readAllVFS(ctx, fs2, nNew.Ino, nNew.Size, 64*1024)
		if err != nil || !bytes.Equal(gotNew, newPayload) {
			t.Fatalf("[B4 FAIL] mid_new.bin not reconciled: size=%d want=%d err=%v", len(gotNew), len(newPayload), err)
		}
		// 2. CoW-dirty file whose WriteAt already completed MUST preserve all 120 KiB written bytes!
		_, _, _ = fs2.Evict("/")
		nCloud, err := fs2.LookupPath("/existing_cloud.bin")
		if err != nil {
			t.Fatalf("[B4 FAIL] Lookup existing_cloud.bin: %v", err)
		}
		gotCloud, err := readAllVFS(ctx, fs2, nCloud.Ino, nCloud.Size, 64*1024)
		if err != nil || !bytes.Equal(gotCloud, cowPayload) {
			t.Fatalf("[B4 FAIL] existing_cloud.bin write lost on kill-9: len=%d want=%d err=%v", len(gotCloud), len(cowPayload), err)
		}
		// 3. Pre-MarkDirty CoW file MUST discard orphan staging and retain intact original 80 KiB cloud file!
		nUnm, err := fs2.LookupPath("/pre_markdirty_cow.bin")
		if err != nil {
			t.Fatalf("[B4 FAIL] Lookup pre_markdirty_cow.bin: %v", err)
		}
		gotUnm, err := readAllVFS(ctx, fs2, nUnm.Ino, nUnm.Size, 64*1024)
		if err != nil || !bytes.Equal(gotUnm, origUnmarked) {
			t.Fatalf("[B4 FAIL] pre_markdirty_cow.bin corrupted: len=%d want=%d err=%v", len(gotUnm), len(origUnmarked), err)
		}
		t.Logf("[B4 PASS] Mid-WriteHandle kill-9 -> new (180K) & CoW (120K) reconciled, pre-MarkDirty CoW rolled back (80K), 0B staging leaked!")
	})

	// -------------------------------------------------------------------------
	// Boundary 5 & 6: Partial .cow/.tmp files + Corrupted/Truncated cache/index.json!
	// -------------------------------------------------------------------------
	t.Run("B5_B6_PartialTempFiles_And_CorruptCacheIndex", func(t *testing.T) {
		dir := t.TempDir()
		loc, _ := store.NewLocalDir(filepath.Join(dir, "cloud"), 0)
		m, c, fs := openCrashFS(t, dir, mk, loc)

		payload, _ := crypto.RandomBytes(128 * 1024)
		fn, _ := fs.CreateFile(1, "solid.bin", 0o644)
		_, _ = fs.WriteAt(ctx, fn.Ino, payload, 0)
		fs.CloseFile(fn.Ino)
		_ = fs.FlushAll(ctx)
		fs.Stop()
		_ = c.SaveIndex()
		_ = m.Close()

		// Plant partial crash temp files AND corrupt cache/index.json with truncated invalid JSON!
		_ = os.WriteFile(filepath.Join(dir, "staging", "ino_777.cow"), []byte("partial cow"), 0o600)
		_ = os.MkdirAll(filepath.Join(dir, "cache", "blobs", "aa"), 0o700)
		_ = os.WriteFile(filepath.Join(dir, "cache", "blobs", "aa", ".tmp_999"), []byte("partial blob"), 0o600)
		_ = os.WriteFile(filepath.Join(dir, "cache", "index.json"), []byte(`{"version":3,"entries":[{"corrupt_truncated`), 0o600)

		// Reboot -> must recover gracefully with zero panic, clean temp files, and read solid.bin intact!
		loc2, _ := store.NewLocalDir(filepath.Join(dir, "cloud"), 0)
		m2, c2, fs2 := openCrashFS(t, dir, mk, loc2)
		defer func() { fs2.Stop(); _ = c2.SaveIndex(); _ = m2.Close() }()

		if _, err := os.Stat(filepath.Join(dir, "staging", "ino_777.cow")); !os.IsNotExist(err) {
			t.Errorf("[B5 FAIL] stale .cow file not cleaned on startup")
		}
		if _, err := os.Stat(filepath.Join(dir, "cache", "blobs", "aa", ".tmp_999")); !os.IsNotExist(err) {
			t.Errorf("[B5 FAIL] stale .tmp file not cleaned on startup")
		}
		got, err := readAllVFS(ctx, fs2, fn.Ino, int64(len(payload)), 64*1024)
		if err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("[B6 FAIL] solid.bin unreadable after corrupt index.json: err=%v", err)
		}
		t.Logf("[B5+B6 PASS] Partial .cow/.tmp cleaned & truncated corrupt index.json recovered cleanly!")
	})

	// -------------------------------------------------------------------------
	// Boundary 7: Total Local Machine Death -> Disaster Recovery from Cloud Metadata Snapshot!
	// -------------------------------------------------------------------------
	t.Run("B7_TotalMachineLoss_CloudSnapshotRecoverMetaDB", func(t *testing.T) {
		dir1 := t.TempDir()
		cloudDir := filepath.Join(t.TempDir(), "shared_cloud")
		loc1, _ := store.NewLocalDir(cloudDir, 0)
		m1, c1, fs1 := openCrashFS(t, dir1, mk, loc1)

		want := map[string][]byte{}
		d, _ := fs1.Mkdir(1, "vault", 0o755)
		for i := 0; i < 6; i++ {
			sz := 50 * 1024
			if i == 5 {
				sz = 310 * 1024 // include a multi-chunk large file!
			}
			p, _ := crypto.RandomBytes(sz)
			name := fmt.Sprintf("doc_%d.bin", i)
			fn, _ := fs1.CreateFile(d.Ino, name, 0o644)
			_, _ = fs1.WriteAt(ctx, fn.Ino, p, 0)
			fs1.CloseFile(fn.Ino)
			want["/vault/"+name] = p
		}
		if err := fs1.FlushAll(ctx); err != nil {
			t.Fatal(err)
		}
		if _, _, _, _, err := fs1.SnapshotMeta(ctx); err != nil {
			t.Fatalf("SnapshotMeta: %v", err)
		}
		fs1.Stop()
		_ = c1.SaveIndex()
		_ = m1.Close()

		// Total death of dir1! Recover onto a 100% blank dir2 using ONLY masterKey + cloudDir!
		dir2 := t.TempDir()
		loc2, _ := store.NewLocalDir(cloudDir, 0)
		_, cloudFiles, err := RecoverMetaDB(ctx, mk, loc2, filepath.Join(dir2, "meta.db"), "")
		if err != nil {
			t.Fatalf("[B7 FAIL] RecoverMetaDB: %v", err)
		}
		if cloudFiles != int64(len(want)) {
			t.Errorf("[B7 FAIL] expected %d recovered cloud files, got %d", len(want), cloudFiles)
		}
		m2, c2, fs2 := openCrashFS(t, dir2, mk, loc2)
		defer func() { fs2.Stop(); _ = c2.SaveIndex(); _ = m2.Close() }()

		for rel, wp := range want {
			n, err := fs2.LookupPath(rel)
			if err != nil {
				t.Fatalf("[B7 FAIL] LookupPath(%s): %v", rel, err)
			}
			got, err := readAllVFS(ctx, fs2, n.Ino, n.Size, 64*1024)
			if err != nil || !bytes.Equal(got, wp) {
				t.Fatalf("[B7 FAIL] recovered %s mismatch: err=%v len=%d/%d", rel, err, len(got), len(wp))
			}
		}
		t.Logf("[B7 PASS] Total local machine loss -> RecoverMetaDB restored %d/%d files (including multi-chunk large file) 100%% bit-exact!", len(want), len(want))
	})

	// -------------------------------------------------------------------------
	// Boundary 8: Local Staging Write Failure (simulated ENOSPC / read-only staging dir) -> Graceful Error & Recovery!
	// -------------------------------------------------------------------------
	t.Run("B8_LocalDiskFullWriteFailure_GracefulRecovery", func(t *testing.T) {
		dir := t.TempDir()
		loc, _ := store.NewLocalDir(filepath.Join(dir, "cloud"), 0)
		m, c, fs := openCrashFS(t, dir, mk, loc)
		defer func() { fs.Stop(); _ = c.SaveIndex(); _ = m.Close() }()

		orig, _ := crypto.RandomBytes(64 * 1024)
		fn, _ := fs.CreateFile(1, "protected.bin", 0o644)
		_, _ = fs.WriteAt(ctx, fn.Ino, orig, 0)
		fs.CloseFile(fn.Ino)
		if err := fs.FlushAll(ctx); err != nil {
			t.Fatal(err)
		}
		_, _, _ = fs.Evict("/")

		// Simulate uncreatable local staging path cross-platform (works on macOS, Linux root, AND Windows NTFS!):
		// replace empty stagingDir with a regular file so MkdirAll/OpenFile fails deterministically.
		stgDir := c.StagingDir()
		if err := os.RemoveAll(stgDir); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(stgDir, []byte("simulated-disk-full-blocker"), 0o600); err != nil {
			t.Fatal(err)
		}
		defer func() {
			_ = os.Remove(stgDir)
			_ = os.MkdirAll(stgDir, 0o700)
		}()

		// CoW overwrite MUST fail cleanly (no panic, no state corruption) and preserve intact original cloud file!
		if _, err := fs.WriteAt(ctx, fn.Ino, bytes.Repeat([]byte("X"), 32*1024), 0); err == nil {
			t.Fatal("[B8 FAIL] expected WriteAt to fail when staging dir is non-writable")
		}
		if _, err := fs.OpenWrite(ctx, fn.Ino); err == nil {
			t.Fatal("[B8 FAIL] expected OpenWrite CoW to fail when staging dir is non-writable")
		}

		// Original cloud file MUST still read back 100% intact!
		gotOrig, err := readAllVFS(ctx, fs, fn.Ino, int64(len(orig)), 32*1024)
		if err != nil || !bytes.Equal(gotOrig, orig) {
			t.Fatalf("[B8 FAIL] original cloud file corrupted after local staging failure: err=%v", err)
		}

		// Restore local disk writability -> subsequent write + FlushAll + global invariants MUST succeed!
		if err := os.Remove(stgDir); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(stgDir, 0o700); err != nil {
			t.Fatal(err)
		}
		updated, _ := crypto.RandomBytes(80 * 1024)
		if _, err := fs.WriteAt(ctx, fn.Ino, updated, 0); err != nil {
			t.Fatalf("[B8 FAIL] post-recovery WriteAt: %v", err)
		}
		fs.CloseFile(fn.Ino)
		if err := fs.FlushAll(ctx); err != nil {
			t.Fatalf("[B8 FAIL] post-recovery FlushAll: %v", err)
		}
		assertGlobalInvariants(t, ctx, m, c, loc, "B8_LocalDiskFull", invariantOpts{ExpectCleanStaging: true})
		_, _, _ = fs.Evict("/")
		gotUpd, err := readAllVFS(ctx, fs, fn.Ino, int64(len(updated)), 32*1024)
		if err != nil || !bytes.Equal(gotUpd, updated) {
			t.Fatalf("[B8 FAIL] post-recovery readback mismatch: err=%v", err)
		}
		t.Logf("[B8 PASS] Local staging write failure (simulated ENOSPC/EACCES) -> original cloud file intact, clean recovery!")
	})

	// -------------------------------------------------------------------------
	// Boundary 9: Crash MID-Offload (after symlink + SQLite register, BEFORE cloud upload completes)!
	// -------------------------------------------------------------------------
	t.Run("B9_OffloadMidFlightCrashRecovery", func(t *testing.T) {
		dir := t.TempDir()
		loc, _ := store.NewLocalDir(filepath.Join(dir, "cloud"), 0)
		m, _, fs := openCrashFS(t, dir, mk, loc)

		mntDir := filepath.Join(t.TempDir(), "mnt")
		_ = os.MkdirAll(mntDir, 0o755)
		srcDir := filepath.Join(t.TempDir(), "cold_proj")
		_ = os.MkdirAll(srcDir, 0o755)
		want := map[string][]byte{}
		for i := 0; i < 5; i++ {
			p, _ := crypto.RandomBytes(48 * 1024)
			name := fmt.Sprintf("f_%d.bin", i)
			_ = os.WriteFile(filepath.Join(srcDir, name), p, 0o644)
			want[name] = p
		}

		// Offload with packer NOT started (simulates sudden kill -9 right after atomic offload move + DB commit, before any PutPack!)
		if _, err := fs.OffloadLocalDirWithOptions(OffloadOptions{
			SrcDir:           srcDir,
			MountPoint:       mntDir,
			VaultRelPath:     "/offloads/cold_proj",
			Policy:           "upload",
			EvictAfterUpload: true,
		}); err != nil {
			t.Fatalf("[B9 FAIL] OffloadLocalDirWithOptions: %v", err)
		}
		crashDir := t.TempDir()
		if err := copyDirRecursive(dir, crashDir); err != nil {
			t.Fatal(err)
		}
		fs.Stop()
		_ = m.Close()

		// Reboot on crashed snapshot -> RecoverOnStartup + FlushAll must finish uploading every offloaded file!
		loc2, _ := store.NewLocalDir(filepath.Join(crashDir, "cloud"), 0)
		m2, c2, fs2 := openCrashFS(t, crashDir, mk, loc2)
		defer func() { fs2.Stop(); _ = c2.SaveIndex(); _ = m2.Close() }()

		if err := fs2.FlushAll(ctx); err != nil {
			t.Fatalf("[B9 FAIL] post-crash FlushAll: %v", err)
		}
		assertGlobalInvariants(t, ctx, m2, c2, loc2, "B9_MidOffloadCrash", invariantOpts{ExpectCleanStaging: true})
		_, _, _ = fs2.Evict("/")
		for name, wp := range want {
			n, err := fs2.LookupPath("/offloads/cold_proj/" + name)
			if err != nil {
				t.Fatalf("[B9 FAIL] LookupPath(%s): %v", name, err)
			}
			got, err := readAllVFS(ctx, fs2, n.Ino, n.Size, 32*1024)
			if err != nil || !bytes.Equal(got, wp) {
				t.Fatalf("[B9 FAIL] post-crash offloaded %s mismatch: err=%v", name, err)
			}
		}
		t.Logf("[B9 PASS] Mid-Offload kill-9 crash -> all %d/%d offloaded files recovered, uploaded & verified 100%% bit-exact!", len(want), len(want))
	})
}
