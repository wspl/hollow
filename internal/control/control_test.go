package control

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
	hsync "github.com/wspl/hollow/internal/sync"
	"github.com/wspl/hollow/internal/vfs"
)

type spyControlBackend struct {
	*store.LocalDir
	getRangeCalls atomic.Int64
	listObjCalls  atomic.Int64
	listPackCalls atomic.Int64
}

func (s *spyControlBackend) GetRange(ctx context.Context, remoteID string, offset, length int64) ([]byte, error) {
	s.getRangeCalls.Add(1)
	return s.LocalDir.GetRange(ctx, remoteID, offset, length)
}

func (s *spyControlBackend) ListObjects(ctx context.Context, prefix string) ([]store.SnapshotInfo, error) {
	s.listObjCalls.Add(1)
	return s.LocalDir.ListObjects(ctx, prefix)
}

func (s *spyControlBackend) ListPacks(ctx context.Context) ([]store.SnapshotInfo, error) {
	s.listPackCalls.Add(1)
	return s.LocalDir.ListPacks(ctx)
}

func TestControlServerAndClientAllEndpoints(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	m, err := meta.Open(filepath.Join(base, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	c, err := cache.New(filepath.Join(base, "staging"), filepath.Join(base, "cache"), 16<<20)
	if err != nil {
		t.Fatal(err)
	}
	b, err := store.NewLocalDir(filepath.Join(base, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	var mk [32]byte
	mk[0] = 0x33
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence = 50 * time.Millisecond
	pcfg.TinyQuiescence = 50 * time.Millisecond
	hfs := vfs.New(vfs.DefaultConfig(), pcfg, mk, m, c, b)
	hfs.Start(ctx)
	defer hfs.Stop()

	sockBase := ""
	if runtime.GOOS == "darwin" {
		sockBase = "/tmp" // keep UDS path under macOS 104-byte sun_path limit
	}
	sockDir, err := os.MkdirTemp(sockBase, "hctrl-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sock := filepath.Join(sockDir, "h.sock")
	mnt := filepath.Join(base, "mnt")
	_ = os.MkdirAll(mnt, 0o755)
	srv, err := StartServer(sock, mnt, hfs)
	if err != nil {
		t.Fatalf("StartServer: %v", err)
	}
	defer srv.Close()

	cli := NewClient(sock)

	// 1. Write a file -> Status -> Flush -> Snapshot -> Pin -> Evict
	n, err := hfs.CreateFile(1, "hello.txt", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = hfs.WriteAt(ctx, n.Ino, bytes.Repeat([]byte("H"), 16*1024), 0)
	hfs.CloseFile(n.Ino)

	st, err := cli.Status()
	if err != nil || st.MountPoint != mnt {
		t.Fatalf("Status: st=%+v err=%v", st, err)
	}
	if err := cli.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	snapResp, err := cli.Snapshot()
	if err != nil || snapResp.RemoteID == "" {
		t.Fatalf("Snapshot: %+v err=%v", snapResp, err)
	}
	if pinned, err := cli.Pin("/hello.txt", true, true); err != nil || pinned == 0 {
		t.Fatalf("Pin: pinned=%d err=%v", pinned, err)
	}
	if _, err := cli.Pin("/hello.txt", false, false); err != nil {
		t.Fatalf("Unpin: %v", err)
	}
	if ev, err := cli.Evict("/"); err != nil || ev.EvictedFiles < 1 {
		t.Fatalf("Evict: %+v err=%v", ev, err)
	}
	if res, err := cli.Fetch([]string{filepath.Join(mnt, "hello.txt"), "/none"}); err != nil || res.Files != 1 || res.Fetched != 16*1024 || res.Missing != 1 {
		t.Fatalf("Fetch: %+v err=%v", res, err)
	}
	if res, err := cli.Fetch([]string{mnt, "hello.txt"}); err != nil || res.Files != 2 || res.Fetched != 0 || res.Missing != 0 {
		t.Fatalf("Fetch again: %+v err=%v", res, err)
	}

	// 2. Snapshots create / list / delete
	if _, err := cli.SnapCreate("s1", "ctrl-test"); err != nil {
		t.Fatalf("SnapCreate: %v", err)
	}
	snaps, err := cli.SnapList()
	if err != nil || len(snaps) != 1 || snaps[0].Name != "s1" {
		t.Fatalf("SnapList: %+v err=%v", snaps, err)
	}

	// 3. Offload dry-run -> real Offload -> Offloads list -> Jobs list -> Flush -> Restore
	srcDir := filepath.Join(base, "myproj")
	_ = os.MkdirAll(srcDir, 0o755)
	_ = os.WriteFile(filepath.Join(srcDir, "a.txt"), []byte("offload-payload"), 0o644)

	dry, err := cli.Offload(OffloadReq{Path: srcDir, Policy: "upload", EvictAfterUpload: true, DryRun: true})
	if err != nil || !dry.DryRun || dry.Files != 1 {
		t.Fatalf("Offload dry-run: %+v err=%v", dry, err)
	}
	off, err := cli.Offload(OffloadReq{Path: srcDir, Policy: "upload", EvictAfterUpload: true})
	if err != nil || off.JobID == "" {
		t.Fatalf("Offload: %+v err=%v", off, err)
	}
	offs, err := cli.Offloads()
	if err != nil || len(offs) != 1 {
		t.Fatalf("Offloads: %+v err=%v", offs, err)
	}
	jobs, err := cli.Jobs()
	if err != nil || len(jobs) < 1 {
		t.Fatalf("Jobs: %+v err=%v", jobs, err)
	}
	if err := cli.Flush(); err != nil {
		t.Fatalf("Flush after offload: %v", err)
	}
	rest, err := cli.Restore(srcDir)
	if err != nil || rest.Files != 1 {
		t.Fatalf("Restore: %+v err=%v", rest, err)
	}

	// 3b. Fast Remove (/rm) on file, non-empty dir error, recursive dir, and root rejection
	rmDir, err := hfs.Mkdir(1, "rm_target", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	rmFile, err := hfs.CreateFile(rmDir.Ino, "a.bin", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = hfs.WriteAt(ctx, rmFile.Ino, []byte("rm-payload"), 0)
	hfs.CloseFile(rmFile.Ino)
	if _, err := cli.Remove("/rm_target", false); err == nil {
		t.Error("expected error removing non-empty dir without recursive=true")
	}
	rmRes, err := cli.Remove("/rm_target", true)
	if err != nil || rmRes.DeletedFiles != 1 || rmRes.DeletedDirs != 1 {
		t.Fatalf("Remove(-r): %+v err=%v", rmRes, err)
	}
	if _, err := cli.Remove("/", true); err == nil {
		t.Error("expected error removing root /")
	}

	// 4. Purge + GC + SnapDelete
	pr, err := cli.Purge("/hello.txt", true)
	if err != nil || pr.RemovedNodes < 1 {
		t.Fatalf("Purge: %+v err=%v", pr, err)
	}
	if err := cli.SnapDelete("s1"); err != nil {
		t.Fatalf("SnapDelete: %v", err)
	}
	gcRep, err := cli.GC(GCReq{MinLiveRatio: 0.75, AllowRepack: true, Permanent: true})
	if err != nil || gcRep == nil {
		t.Fatalf("GC: %+v err=%v", gcRep, err)
	}

	// 5. Negative error paths: malformed JSON & unknown cancel job ID
	resp, err := cli.hc.Post("http://hollow/gc", "application/json", bytes.NewBufferString("{bad json"))
	if err != nil {
		t.Fatalf("raw post: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("expected 400 on malformed JSON, got %d", resp.StatusCode)
	}
	if _, err := cli.CancelJob("nonexistent_job", false); err == nil {
		t.Error("expected error canceling nonexistent job")
	}

	// 6. Sync control endpoints (when sync enabled on a separate control server)
	dir2 := t.TempDir()
	m2, err := meta.Open(filepath.Join(dir2, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer m2.Close()
	c2, err := cache.New(filepath.Join(dir2, "stg"), filepath.Join(dir2, "cache"), 8<<20)
	if err != nil {
		t.Fatal(err)
	}
	vcfg2 := vfs.DefaultConfig()
	vcfg2.SyncEnabled = true
	vcfg2.DeviceID = "ctrl-sync-dev"
	fs2 := vfs.New(vcfg2, pcfg, mk, m2, c2, b)
	fs2.Start(ctx)
	defer fs2.Stop()

	sock2 := filepath.Join(sockDir, "s2.sock")
	srv2, err := StartServer(sock2, mnt, fs2)
	if err != nil {
		t.Fatal(err)
	}
	defer srv2.Close()
	cli2 := NewClient(sock2)

	if _, err := fs2.Mkdir(1, "synced_dir", 0o755); err != nil {
		t.Fatal(err)
	}
	srep, err := cli2.SyncNow(true)
	if err != nil || srep.DeviceID != "ctrl-sync-dev" || srep.PushedOps < 1 {
		t.Fatalf("SyncNow: %+v err=%v", srep, err)
	}
	sst, err := cli2.SyncStatus()
	if err != nil || sst.DeviceID != "ctrl-sync-dev" {
		t.Fatalf("SyncStatus: %+v err=%v", sst, err)
	}
	cpResp, err := cli2.SyncCheckpoint()
	if err != nil || cpResp.Path == "" {
		t.Fatalf("SyncCheckpoint: %+v err=%v", cpResp, err)
	}
	if confs, err := cli2.SyncConflicts(); err != nil || len(confs) != 0 {
		t.Fatalf("SyncConflicts: %+v err=%v", confs, err)
	}
}

// TestControlStatusZeroCloudNetworkWithCoexistingBackupShards verifies end-to-end via the UDS
// HTTP control API that `hollow status` issues EXACTLY 0 GetRange, 0 ListObjects, and 0 ListPacks
// calls even when the cloud bucket holds dozens of encrypted V2 backup tree shards.
func TestControlStatusZeroCloudNetworkWithCoexistingBackupShards(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	m, err := meta.Open(filepath.Join(base, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	c, err := cache.New(filepath.Join(base, "staging"), filepath.Join(base, "cache"), 16<<20)
	if err != nil {
		t.Fatal(err)
	}
	ld, err := store.NewLocalDir(filepath.Join(base, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	be := &spyControlBackend{LocalDir: ld}
	var mk [32]byte
	mk[0] = 0x44
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence = 0
	pcfg.TinyQuiescence = 0
	hfs := vfs.New(vfs.DefaultConfig(), pcfg, mk, m, c, be)

	// Upload two tiny packs (>= 2 tiny packs triggers tiny-pack compaction reporting in /status,
	// which previously forced an unbounded backup-pin scan across all cloud backup shards).
	for i := 0; i < 2; i++ {
		n, err := hfs.CreateFile(1, fmt.Sprintf("tiny_%d.bin", i), 0o644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := hfs.WriteAt(ctx, n.Ino, bytes.Repeat([]byte{byte('A' + i)}, 4096), 0); err != nil {
			t.Fatal(err)
		}
		hfs.CloseFile(n.Ino)
		if err := hfs.FlushAll(ctx); err != nil {
			t.Fatal(err)
		}
	}

	// Publish a V2 Merkle-sharded backup with 32 encrypted shards into the same bucket.
	syncStore, err := hsync.NewBackendObjectStore(be)
	if err != nil {
		t.Fatal(err)
	}
	const numShards = 32
	hashes := make([]string, numShards)
	for i := 0; i < numShards; i++ {
		sh, enc, err := hsync.EncodeBackupTreeShard(mk, &hsync.BackupTreeShard{
			Version: 1,
			Entries: []hsync.BackupEntry{{RelPath: fmt.Sprintf("f_%02d.bin", i), Kind: meta.KindFile, Mode: 0o644, Size: 64}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := syncStore.PutObject(ctx, hsync.BackupTreeShardObjectPath(sh), enc); err != nil {
			t.Fatal(err)
		}
		hashes[i] = sh
	}
	if _, err := hsync.PutBackupSnapshotMerkleRoot(ctx, syncStore, mk, &hsync.BackupSnapshot{
		Version:      2,
		ID:           "bsnap-ctrl-status-32shards",
		FolderID:     "srv",
		RemotePrefix: "/backups/srv",
		CreatedNS:    time.Now().UnixNano(),
		FileCount:    numShards,
		ShardCount:   numShards,
		TreeShards:   hashes,
	}); err != nil {
		t.Fatal(err)
	}

	sockBase := ""
	if runtime.GOOS == "darwin" {
		sockBase = "/tmp"
	}
	sockDir, err := os.MkdirTemp(sockBase, "hctrl0-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sock := filepath.Join(sockDir, "h.sock")
	srv, err := StartServer(sock, filepath.Join(base, "mnt"), hfs)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	cli := NewClient(sock)

	g0 := be.getRangeCalls.Load()
	lo0 := be.listObjCalls.Load()
	lp0 := be.listPackCalls.Load()
	st, err := cli.Status()
	if err != nil {
		t.Fatalf("cli.Status(): %v", err)
	}
	if be.getRangeCalls.Load()-g0 != 0 || be.listObjCalls.Load()-lo0 != 0 || be.listPackCalls.Load()-lp0 != 0 {
		t.Fatalf("GET /status hit cloud network with 32 backup shards! gets=%d listObjs=%d listPacks=%d (want 0, 0, 0)",
			be.getRangeCalls.Load()-g0, be.listObjCalls.Load()-lo0, be.listPackCalls.Load()-lp0)
	}
	if st.GCTinyPacks != 2 {
		t.Fatalf("expected 2 tiny packs reported locally by /status, got %+v", st)
	}
}
