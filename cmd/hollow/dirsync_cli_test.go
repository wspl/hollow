package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/wspl/hollow/internal/dirsync"
	hsync "github.com/wspl/hollow/internal/sync"
)

func TestCLISyncDirAndBackupEndToEnd(t *testing.T) {
	binPath := filepath.Join(t.TempDir(), "hollow")
	if runtime.GOOS == "windows" {
		binPath += ".exe"
	}
	buildCmd := exec.Command("go", "build", "-o", binPath, ".")
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("build hollow cli: %v\n%s", err, string(out))
	}

	run := func(args ...string) string {
		t.Helper()
		cmd := exec.Command(binPath, args...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("hollow %v failed: %v\n%s", args, err, string(out))
		}
		return string(out)
	}

	cloud := t.TempDir()
	dataA := t.TempDir()
	dataB := t.TempDir()
	notesA := t.TempDir()
	notesB := t.TempDir()
	bkpSrc := t.TempDir()
	restoreDir := t.TempDir()
	mkHex := "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"

	// 1. Init two peer data-dirs sharing one encrypted cloud vault
	run("init", "--data-dir", dataA, "--backend", "localdir", "--local-dir", cloud, "--master-key", mkHex)
	run("init", "--data-dir", dataB, "--backend", "localdir", "--local-dir", cloud, "--master-key", mkHex)

	// 2. Register bidirectional sync folder on both peers + one-way backup on peer A
	run("sync", "add", "--data-dir", dataA, notesA, "/notes")
	run("sync", "add", "--data-dir", dataB, notesB, "/notes")
	run("backup", "add", "--data-dir", dataA, "--policy", "mirror", "--snapshot=true", bkpSrc, "/backups/src")

	// Verify list JSON
	listOut := run("sync", "list", "--data-dir", dataA, "--all", "--json")
	var regs []dirsync.FolderConfig
	if err := json.Unmarshal([]byte(listOut), &regs); err != nil || len(regs) != 2 {
		t.Fatalf("expected 2 registered folders, got %q (err=%v)", listOut, err)
	}

	// 3. Bidirectional sync + conflict + CLI resolve
	if err := os.WriteFile(filepath.Join(notesA, "todo.md"), []byte("v0"), 0o644); err != nil {
		t.Fatal(err)
	}
	run("sync", "now", "--data-dir", dataA, "--device-id", "cli-a")
	run("sync", "now", "--data-dir", dataB, "--device-id", "cli-b")
	if got, _ := os.ReadFile(filepath.Join(notesB, "todo.md")); string(got) != "v0" {
		t.Fatalf("expected v0 on B, got %q", string(got))
	}

	// Divergent edits on both peers -> conflict
	_ = os.WriteFile(filepath.Join(notesA, "todo.md"), []byte("edit-from-a"), 0o644)
	_ = os.WriteFile(filepath.Join(notesB, "todo.md"), []byte("edit-from-b"), 0o644)
	run("sync", "now", "--data-dir", dataA)
	run("sync", "now", "--data-dir", dataB)
	run("sync", "now", "--data-dir", dataA)

	confOut := run("sync", "conflicts", "--data-dir", dataA, "--prefix", "/notes", "--json")
	var confs []dirsync.ConflictEntry
	if err := json.Unmarshal([]byte(confOut), &confs); err != nil || len(confs) != 1 {
		t.Fatalf("expected 1 conflict, got %q (err=%v)", confOut, err)
	}
	run("sync", "resolve", "--data-dir", dataA, confs[0].Path)
	run("sync", "now", "--data-dir", dataA)
	run("sync", "now", "--data-dir", dataB)

	confAfter := run("sync", "conflicts", "--data-dir", dataB, "--prefix", "/notes", "--json")
	var confs2 []dirsync.ConflictEntry
	if err := json.Unmarshal([]byte(confAfter), &confs2); err != nil || len(confs2) != 0 {
		t.Fatalf("expected 0 conflicts after resolve, got %q", confAfter)
	}

	// 4. One-way backup -> snapshot -> mutate/delete -> restore v1 snapshot on blank peer B!
	_ = os.WriteFile(filepath.Join(bkpSrc, "important.txt"), []byte("v1-precious"), 0o644)
	bkpOut := run("backup", "run", "--data-dir", dataA, "--json")
	var bkpRep dirsync.SyncReport
	if err := json.Unmarshal([]byte(bkpOut), &bkpRep); err != nil || len(bkpRep.Folders) != 1 || bkpRep.Folders[0].SnapshotID == "" {
		t.Fatalf("unexpected backup report: %s (err=%v)", bkpOut, err)
	}
	snapID := bkpRep.Folders[0].SnapshotID

	// Delete important.txt locally & run mirror backup again
	_ = os.Remove(filepath.Join(bkpSrc, "important.txt"))
	_ = os.WriteFile(filepath.Join(bkpSrc, "newer.txt"), []byte("v2-new"), 0o644)
	run("backup", "run", "--data-dir", dataA)

	// Peer B lists snapshots and restores v1 snapshot bit-exact without ever mounting FUSE/WinFsp!
	snapsOut := run("backup", "snapshots", "--data-dir", dataB, "--prefix", "/backups/src", "--json")
	var snaps []hsync.BackupSnapshotSummary
	if err := json.Unmarshal([]byte(snapsOut), &snaps); err != nil || len(snaps) != 2 {
		t.Fatalf("expected 2 backup snapshots on peer B, got %s (err=%v)", snapsOut, err)
	}

	rstOut := run("backup", "restore", "--data-dir", dataB, "--json", snapID, restoreDir)
	if !strings.Contains(rstOut, `"restored_files": 1`) {
		t.Fatalf("unexpected restore output: %s", rstOut)
	}
	if got, _ := os.ReadFile(filepath.Join(restoreDir, "important.txt")); string(got) != "v1-precious" {
		t.Fatalf("restored v1 content mismatch: %q", string(got))
	}

	// 5. Unified status, devices, checkpoint, backup delete, unified gc, remove
	run("status", "--data-dir", dataA, "--pull", "--json")
	run("sync", "devices", "--data-dir", dataA, "--json")
	run("sync", "checkpoint", "--data-dir", dataA, "--json")
	if out := run("backup", "prune", "--data-dir", dataA, "--keep-last", "1", "--dry-run"); !strings.Contains(out, "1 of 2 snapshots would be deleted") {
		t.Fatalf("%s", out)
	}
	if out := run("backup", "prune", "--data-dir", dataB, "--keep-last", "1"); !strings.Contains(out, "deleted 0 of 0") { // not its own
		t.Fatalf("%s", out)
	}
	run("backup", "delete", "--data-dir", dataA, snapID)
	run("gc", "--data-dir", dataA, "--dry-run", "--json")
	run("sync", "remove", "--data-dir", dataA, "notes")
	run("backup", "remove", "--data-dir", dataA, "backups-src")
}
