package dirsync

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/meta"
)

func rename(t *testing.T, from, to string) {
	t.Helper()
	if err := new(history).retryBusy(func() error { return os.Rename(from, to) }); err != nil {
		t.Fatal(err)
	}
}

func syncPaused(t *testing.T, m *Manager) {
	t.Helper()
	rep, err := m.SyncOnce(context.Background(), SyncOptions{})
	if err != nil {
		t.Fatalf("%s: %v", m.DeviceID(), err)
	}
	if rep.Err() == nil {
		t.Fatalf("%s synced a folder whose root is not there: %+v", m.DeviceID(), rep.Folders)
	}
	if f := rep.Folders[0]; f.LocalDeleted+f.RemoteDeleted+f.RemoteApplied+f.LocalCreated > 0 {
		t.Fatalf("%s: a paused folder did something: %+v", m.DeviceID(), f)
	}
}

// vanish makes dir disappear like an unmounted disk and returns how to bring it back.
var vanish = map[string]func(t *testing.T, dir string) (back func()){
	"gone": func(t *testing.T, dir string) func() {
		rename(t, dir, dir+".away")
		return func() { rename(t, dir+".away", dir) }
	},
	"empty": func(t *testing.T, dir string) func() {
		rename(t, dir, dir+".away")
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		return func() {
			if left := treeSnapshot(t, dir); len(left) > 0 {
				t.Errorf("files were written below the mount point: %v", left)
			}
			if err := os.Remove(dir); err != nil {
				t.Error(err)
			}
			rename(t, dir+".away", dir)
		}
	},
	"other files": func(t *testing.T, dir string) func() {
		rename(t, dir, dir+".away")
		write(t, dir, "unrelated", "written while the disk was not mounted")
		return func() {
			if left := treeSnapshot(t, dir); len(left) != 1 {
				t.Errorf("files were written below the mount point: %v", left)
			}
			if err := os.RemoveAll(dir); err != nil {
				t.Error(err)
			}
			rename(t, dir+".away", dir)
		}
	},
}

func TestVanishedRootPausesInsteadOfDeleting(t *testing.T) {
	for how, away := range vanish {
		for _, restart := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s,restart=%v", strings.ReplaceAll(how, " ", "-"), restart), func(t *testing.T) {
				cloud := newFaultyCloud(t)
				a, b := filepath.Join(t.TempDir(), "a"), filepath.Join(t.TempDir(), "b") // both are created
				cfg := DefaultConfig(t.TempDir(), [32]byte{1})
				cfg.DeviceID = "a"
				open := func() *Manager {
					m, err := NewManager(cfg, cloud, bidi(a))
					if err != nil {
						t.Fatal(err)
					}
					return m
				}
				ma := open()
				defer func() { _ = ma.Close() }()
				mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
				syncOK(t, ma, mb)
				write(t, a, "f1", "one")
				write(t, a, "f2", "two")
				write(t, a, "sub/deep/g", "three")
				syncOK(t, ma, mb)

				back := away(t, a)
				if restart {
					_ = ma.Close()
					ma = open()
				}
				syncPaused(t, ma)
				write(t, b, "new", "made on b meanwhile")
				write(t, b, "f1", "edited on b meanwhile")
				if err := os.Remove(filepath.Join(b, "f2")); err != nil {
					t.Fatal(err)
				}
				syncOK(t, mb)
				syncPaused(t, ma)
				syncOK(t, mb)
				if n := len(treeSnapshot(t, b)); n != 5 {
					t.Fatalf("b lost files: %v", treeSnapshot(t, b))
				}

				back()
				write(t, a, "sub/late", "made on a while it was away")
				syncOK(t, ma, mb, ma)
				assertTreesEqual(t, "a", a, "b", b)
				assertNoConflicts(t, a, b)
				got := treeSnapshot(t, a)
				if len(got) != 6 || got["f2"] != "" || got["new"] == "" || got["sub/late"] == "" {
					t.Fatalf("after the folder came back: %v", got)
				}
				if s := mustReadFile(t, filepath.Join(a, "f1")); s != "edited on b meanwhile" {
					t.Fatalf("f1 = %q", s)
				}
			})
		}
	}
}

func TestDeletingEverythingInsideAFolderStillSyncs(t *testing.T) {
	cloud := newFaultyCloud(t)
	a, b := t.TempDir(), t.TempDir()
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
	write(t, a, "f", "one")
	write(t, a, "sub/deep/g", "two")
	syncOK(t, ma, mb)
	for _, rel := range []string{"f", "sub"} {
		if err := os.RemoveAll(filepath.Join(a, rel)); err != nil {
			t.Fatal(err)
		}
	}
	syncOK(t, ma, mb)
	if left := treeSnapshot(t, b); len(left) != 0 {
		t.Fatalf("b still has %v", left)
	}
}

func TestLostMarker(t *testing.T) {
	cloud := newFaultyCloud(t)
	a, b := t.TempDir(), t.TempDir()
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
	write(t, a, "f", "one")
	write(t, a, "g", "two")
	syncOK(t, ma, mb)
	marker := filepath.Join(a, FolderMarkerName)
	unmark := func() {
		t.Helper()
		if err := os.Remove(marker); err != nil {
			t.Fatal(err)
		}
	}

	// Alone, that proves nothing bad: every file is still there.
	unmark()
	write(t, a, "h", "three")
	syncOK(t, ma, mb)
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("the marker was not restored: %v", err)
	}
	assertTreesEqual(t, "a", a, "b", b)

	// Together with missing files it does, until the user says otherwise.
	unmark()
	if err := os.Remove(filepath.Join(a, "f")); err != nil {
		t.Fatal(err)
	}
	syncPaused(t, ma)
	syncOK(t, mb)
	if len(treeSnapshot(t, b)) != 3 {
		t.Fatalf("b lost files: %v", treeSnapshot(t, b))
	}
	write(t, a, FolderMarkerName, "")
	syncOK(t, ma, mb)
	assertTreesEqual(t, "a", a, "b", b)
	if _, err := os.Stat(filepath.Join(b, "f")); !os.IsNotExist(err) {
		t.Fatal("the deletion did not arrive")
	}
}

// Folders of v0.4.2 have no marker yet.
func TestFolderFromOlderVersion(t *testing.T) {
	for how, away := range vanish {
		t.Run(strings.ReplaceAll(how, " ", "-"), func(t *testing.T) {
			cloud := newFaultyCloud(t)
			a, b := filepath.Join(t.TempDir(), "a"), t.TempDir()
			ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
			mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
			write(t, a, "f", "one")
			write(t, a, "g", "two")
			syncOK(t, ma, mb)
			if err := os.Remove(filepath.Join(a, FolderMarkerName)); err != nil {
				t.Fatal(err)
			}
			ma.states["s"].joined = false

			back := away(t, a)
			syncPaused(t, ma)
			back()
			if err := os.Remove(filepath.Join(a, "f")); err != nil { // before the first sync of this version
				t.Fatal(err)
			}
			syncOK(t, ma, mb)
			if got := treeSnapshot(t, b); len(got) != 1 || got["g"] == "" {
				t.Fatalf("b has %v", got)
			}
			if _, err := os.Stat(filepath.Join(a, FolderMarkerName)); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// The disk disappears in the middle of a pass: while cloud data is downloaded.
func TestRootVanishesDuringDownload(t *testing.T) {
	for how, away := range vanish {
		t.Run(strings.ReplaceAll(how, " ", "-"), func(t *testing.T) {
			if runtime.GOOS == "windows" {
				t.Skip("Windows does not rename a directory with open files in it")
			}
			cloud := newFaultyCloud(t)
			a, b := t.TempDir(), filepath.Join(t.TempDir(), "b")
			ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
			mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
			write(t, a, "keep/old", "on both")
			write(t, a, "gone", "deleted on a later")
			syncOK(t, ma, mb)
			for i := range 30 {
				write(t, a, fmt.Sprintf("n%d/f%d", i%3, i), noise(i, 20_000))
			}
			if err := os.Remove(filepath.Join(a, "gone")); err != nil {
				t.Fatal(err)
			}
			syncOK(t, ma)

			var once sync.Once // requests run in parallel
			var back func()
			cloud.beforeGet(func(string, int64, int64) error {
				once.Do(func() { back = away(t, b) })
				return nil
			})
			mb.cfg.MaxDownloads = 1
			rep, err := mb.SyncOnce(context.Background(), SyncOptions{})
			if err != nil || rep.Err() == nil {
				t.Fatalf("rep=%+v err=%v", rep, err)
			}
			cloud.beforeGet(nil)
			syncPaused(t, mb)
			back()
			syncOK(t, mb, ma, mb)
			assertTreesEqual(t, "a", a, "b", b)
			assertNoConflicts(t, a, b)
			if n := len(treeSnapshot(t, a)); n != 30+3+2 {
				t.Fatalf("%d entries left: %v", n, treeSnapshot(t, a))
			}
		})
	}
}

// One paused folder does not hold up the others.
func TestOtherFoldersGoOnWhileOneIsPaused(t *testing.T) {
	cloud := newFaultyCloud(t)
	two := func(dir string) []FolderConfig {
		return []FolderConfig{
			{ID: "s", LocalDir: filepath.Join(dir, "s"), RemotePrefix: "/s", Mode: ModeBidirectional},
			{ID: "t", LocalDir: filepath.Join(dir, "t"), RemotePrefix: "/t", Mode: ModeBidirectional},
		}
	}
	a, b := t.TempDir(), t.TempDir()
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, two(a))
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, two(b))
	write(t, a, "s/f", "one")
	write(t, a, "t/f", "two")
	syncOK(t, ma, mb)
	vanish["gone"](t, filepath.Join(a, "s"))
	write(t, a, "t/g", "three")
	write(t, b, "t/h", "four")
	syncOK(t, mb)
	syncPaused(t, ma)
	syncOK(t, mb)
	assertTreesEqual(t, "a/t", filepath.Join(a, "t"), "b/t", filepath.Join(b, "t"))
	if len(treeSnapshot(t, filepath.Join(b, "t"))) != 3 || len(treeSnapshot(t, filepath.Join(b, "s"))) != 1 {
		t.Fatalf("b has %v", treeSnapshot(t, b))
	}
}

func TestBackupKeepsFilesOfVanishedSource(t *testing.T) {
	for _, snapshotOnly := range []bool{false, true} {
		for how, away := range vanish {
			t.Run(fmt.Sprintf("snapshotOnly=%v,%s", snapshotOnly, strings.ReplaceAll(how, " ", "-")), func(t *testing.T) {
				cloud := newFaultyCloud(t)
				src := filepath.Join(t.TempDir(), "src")
				fc := FolderConfig{ID: "bk", LocalDir: src, RemotePrefix: "/bk", Mode: ModeBackup, BackupPolicy: PolicyMirror, AutoSnapshot: true, SnapshotOnly: snapshotOnly}
				m := newTestPeer(t, cloud, [32]byte{1}, "a", nil, []FolderConfig{fc})
				write(t, src, "f", "one")
				write(t, src, "sub/g", "two")
				snapshots := func() int {
					t.Helper()
					l, err := m.ListBackupSnapshots(context.Background(), "bk")
					if err != nil {
						t.Fatal(err)
					}
					return len(l)
				}
				syncOK(t, m)
				back := away(t, src)
				syncPaused(t, m)
				syncPaused(t, m)
				if n := snapshots(); n != 1 {
					t.Fatalf("%d snapshots, want the one from before", n)
				}
				back()
				if err := os.Remove(filepath.Join(src, "f")); err != nil {
					t.Fatal(err)
				}
				rep, err := m.SyncOnce(context.Background(), SyncOptions{})
				if err != nil || rep.Err() != nil || rep.Folders[0].LocalDeleted != 1 {
					t.Fatalf("rep=%+v err=%v", rep, err)
				}
				// Deleting everything in the same directory is what a mirror mirrors.
				if err := os.RemoveAll(filepath.Join(src, "sub")); err != nil {
					t.Fatal(err)
				}
				rep, err = m.SyncOnce(context.Background(), SyncOptions{})
				if err != nil || rep.Err() != nil || rep.Folders[0].LocalDeleted == 0 {
					t.Fatalf("rep=%+v err=%v", rep, err)
				}
				if _, err := os.Stat(filepath.Join(src, FolderMarkerName)); !os.IsNotExist(err) {
					t.Fatal("a backup wrote into its source")
				}
			})
		}
	}
}

func TestDaemonPausesAndResumes(t *testing.T) {
	for how, away := range vanish {
		t.Run(strings.ReplaceAll(how, " ", "-"), func(t *testing.T) {
			if runtime.GOOS == "windows" {
				t.Skip("a watched directory cannot be renamed on Windows")
			}
			cloud := newFaultyCloud(t)
			a, b := filepath.Join(t.TempDir(), "a"), filepath.Join(t.TempDir(), "b")
			da := startDaemon(t, cloud, "a", a, nil)
			startDaemon(t, cloud, "b", b, nil)
			eventually(t, "both folders", func() bool {
				_, errA := os.Stat(filepath.Join(a, FolderMarkerName))
				_, errB := os.Stat(filepath.Join(b, FolderMarkerName))
				return errA == nil && errB == nil
			})
			for i := range 20 {
				write(t, a, fmt.Sprintf("d%d/f%d", i%4, i), fmt.Sprint(i))
			}
			full := func(dir string, n int) func() bool {
				return func() bool {
					if _, err := os.Stat(dir); err != nil {
						return false
					}
					return len(treeSnapshot(t, dir)) == n
				}
			}
			eventually(t, "b to have everything", full(b, 24))
			paused := func() bool {
				da.m.mu.Lock()
				defer da.m.mu.Unlock()
				return da.m.states["s"].view == nil
			}
			back := away(t, a)
			eventually(t, "a to pause", paused)
			write(t, b, "from-b", "new")
			time.Sleep(700 * time.Millisecond)
			if n := len(treeSnapshot(t, b)); n != 25 {
				t.Fatalf("b has %d entries", n)
			}
			if !paused() {
				t.Fatal("a went on without its folder")
			}
			back()
			write(t, a, "from-a", "new")
			eventually(t, "a and b to be equal", func() bool { return full(a, 26)() && full(b, 26)() })
			assertTreesEqual(t, "a", a, "b", b)

			// Events work again as well.
			eventually(t, "a to watch again", func() bool { return !paused() })
			write(t, a, "later", "x")
			if err := os.RemoveAll(filepath.Join(a, "d1")); err != nil {
				t.Fatal(err)
			}
			// Only then is b read, as reading fails for files that are being deleted. Up to here a
			// file that disappears from b is a real failure.
			eventually(t, "later changes on b", func() bool {
				_, errGone := os.Lstat(filepath.Join(b, "d1"))
				_, errNew := os.Lstat(filepath.Join(b, "later"))
				return os.IsNotExist(errGone) && errNew == nil
			})
			assertTreesEqual(t, "a", a, "b", b)
			if n := len(treeSnapshot(t, b)); n != 26+1-6 {
				t.Fatalf("b has %d entries", n)
			}
		})
	}
}

func TestMkdirBelowNeverCreatesTheRoot(t *testing.T) {
	root := filepath.Join(t.TempDir(), "root")
	if err := mkdirBelow(root, filepath.Join(root, "a", "b"), 0o755); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("err=%v", err)
	}
	if _, err := os.Stat(root); !os.IsNotExist(err) {
		t.Fatal("the root was created")
	}
	if err := os.Mkdir(root, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := mkdirBelow(root, filepath.Join(root, "a", "b"), 0o755); err == nil {
		t.Fatal("wrote into a directory without the marker")
	}
	write(t, root, FolderMarkerName, "")
	if err := mkdirBelow(root, filepath.Join(root, "a", "b"), 0o755); err != nil {
		t.Fatal(err)
	}
	if fi, err := os.Stat(filepath.Join(root, "a", "b")); err != nil || !fi.IsDir() {
		t.Fatalf("%v %v", fi, err)
	}
}

// The disk is away while the folder is read, and back when that is checked.
func TestRootThatComesBackDuringScan(t *testing.T) {
	dir, away := t.TempDir(), t.TempDir()
	write(t, away, "d/f", "f")
	write(t, away, FolderMarkerName, "")
	baseline := map[string]*BaselineEntry{"d": {RelPath: "d", Kind: meta.KindDir}, "d/f": {RelPath: "d/f", Kind: meta.KindFile}}
	comeBack := func() {
		if err := os.CopyFS(dir, os.DirFS(away)); err != nil {
			t.Fatal(err)
		}
	}
	var re *rootError

	// It is away from the start.
	fs := &folderState{joined: true, baseline: baseline}
	if err := fs.openRoot(dir); err != nil || !fs.unmarked {
		t.Fatalf("err=%v, unmarked=%v", err, fs.unmarked)
	}
	comeBack()
	if err := fs.confirmRoot(dir, baseline, nil); !errors.As(err, &re) {
		t.Errorf("everything counts as deleted: %v", err)
	}

	// It goes away and comes back during the scan.
	fs = &folderState{joined: true, baseline: baseline}
	if err := fs.openRoot(dir); err != nil || fs.unmarked {
		t.Fatalf("err=%v, unmarked=%v", err, fs.unmarked)
	}
	if err := fs.confirmRoot(dir, baseline, nil); !errors.As(err, &re) {
		t.Errorf("everything counts as deleted: %v", err)
	}
	if err := os.RemoveAll(filepath.Join(dir, "d")); err != nil {
		t.Fatal(err)
	}
	if err := fs.confirmRoot(dir, baseline, nil); err != nil {
		t.Errorf("a real deletion is not accepted: %v", err)
	}
}
