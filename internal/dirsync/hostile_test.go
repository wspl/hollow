//go:build !windows

package dirsync

import (
	"context"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/meta"
	hsync "github.com/wspl/hollow/internal/sync"
)

// needsPermissions skips a test for root, who may read and write everything.
func needsPermissions(t *testing.T) {
	t.Helper()
	if os.Getuid() == 0 {
		t.Skip("root may read everything")
	}
}

func chmod(t *testing.T, mode os.FileMode, elem ...string) {
	t.Helper()
	p := filepath.Join(elem...)
	if err := os.Chmod(p, mode); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(p, 0o755) })
}

// missed returns the paths that a pass has reported as left out.
func missed(t *testing.T, m *Manager) string {
	t.Helper()
	rep, err := m.SyncOnce(context.Background(), SyncOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, f := range rep.Folders {
		if f.Error != "" {
			t.Fatalf("%s is paused: %s", f.FolderID, f.Error)
		}
		for _, x := range f.Missed {
			out = append(out, x.Path)
		}
	}
	return strings.Join(out, " ")
}

// One file that cannot be read must not keep the rest from being synced, and is synced once it can be.
func TestUnreadableFileDoesNotStopTheRest(t *testing.T) {
	needsPermissions(t)
	cloud := newFaultyCloud(t)
	a, b := t.TempDir(), t.TempDir()
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
	write(t, a, "known", "v1")
	syncOK(t, ma, mb)
	write(t, a, "secret", "not for everyone")
	write(t, a, "known", "v2, longer")
	write(t, a, "other", "fine")
	chmod(t, 0, a, "secret")
	chmod(t, 0, a, "known")
	rep, err := ma.SyncOnce(context.Background(), SyncOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got := rep.Folders[0].DeferredLocked; len(got) != 2 {
		t.Errorf("files left out: %v", got)
	}
	syncOK(t, mb)
	if got := mustReadFile(t, filepath.Join(b, "other")); got != "fine" {
		t.Fatalf("got %q", got)
	}
	if got := mustReadFile(t, filepath.Join(b, "known")); got != "v1" {
		t.Fatalf("got %q", got)
	}
	chmod(t, 0o644, a, "secret")
	chmod(t, 0o644, a, "known")
	syncOK(t, ma, mb)
	assertTreesEqual(t, "a", a, "b", b)
}

// What is in a directory that cannot be listed is not known to be deleted.
func TestUnreadableDirectoryIsNotDeleted(t *testing.T) {
	needsPermissions(t)
	cloud := newFaultyCloud(t)
	a, b := t.TempDir(), t.TempDir()
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
	for _, name := range []string{"closed/one", "closed/deep/two", "open/three"} {
		write(t, a, name, "content of "+name)
	}
	syncOK(t, ma, mb)
	chmod(t, 0, a, "closed")
	write(t, a, "open/four", "new")
	if err := os.Remove(filepath.Join(a, "open/three")); err != nil {
		t.Fatal(err)
	}
	syncOK(t, ma, mb)
	for name, want := range map[string]bool{"closed/one": true, "closed/deep/two": true, "open/three": false, "open/four": true} {
		if _, err := os.Stat(filepath.Join(b, name)); (err == nil) != want {
			t.Errorf("%s: %v", name, err)
		}
	}
	// Changes that arrive for it wait.
	write(t, b, "closed/one", "changed on b")
	write(t, b, "closed/new", "made on b")
	syncOK(t, mb, ma)
	chmod(t, 0o755, a, "closed")
	syncOK(t, ma, mb, ma)
	assertTreesEqual(t, "a", a, "b", b)
	if got := mustReadFile(t, filepath.Join(a, "closed/one")); got != "changed on b" {
		t.Fatalf("got %q", got)
	}
}

// A directory that nobody may write to holds up only what belongs into it.
func TestLockedDirectoryDoesNotStopTheRest(t *testing.T) {
	needsPermissions(t)
	if runtime.GOOS != "darwin" {
		t.Skip("only root can lock a directory here")
	}
	lock := func(flag, dir string) {
		if out, err := exec.Command("chflags", flag, dir).CombinedOutput(); err != nil {
			t.Fatalf("%v: %s", err, out)
		}
	}
	cloud := newFaultyCloud(t)
	a, b := t.TempDir(), t.TempDir()
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
	for _, name := range []string{"fixed/changed", "fixed/deleted", "fixed/moved", "fixed/dir/x", "elsewhere"} {
		write(t, a, name, "v1")
	}
	syncOK(t, ma, mb)
	fixed := filepath.Join(b, "fixed")
	lock("uchg", fixed)
	t.Cleanup(func() { lock("nouchg", fixed) })
	write(t, a, "fixed/changed", "v2")
	write(t, a, "fixed/new", "new")
	write(t, a, "fixed/newdir/file", "new")
	write(t, a, "elsewhere", "v2")
	write(t, a, "zzz", "new")
	if err := os.Remove(filepath.Join(a, "fixed/deleted")); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(a, "fixed/moved"), filepath.Join(a, "moved")); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(filepath.Join(a, "fixed/dir")); err != nil {
		t.Fatal(err)
	}
	syncOK(t, ma)
	for range 3 {
		if _, err := mb.SyncOnce(context.Background(), SyncOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	if got := mustReadFile(t, filepath.Join(b, "elsewhere")); got != "v2" {
		t.Fatalf("got %q", got)
	}
	if got := mustReadFile(t, filepath.Join(b, "zzz")); got != "new" {
		t.Fatalf("got %q", got)
	}
	syncOK(t, ma) // b must not have published anything about it
	if got := mustReadFile(t, filepath.Join(a, "fixed/changed")); got != "v2" {
		t.Fatalf("got %q", got)
	}
	lock("nouchg", fixed)
	syncOK(t, mb, ma, mb)
	assertTreesEqual(t, "a", a, "b", b)
	assertNoConflicts(t, a, b)
}

// A directory can be closed and moved at the same time, by the user here or on another machine.
func TestClosedDirectoriesThatMove(t *testing.T) {
	needsPermissions(t)
	cloud := newFaultyCloud(t)
	a, b := t.TempDir(), t.TempDir()
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
	for _, name := range []string{"here/one", "here/deep/two", "there/three", "there/deep/four", "listed/five", "listed/six"} {
		write(t, a, name, "content of "+name)
	}
	syncOK(t, ma, mb)
	// Renamed here, then closed.
	if err := os.Rename(filepath.Join(a, "here"), filepath.Join(a, "moved here")); err != nil {
		t.Fatal(err)
	}
	chmod(t, 0, a, "moved here")
	// Closed here, renamed there.
	chmod(t, 0, a, "there")
	if err := os.Rename(filepath.Join(b, "there"), filepath.Join(b, "moved there")); err != nil {
		t.Fatal(err)
	}
	// Names can be read, nothing else.
	chmod(t, 0o644, a, "listed")
	write(t, b, "listed/five", "changed on b")
	if err := os.Remove(filepath.Join(b, "listed/six")); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		syncOK(t, ma, mb)
	}
	for _, name := range []string{"moved here/one", "moved here/deep/two", "moved there/three", "moved there/deep/four", "listed/five"} {
		if _, err := os.Stat(filepath.Join(b, name)); err != nil {
			t.Error(err)
		}
	}
	for _, name := range []string{"moved here", "there", "moved there", "listed"} {
		_ = os.Chmod(filepath.Join(a, name), 0o755)
	}
	for range 2 {
		syncOK(t, ma, mb)
	}
	assertTreesEqual(t, "a", a, "b", b)
	assertNoConflicts(t, a, b)
	want := map[string]string{"moved here/one": "content of here/one", "moved there/deep/four": "content of there/deep/four", "listed/five": "changed on b"}
	for name, content := range want {
		if got := mustReadFile(t, filepath.Join(a, name)); got != content {
			t.Errorf("%s: %q", name, got)
		}
	}
	if m := missed(t, ma); m != "" {
		t.Errorf("still missed: %s", m)
	}
}

// Another system may allow names that this one cannot create, for a file, for a directory with files
// in it, and as the new name of something that is here.
func TestNamesThatCannotBeCreatedHere(t *testing.T) {
	cloud := newFaultyCloud(t)
	a, b := t.TempDir(), t.TempDir()
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
	write(t, a, "file", "content")
	write(t, a, "dir/file", "in dir")
	syncOK(t, ma, mb)

	long := strings.Repeat("x", 1000)
	proj := ma.eng.Project()
	id := func(p string) string { return proj.ByPath[p].ObjID }
	write(t, a, "other", "fine")
	ma.eng.LocalMove([]string{id("/s/file")}, id("/s"), long)
	ma.eng.LocalMove([]string{id("/s/dir")}, id("/s"), long+"dir")
	newDir, _ := ma.eng.LocalCreateDir(id("/s"), long+"new", 0o755)
	ma.eng.LocalCreateSymlinkWithID("", newDir, "link", "target", 0o777, 1)
	ma.eng.LocalCreateSymlinkWithID("", id("/s"), long+"link", "target", 0o777, 1)
	for range 3 {
		syncOK(t, ma, mb)
	}
	for _, d := range []string{a, b} {
		for name, want := range map[string]string{"file": "content", "dir/file": "in dir", "other": "fine"} {
			if got := mustReadFile(t, filepath.Join(d, name)); got != want {
				t.Errorf("%s: %q", name, got)
			}
		}
	}
	if m := missed(t, mb); strings.Count(m, long) < 4 {
		t.Errorf("the report does not tell what is missing here: %d paths", strings.Count(m, long))
	}
	ma.eng.LocalMove([]string{id("/s/file")}, id("/s"), "short again")
	ma.eng.LocalMove([]string{id("/s/dir")}, id("/s"), "dir")
	syncOK(t, ma, mb, ma)
	for _, d := range []string{a, b} {
		if got := mustReadFile(t, filepath.Join(d, "short again")); got != "content" {
			t.Errorf("got %q", got)
		}
		if got := mustReadFile(t, filepath.Join(d, "dir/file")); got != "in dir" {
			t.Errorf("got %q", got)
		}
	}
	assertNoConflicts(t, a, b)
}

// Rules that cannot be read are no reason to upload what they exclude.
func TestUnreadableRulesPauseTheFolder(t *testing.T) {
	needsPermissions(t)
	for _, mode := range []FolderConfig{
		{Mode: ModeBidirectional}, {Mode: ModeBackup, BackupPolicy: PolicyMirror}, {Mode: ModeBackup, BackupPolicy: PolicyMirror, SnapshotOnly: true},
	} {
		cloud := newFaultyCloud(t)
		dir := t.TempDir()
		fc := mode
		fc.ID, fc.LocalDir, fc.RemotePrefix = "s", dir, "/s"
		m := newTestPeer(t, cloud, [32]byte{1}, "a", nil, []FolderConfig{fc})
		write(t, dir, ".hollowignore", "secret\n")
		write(t, dir, "file", "v1")
		syncOK(t, m)
		write(t, dir, "secret", noise(1, 100_000))
		chmod(t, 0, dir, ".hollowignore")
		rep, err := m.SyncOnce(context.Background(), SyncOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if rep.Folders[0].Error == "" || rep.Folders[0].UploadedBytes > 0 {
			t.Fatalf("%+v: %+v", mode, rep.Folders[0])
		}
		chmod(t, 0o644, dir, ".hollowignore")
		write(t, dir, "file", "v2, longer")
		if rep, err := m.SyncOnce(context.Background(), SyncOptions{}); err != nil || rep.Folders[0].Error != "" || rep.Folders[0].UploadedBytes > 50_000 {
			t.Fatalf("%v, %+v", err, rep)
		}
	}
}

// What a backup has of an unreadable file or directory stays in it, and is reported.
func TestBackupOfWhatCannotBeRead(t *testing.T) {
	needsPermissions(t)
	for _, only := range []bool{false, true} {
		for _, policy := range []BackupPolicy{PolicyMirror, PolicyAppendOnly} {
			cloud := newFaultyCloud(t)
			dir := t.TempDir()
			fc := FolderConfig{ID: "s", LocalDir: dir, RemotePrefix: "/s", Mode: ModeBackup, BackupPolicy: policy, SnapshotOnly: only, AutoSnapshot: true}
			m := newTestPeer(t, cloud, [32]byte{1}, "a", nil, []FolderConfig{fc})
			for _, name := range []string{"closed/one", "closed/deep/two", "closed.txt", "closed0", "open/three", "listed/four", "listed/deep/five"} {
				write(t, dir, name, "content of "+name)
			}
			syncOK(t, m)
			chmod(t, 0, dir, "closed")
			chmod(t, 0o644, dir, "listed")
			write(t, dir, "new/closed/six", "x")
			chmod(t, 0, dir, "new/closed")
			write(t, dir, "open/seven", "new")
			for _, name := range []string{"open/three", "closed0"} {
				if err := os.Remove(filepath.Join(dir, name)); err != nil {
					t.Fatal(err)
				}
			}
			for range 2 {
				rep, err := m.SyncOnce(context.Background(), SyncOptions{ForceSnapshot: true})
				if err != nil {
					t.Fatal(err)
				}
				f := rep.Folders[0]
				older := map[string]bool{}
				for _, x := range f.Missed {
					older[x.Path] = x.HasOlder
				}
				if len(older) != 3 || !older["closed"] || !older["listed"] || older["new/closed"] || f.failedFiles() == nil {
					t.Fatalf("snapshot only %v: %+v", only, f.Missed)
				}
				if f.SnapshotID == "" {
					t.Fatal("no snapshot")
				}
				out := t.TempDir()
				if _, err := m.RestoreBackupSnapshot(context.Background(), f.SnapshotID, out); err != nil {
					t.Fatal(err)
				}
				_ = os.Chmod(filepath.Join(out, "listed"), 0o755) // it got its permissions back
				got := treeSnapshot(t, out)
				for name, want := range map[string]bool{
					"closed/one": true, "closed/deep/two": true, "closed.txt": true, "listed/four": true, "listed/deep/five": true, "open/seven": true,
					"open/three": policy != PolicyMirror, "closed0": policy != PolicyMirror, "new/closed/six": false,
				} {
					if _, have := got[name]; have != want {
						t.Errorf("snapshot only %v, %s: %s in the backup: %v", only, policy, name, have)
					}
				}
			}
			chmod(t, 0o755, dir, "closed")
			chmod(t, 0o755, dir, "listed")
			chmod(t, 0o755, dir, "new/closed")
			if m := missed(t, m); m != "" {
				t.Errorf("still missed: %s", m)
			}
		}
	}
}

// The daemon notices by itself when a directory can be read or written again.
func TestDaemonGoesOnWhenADirectoryOpens(t *testing.T) {
	needsPermissions(t)
	cloud := newFaultyCloud(t)
	a, b := t.TempDir(), t.TempDir()
	for _, name := range []string{"closed/deep/one", "fixed/two", "rest"} {
		write(t, a, name, "v1")
	}
	startDaemon(t, cloud, "a", a, nil)
	startDaemon(t, cloud, "b", b, nil)
	waitEqual(t, "the start", a, b)
	chmod(t, 0, a, "closed")
	chmod(t, 0o555, b, "fixed")
	write(t, a, "fixed/new", "new")
	write(t, a, "rest", "v2")
	eventually(t, "the rest", func() bool { raw, _ := os.ReadFile(filepath.Join(b, "rest")); return string(raw) == "v2" })
	write(t, b, "closed/from b", "new")
	time.Sleep(500 * time.Millisecond)
	if _, err := os.Stat(filepath.Join(b, "closed/deep/one")); err != nil {
		t.Fatal(err)
	}
	chmod(t, 0o755, a, "closed")
	chmod(t, 0o755, b, "fixed")
	waitEqual(t, "opened again", a, b)
	write(t, a, "closed/deep/one", "v2, and its events arrive")
	waitEqual(t, "a change in it", a, b)
}

// A folder whose disk is full, or whose hook fails, must not keep the others from being synced.
func TestOneFolderThatFailsDoesNotStopTheOthers(t *testing.T) {
	cloud := newFaultyCloud(t)
	rootA, rootB := t.TempDir(), t.TempDir()
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, foldersIn(t, rootA, "1", "2", "3"))
	folders := foldersIn(t, rootB, "1", "2", "3")
	folders[1].PreHook = "test ! -e ../fail"
	saved := t.TempDir()
	write(t, saved, "x", "x")
	folders = append(folders, FolderConfig{ID: "backup", LocalDir: saved, RemotePrefix: "/backup", Mode: ModeBackup, SnapshotOnly: true, AutoSnapshot: true,
		PreHook: "test ! -e " + filepath.Join(rootB, "fail")})
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, folders)
	problems := func() (out []string) {
		for _, fc := range folders {
			if p := FolderProblem(mb.cfg.DataDir, fc); p != "" {
				out = append(out, fc.ID+": "+p)
			}
		}
		return out
	}
	syncOK(t, ma, mb)
	if p := problems(); len(p) > 0 {
		t.Fatalf("%q", p)
	}
	write(t, rootB, "fail", "")
	for _, id := range []string{"1", "2", "3"} {
		write(t, rootA, id+"/new", "from a")
		write(t, rootB, id+"/other", "from b")
	}
	syncOK(t, ma)
	rep, err := mb.SyncOnce(context.Background(), SyncOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Err() == nil || rep.Folders[0].Error+rep.Folders[2].Error != "" || !strings.Contains(rep.Folders[1].Error, "pre-hook failed") {
		t.Fatalf("%+v", rep.Folders)
	}
	if p := problems(); len(p) != 2 || !strings.HasPrefix(p[0], "2: ") || !strings.HasPrefix(p[1], "backup: ") || !strings.Contains(p[1], "pre-hook failed") {
		t.Errorf("%q", p)
	}
	syncOK(t, ma)
	for _, id := range []string{"1", "3"} {
		assertTreesEqual(t, "a", filepath.Join(rootA, id), "b", filepath.Join(rootB, id))
	}
	if err := os.Remove(filepath.Join(rootB, "fail")); err != nil {
		t.Fatal(err)
	}
	syncOK(t, mb, ma)
	assertTreesEqual(t, "a", rootA, "b", rootB)
	if p := problems(); len(p) > 0 {
		t.Errorf("%q", p)
	}
}

// Names that are unusual, but allowed here. A backslash used to be taken for something unsafe: the file
// was deleted from the folder that it was created in, and a backup with it could not be restored.
func TestUnusualNames(t *testing.T) {
	list := []string{`dev-disk-by\x2duuid.swap`, `dir\with/file`, "new\nline", " lead", "trail ", "dot.", "con", "a:b", `quo"te`, "*?<>|", "-rf", "~",
		"e\u0301 in two", "\u00e9 in one", strings.Repeat("long", 60), "conflict (conflict-a-1)", "%2F", "\U0010F780"}
	cloud := newFaultyCloud(t)
	a, b := t.TempDir(), t.TempDir()
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
	want := map[string]string{}
	for _, name := range list {
		write(t, a, name, "content of "+name)
		want[name] = "content of " + name
	}
	if err := os.Symlink(`to\somewhere`, filepath.Join(a, `li\nk`)); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		syncOK(t, ma, mb)
	}
	for _, d := range []string{a, b} {
		for name, content := range want {
			if got, err := os.ReadFile(filepath.Join(d, name)); err != nil || string(got) != content {
				t.Errorf("%q: %q, %v", name, got, err)
			}
		}
		if got, err := os.Readlink(filepath.Join(d, `li\nk`)); err != nil || got != `to\somewhere` {
			t.Errorf("%q, %v", got, err)
		}
	}
	if err := os.Rename(filepath.Join(b, `dir\with`), filepath.Join(b, `dir\without`)); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(b, "a:b")); err != nil {
		t.Fatal(err)
	}
	syncOK(t, mb, ma)
	assertTreesEqual(t, "a", a, "b", b)

	for _, only := range []bool{false, true} {
		fc := FolderConfig{ID: "k", LocalDir: a, RemotePrefix: "/k", Mode: ModeBackup, BackupPolicy: PolicyMirror, SnapshotOnly: only, AutoSnapshot: true}
		m := newTestPeer(t, newFaultyCloud(t), [32]byte{1}, "a", nil, []FolderConfig{fc})
		rep, err := m.SyncOnce(context.Background(), SyncOptions{})
		if err != nil {
			t.Fatal(err)
		}
		out := t.TempDir()
		if _, err := m.RestoreBackupSnapshot(context.Background(), rep.Folders[0].SnapshotID, out); err != nil {
			t.Fatal(err)
		}
		if got, want := treeSnapshot(t, out), treeSnapshot(t, a); !maps.Equal(got, want) {
			t.Errorf("snapshot only %v\ngot  %v\nwant %v", only, got, want)
		}
	}
}

// snapshotOf publishes a snapshot with other names than its files have here, as if another system had made it.
func snapshotOf(t *testing.T, m *Manager, id string, rename map[string]string) string {
	t.Helper()
	ctx := context.Background()
	snap, _, err := hsync.GetBackupSnapshot(ctx, m.syncStore, m.cfg.MasterKey, id)
	if err != nil {
		t.Fatal(err)
	}
	for i := range snap.Entries {
		if to, ok := rename[snap.Entries[i].RelPath]; ok {
			snap.Entries[i].RelPath = to
		}
	}
	snap.ID, snap.Version, snap.TreeShards, snap.ShardCount = "renamed-20260101-000000-aaaaaa", hsync.BackupSnapshotVersionInline, nil, 0
	if _, err := hsync.PutBackupSnapshot(ctx, m.syncStore, m.cfg.MasterKey, snap); err != nil {
		t.Fatal(err)
	}
	return snap.ID
}

// A backup of a Linux machine restored elsewhere: some names are the same there, and one is too long.
func TestRestoreNamesOfAnotherSystem(t *testing.T) {
	src := t.TempDir()
	for _, name := range []string{"1", "2", "3", "4", "5", "d1/x", "d2/x", "d3/y"} {
		write(t, src, name, "content of "+name)
	}
	fc := FolderConfig{ID: "k", LocalDir: src, RemotePrefix: "/k", Mode: ModeBackup, BackupPolicy: PolicyMirror, SnapshotOnly: true}
	m := newTestPeer(t, newFaultyCloud(t), [32]byte{1}, "a", nil, []FolderConfig{fc})
	rep, err := m.SyncOnce(context.Background(), SyncOptions{})
	if err != nil {
		t.Fatal(err)
	}
	long := strings.Repeat("x", 1000)
	id := snapshotOf(t, m, rep.Folders[0].SnapshotID, map[string]string{
		"1": "Makefile", "2": "makefile", "3": "caf\u00e9", "4": "cafe\u0301", "5": long,
		"d1": "Src", "d1/x": "Src/x", "d2": "src", "d2/x": "src/X", "d3": long + "d", "d3/y": long + "d/y",
	})
	out := t.TempDir()
	for range 2 { // once more over what is there
		rst, err := m.RestoreBackupSnapshot(context.Background(), id, out)
		if err == nil || rst == nil || len(rst.Failed) != 2 {
			t.Fatalf("%v, %+v", err, rst)
		}
		got := map[string]int{}
		for path, kind := range treeSnapshot(t, out) {
			if !strings.HasPrefix(kind, "D") {
				got[mustReadFile(t, filepath.Join(out, path))]++
			}
		}
		if len(got) != 6 {
			t.Fatalf("only %v were restored: %v", got, treeSnapshot(t, out))
		}
	}
}

func TestRestoreNames(t *testing.T) {
	ents := func(paths ...string) (out []hsync.BackupEntry) {
		for _, p := range paths {
			kind := meta.KindFile
			if name, ok := strings.CutSuffix(p, "/"); ok {
				p, kind = name, meta.KindDir
			}
			out = append(out, hsync.BackupEntry{RelPath: p, Kind: kind})
		}
		return out
	}
	in := ents("Dir/", "Dir/a", "dir/", "dir/A", "dir/b", "dir/c:d/", "dir/c:d/e?", "x", "X/", "X/file", `..\..\up`, "nul", "plain")
	for _, tc := range []struct{ windows, insensitive bool }{{false, false}, {false, true}, {true, true}} {
		local, renamed, err := restoreNames(in, tc.windows, tc.insensitive)
		if err != nil {
			t.Fatal(err)
		}
		seen := map[string]string{}
		for from, to := range local {
			key := to
			if tc.insensitive {
				key = strings.ToLower(to)
			}
			if was, ok := seen[key]; ok && !(strings.EqualFold(was, "dir") && strings.EqualFold(from, "dir")) {
				t.Errorf("%+v: %q and %q both become %q", tc, was, from, to)
			}
			seen[key] = from
			if tc.windows && strings.ContainsAny(to, `\:?`) {
				t.Errorf("%q", to)
			}
			if dir := parentRel(from); dir != "" && parentRel(to) != local[dir] {
				t.Errorf("%+v: %q is in %q, but its directory is %q", tc, from, to, local[dir])
			}
		}
		if local["plain"] != "plain" || !tc.windows && !tc.insensitive && len(renamed) > 0 {
			t.Errorf("%+v: %v", tc, renamed)
		}
	}
	for _, bad := range []string{"../up", "a/../../up", "/abs", "a//b", "", ".", "a\x00b"} {
		if _, _, err := restoreNames(ents(bad), true, true); err == nil {
			t.Errorf("%q was accepted", bad)
		}
	}
}

// Directories get their permissions back, once everything is in them, and once more if they are there.
func TestRestoreDirectoryPermissions(t *testing.T) {
	needsPermissions(t)
	src := t.TempDir()
	write(t, src, "fixed/deep/file", "x")
	write(t, src, "private/file", "x")
	chmod(t, 0o555, src, "fixed/deep")
	chmod(t, 0o555, src, "fixed")
	chmod(t, 0o700, src, "private")
	for _, only := range []bool{false, true} {
		fc := FolderConfig{ID: "k", LocalDir: src, RemotePrefix: "/k", Mode: ModeBackup, BackupPolicy: PolicyMirror, SnapshotOnly: only, AutoSnapshot: true}
		m := newTestPeer(t, newFaultyCloud(t), [32]byte{1}, "a", nil, []FolderConfig{fc})
		rep, err := m.SyncOnce(context.Background(), SyncOptions{})
		if err != nil {
			t.Fatal(err)
		}
		out := t.TempDir()
		t.Cleanup(func() {
			_ = os.Chmod(filepath.Join(out, "fixed"), 0o755)
			_ = os.Chmod(filepath.Join(out, "fixed/deep"), 0o755)
		})
		for range 2 {
			if _, err := m.RestoreBackupSnapshot(context.Background(), rep.Folders[0].SnapshotID, out); err != nil {
				t.Fatal(err)
			}
			for name, want := range map[string]os.FileMode{"fixed": 0o555, "fixed/deep": 0o555, "private": 0o700} {
				fi, err := os.Stat(filepath.Join(out, name))
				if err != nil {
					t.Fatal(err)
				}
				if fi.Mode().Perm() != want {
					t.Errorf("%s: %v", name, fi.Mode())
				}
			}
		}
	}
}
