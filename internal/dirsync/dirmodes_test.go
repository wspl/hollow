//go:build !windows

package dirsync

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func assertMode(t *testing.T, want os.FileMode, elem ...string) {
	t.Helper()
	p := filepath.Join(elem...)
	fi, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	if got := fi.Mode().Perm(); got != want {
		t.Errorf("%s has %o, want %o", p, got, want)
	}
}

// assertQuiet checks that nobody has anything to tell the others.
func assertQuiet(t *testing.T, cloud *faultyCloud, ms ...*Manager) {
	t.Helper()
	before := len(journalNames(t, cloud))
	syncOK(t, ms...)
	syncOK(t, ms...)
	if n := len(journalNames(t, cloud)) - before; n > 0 {
		t.Errorf("%d changes that nobody made", n)
	}
}

func journalNames(t *testing.T, cloud *faultyCloud) []string {
	t.Helper()
	objs, err := cloud.ListObjects(t.Context(), "journals/")
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, o := range objs {
		out = append(out, o.Name)
	}
	return out
}

func TestDirectoryPermissionsTravel(t *testing.T) {
	needsPermissions(t)
	cloud := newFaultyCloud(t)
	a, b := openAfter(t, t.TempDir()), openAfter(t, t.TempDir())
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
	write(t, a, "shared/team/file", "x") // both get more than the umask allows
	write(t, a, "private/file", "x")
	write(t, a, "plain/file", "x")
	chmod(t, 0o777, a, "shared")
	chmod(t, 0o775, a, "shared/team")
	chmod(t, 0o700, a, "private")
	syncOK(t, ma, mb)
	assertMode(t, 0o777, b, "shared")
	assertMode(t, 0o775, b, "shared/team")
	assertMode(t, 0o700, b, "private")
	assertMode(t, 0o755, b, "plain")
	assertQuiet(t, cloud, ma, mb)

	// Nothing else has to change for them to be synced, in both directions.
	chmod(t, 0o700, a, "plain")
	syncOK(t, ma, mb)
	assertMode(t, 0o700, b, "plain")
	chmod(t, 0o750, b, "plain")
	syncOK(t, mb, ma)
	assertMode(t, 0o750, a, "plain")
	assertQuiet(t, cloud, mb, ma)

	// A directory takes them along when it moves, also when it changes places with another one.
	for _, mv := range [][2]string{{"private", "tmp"}, {"shared", "private"}, {"tmp", "shared"}, {"plain", "shared/plain"}} {
		if err := os.Rename(filepath.Join(a, mv[0]), filepath.Join(a, mv[1])); err != nil {
			t.Fatal(err)
		}
	}
	syncOK(t, ma, mb)
	assertMode(t, 0o777, b, "private")
	assertMode(t, 0o775, b, "private/team")
	assertMode(t, 0o700, b, "shared")
	assertMode(t, 0o750, b, "shared/plain")
	assertTreesEqual(t, "a", a, "b", b)

	// Both at once: one of them wins, on both.
	chmod(t, 0o711, a, "shared")
	chmod(t, 0o705, b, "shared")
	syncOK(t, ma, mb, ma, mb)
	fa, _ := os.Stat(filepath.Join(a, "shared"))
	assertMode(t, fa.Mode().Perm(), b, "shared")
	assertQuiet(t, cloud, ma, mb)
}

// A read-only directory protects its files from mistakes, not from being synced.
func TestReadOnlyDirectoriesAreSynced(t *testing.T) {
	needsPermissions(t)
	cloud := newFaultyCloud(t)
	a, b := openAfter(t, t.TempDir()), openAfter(t, t.TempDir())
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
	for _, name := range []string{"fixed/changed", "fixed/deleted", "fixed/moved", "fixed/dir/x", "fixed/deep/er/y", "other/z"} {
		write(t, a, name, "v1")
	}
	fixed := []string{"fixed/deep/er", "fixed/deep", "fixed", "other"}
	set := func(mode os.FileMode) {
		t.Helper()
		for i := range fixed {
			if mode&0o200 != 0 { // from the top when they are opened
				i = len(fixed) - 1 - i
			}
			chmod(t, mode, a, fixed[i])
		}
	}
	check := func() {
		t.Helper()
		for _, dir := range fixed {
			assertMode(t, 0o555, a, dir)
			assertMode(t, 0o555, b, dir)
		}
		assertTreesEqual(t, "a", a, "b", b)
		assertNoConflicts(t, a, b)
		assertQuiet(t, cloud, mb, ma)
	}
	set(0o555)
	syncOK(t, ma, mb)
	check()

	set(0o755)
	write(t, a, "fixed/changed", "v2")
	write(t, a, "fixed/new", "new")
	write(t, a, "fixed/deep/er/y", "v2")
	if err := os.Remove(filepath.Join(a, "fixed/deleted")); err != nil {
		t.Fatal(err)
	}
	for _, mv := range [][2]string{{"fixed/moved", "other/moved"}, {"other/z", "fixed/deep/er/z"}} {
		if err := os.Rename(filepath.Join(a, mv[0]), filepath.Join(a, mv[1])); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.RemoveAll(filepath.Join(a, "fixed/dir")); err != nil {
		t.Fatal(err)
	}
	set(0o555)
	syncOK(t, ma, mb)
	check()

	// The read-only directory itself moves into another one, and one is deleted.
	set(0o755)
	if err := os.Rename(filepath.Join(a, "fixed/deep"), filepath.Join(a, "other/deep")); err != nil {
		t.Fatal(err)
	}
	fixed = []string{"other/deep/er", "other/deep", "other"}
	set(0o555)
	if err := os.RemoveAll(filepath.Join(a, "fixed")); err != nil {
		t.Fatal(err)
	}
	syncOK(t, ma, mb)
	check()
	if _, err := os.Lstat(filepath.Join(b, "fixed")); !os.IsNotExist(err) {
		t.Errorf("fixed: %v", err)
	}
}

// Whoever closes a directory for himself does not close it for others, who could not sync it anymore.
func TestDirectoriesClosedToTheirOwnerStayOpenElsewhere(t *testing.T) {
	needsPermissions(t)
	cloud := newFaultyCloud(t)
	a, b := openAfter(t, t.TempDir()), openAfter(t, t.TempDir())
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
	write(t, a, "known/file", "x")
	syncOK(t, ma, mb)
	if err := os.Mkdir(filepath.Join(a, "new"), 0o755); err != nil {
		t.Fatal(err)
	}
	chmod(t, 0, a, "known")
	chmod(t, 0o300, a, "new")
	syncOK(t, ma, mb)
	assertMode(t, 0o755, b, "known")
	assertMode(t, 0o755, b, "new")
	assertMode(t, 0, a, "known")
	assertMode(t, 0o300, a, "new")
	if got := mustReadFile(t, filepath.Join(b, "known/file")); got != "x" {
		t.Fatalf("got %q", got)
	}
	assertQuiet(t, cloud, ma, mb)
}

// Joining a folder is not a change: what is different on both sides stays so until somebody changes it.
func TestJoinedDirectoriesKeepTheirPermissions(t *testing.T) {
	needsPermissions(t)
	cloud := newFaultyCloud(t)
	a, b := openAfter(t, t.TempDir()), openAfter(t, t.TempDir())
	write(t, a, "d/file", "x")
	write(t, b, "d/file", "x")
	chmod(t, 0o700, b, "d")
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
	syncOK(t, ma, mb, ma, mb)
	assertMode(t, 0o755, a, "d")
	assertMode(t, 0o700, b, "d")
	assertNoConflicts(t, a, b)
	assertQuiet(t, cloud, ma, mb)
	chmod(t, 0o775, a, "d")
	syncOK(t, ma, mb)
	assertMode(t, 0o775, b, "d")
}

// After that, everybody has the same: a directory that two users make at the same time, one that comes back
// where another machine still has excluded files, and one that was excluded when it changed.
func TestDirectoriesOnBothSidesGetTheSamePermissions(t *testing.T) {
	needsPermissions(t)
	cloud := newFaultyCloud(t)
	a, b := openAfter(t, t.TempDir()), openAfter(t, t.TempDir())
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
	write(t, a, rulesFileName, "*.log\n")
	write(t, a, "left/file", "x")
	syncOK(t, ma, mb)
	write(t, a, "both/a", "x")
	write(t, b, "both/b", "x")
	chmod(t, 0o700, b, "both")
	write(t, b, "left/x.log", "x")
	write(t, a, "excluded.log/x", "x")
	write(t, b, "excluded.log/x", "x")
	chmod(t, 0o775, a, "excluded.log")
	if err := os.RemoveAll(filepath.Join(a, "left")); err != nil {
		t.Fatal(err)
	}
	syncOK(t, ma, mb, ma, mb)
	write(t, a, "left/file", "back")
	chmod(t, 0o775, a, "left")
	write(t, a, rulesFileName, "")
	syncOK(t, ma, mb, ma, mb, ma)
	for _, name := range []string{"both", "left", "excluded.log"} {
		fa, _ := os.Stat(filepath.Join(a, name))
		assertMode(t, fa.Mode().Perm(), b, name)
	}
	assertMode(t, 0o775, b, "left")
	assertQuiet(t, cloud, ma, mb)
}

// Backups have the permissions of files and directories, also when nothing else has changed.
func TestBackupsOfPermissions(t *testing.T) {
	needsPermissions(t)
	eachBackupMode(t, func(t *testing.T, b *backupTest) {
		openAfter(t, b.src)
		write(t, b.src, "dir/deep/file", "x")
		write(t, b.src, "script", "x")
		write(t, b.src, "moves", "y")
		old := time.Now().Add(-time.Hour)
		if err := os.Chtimes(filepath.Join(b.src, "moves"), old, old); err != nil {
			t.Fatal(err)
		}
		b.run(t)
		chmod(t, 0o755, b.src, "moves")
		if err := os.Rename(filepath.Join(b.src, "moves"), filepath.Join(b.src, "moved")); err != nil {
			t.Fatal(err)
		}
		chmod(t, 0o755, b.src, "script")
		chmod(t, 0o700, b.src, "dir/deep")
		chmod(t, 0o555, b.src, "dir")
		rep := b.run(t)
		if rep.SnapshotID == "" {
			t.Fatal("no snapshot")
		}
		dir := openAfter(t, b.restore(t, rep.SnapshotID))
		assertMode(t, 0o755, dir, "script")
		assertMode(t, 0o755, dir, "moved")
		assertMode(t, 0o700, dir, "dir/deep")
		assertMode(t, 0o555, dir, "dir")
		if rep := b.run(t); rep.SnapshotID != "" {
			t.Fatal("a snapshot without changes")
		}
	})
}
