package dirsync

import (
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/durable"
)

func listing(t *testing.T, root string) []string {
	t.Helper()
	return slices.Sorted(maps.Keys(treeSnapshot(t, root)))
}

// What is deleted on one machine stays deleted, even if another one has files in it that are not synced.
func TestDeletedDirectoriesWithExcludedFilesStayDeleted(t *testing.T) {
	cloud := newFaultyCloud(t)
	a, b := t.TempDir(), t.TempDir()
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
	write(t, a, rulesFileName, "*.secret\nnode_modules\n")
	for _, name := range []string{"seen/deep/one", "project/src/two", "project/three", "four"} {
		write(t, a, name, name)
	}
	syncOK(t, ma, mb)
	write(t, b, "seen/.DS_Store", "how it looked")
	write(t, b, "seen/deep/Thumbs.db", "pictures")
	write(t, b, "project/src/key.secret", "mine")
	write(t, b, "project/node_modules/lib/index.js", "a lot")
	syncOK(t, mb, ma)
	for _, dir := range []string{"seen", "project"} {
		if err := os.RemoveAll(filepath.Join(a, dir)); err != nil {
			t.Fatal(err)
		}
	}
	syncOK(t, ma, mb, ma, mb, ma)
	if got := listing(t, a); !slices.Equal(got, []string{rulesFileName, "four"}) {
		t.Fatalf("a has %v", got)
	}
	want := []string{rulesFileName, "four", "project", "project/node_modules", "project/node_modules/lib", "project/node_modules/lib/index.js", "project/src", "project/src/key.secret"}
	if got := listing(t, b); !slices.Equal(got, want) {
		t.Fatalf("b has %v", got)
	}

	// It is synced again as soon as there is something else in it.
	write(t, b, "project/src/new", "new")
	syncOK(t, mb, ma)
	if got := listing(t, a); !slices.Equal(got, []string{rulesFileName, "four", "project", "project/src", "project/src/new"}) {
		t.Fatalf("a has %v", got)
	}

	// So is a new directory with nothing but what the file manager has put there.
	write(t, b, "empty/.DS_Store", "how it looks")
	syncOK(t, mb, ma)
	if _, err := os.Stat(filepath.Join(a, "empty")); err != nil {
		t.Fatal(err)
	}
}

// Something else can arrive where such a directory was.
func TestExcludedFilesMakeWay(t *testing.T) {
	cloud := newFaultyCloud(t)
	a, b := t.TempDir(), t.TempDir()
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
	write(t, a, rulesFileName, "*.secret\n")
	for _, name := range []string{"file/x", "moved/x", "made/x", "source/y"} {
		write(t, a, name, name)
	}
	syncOK(t, ma, mb)
	for _, dir := range []string{"file", "moved", "made"} {
		write(t, b, dir+"/key.secret", "key of "+dir)
		if err := os.RemoveAll(filepath.Join(a, dir)); err != nil {
			t.Fatal(err)
		}
	}
	write(t, a, "file", "a file now")
	write(t, a, "made/new", "new")
	if err := os.Rename(filepath.Join(a, "source"), filepath.Join(a, "moved")); err != nil {
		t.Fatal(err)
	}
	syncOK(t, ma, mb, ma, mb)
	if got, want := listing(t, a), []string{rulesFileName, "file", "made", "made/new", "moved", "moved/y"}; !slices.Equal(got, want) {
		t.Fatalf("a has %v", got)
	}
	if got := mustReadFile(t, filepath.Join(b, "file")); got != "a file now" {
		t.Fatalf("got %q", got)
	}
	for path, want := range map[string]string{
		"file (excluded files)/key.secret": "key of file", "moved/key.secret": "key of moved", "made/key.secret": "key of made",
		"moved/y": "source/y", "made/new": "new",
	} {
		if got := mustReadFile(t, filepath.Join(b, path)); got != want {
			t.Errorf("%s: %q", path, got)
		}
	}
}

// The copies of a conflict stay what they are when somebody deletes or moves the file they are copies of,
// and when he changes their permissions.
func TestConflictCopiesStayWithoutTheirFile(t *testing.T) {
	cloud := newFaultyCloud(t)
	a, b := t.TempDir(), t.TempDir()
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
	versions := []string{"deleted", "moved", "replaced", "both", "mode.txt"}
	write(t, a, "keep/x", "x")
	for _, name := range versions {
		write(t, a, name, "old")
	}
	syncOK(t, ma, mb)
	for _, name := range versions {
		write(t, a, name, name+" of a")
		write(t, b, name, name+" of b")
	}
	for _, name := range []string{"new", "dir"} { // two files, or a directory and a file
		write(t, a, name, name+" of a")
	}
	write(t, a, "dir2/below", "dir2 of a")
	write(t, b, "new", "new of b")
	write(t, b, "dir/below", "dir of b")
	write(t, b, "dir2", "dir2 of b")
	syncOK(t, ma, mb, ma, mb)
	conflicts, err := ma.Conflicts("")
	if err != nil || len(conflicts) != len(versions)+3 {
		t.Fatalf("%v %v", conflicts, err)
	}

	before := treeSnapshot(t, a)
	remove := func(name string) {
		if err := os.RemoveAll(filepath.Join(a, name)); err != nil {
			t.Fatal(err)
		}
	}
	remove("deleted")
	remove("replaced")
	write(t, a, "replaced/below", "new")
	remove("new")
	remove("dir")
	if got := mustReadFile(t, filepath.Join(a, "dir2")); got != "dir2 of b" { // so the copy is a directory
		t.Fatalf("%q", got)
	}
	remove("dir2")
	if err := os.Rename(filepath.Join(a, "moved"), filepath.Join(a, "keep/moved")); err != nil {
		t.Fatal(err)
	}
	for name := range before {
		if strings.HasPrefix(name, "both") {
			remove(name)
		}
		if runtime.GOOS != "windows" && strings.HasPrefix(name, "mode (") {
			if err := os.Chmod(filepath.Join(a, name), 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	want := treeSnapshot(t, a) // exactly that everywhere
	syncOK(t, ma, mb, ma, mb)
	for _, dir := range []string{a, b} {
		if got := treeSnapshot(t, dir); !maps.Equal(got, want) {
			t.Errorf("%v\nwant\n%v", got, want)
		}
		for name := range want {
			fi, err := os.Stat(filepath.Join(dir, name))
			if err != nil {
				t.Fatal(err)
			}
			if runtime.GOOS != "windows" && !fi.IsDir() && (fi.Mode().Perm() == 0o600) != strings.HasPrefix(name, "mode (") {
				t.Errorf("%s: %v", name, fi.Mode())
			}
		}
	}
	open := 0
	if runtime.GOOS == "windows" { // nobody has changed the permissions there
		open = 1
	}
	if conflicts, err := mb.Conflicts(""); err != nil || len(conflicts) != open {
		t.Errorf("%v %v", conflicts, err)
	}
}

// A file is deleted here while a version of it from another machine is known but not on this disk yet.
func TestDeletingAFileKeepsAnUnseenVersion(t *testing.T) {
	cloud := newFaultyCloud(t)
	a, b := t.TempDir(), t.TempDir()
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
	write(t, a, "file", "old")
	syncOK(t, ma, mb)
	write(t, a, "file", "version of a")
	syncOK(t, ma)
	time.Sleep(5 * time.Millisecond)
	write(t, b, "file", "version of b")
	fail := func(string, int64, int64) error { return errOffline }
	cloud.onGet.Store(&fail)
	if _, err := mb.SyncOnce(context.Background(), SyncOptions{}); err == nil {
		t.Fatal("it could not have got the version of a")
	}
	cloud.onGet.Store(nil)
	if err := os.Remove(filepath.Join(b, "file")); err != nil {
		t.Fatal(err)
	}
	syncOK(t, mb, ma, mb, ma)
	for _, dir := range []string{a, b} {
		if got := mustReadFile(t, filepath.Join(dir, "file")); got != "version of a" {
			t.Fatalf("%q", got)
		}
	}
}

// On a disk that ignores case, a directory whose name has changed only in case still answers to the old one.
func TestBackupAfterACaseOnlyRename(t *testing.T) {
	for _, only := range []bool{true, false} {
		cloud := newFaultyCloud(t)
		dir := t.TempDir()
		fc := FolderConfig{ID: "k", LocalDir: dir, RemotePrefix: "/k", Mode: ModeBackup, BackupPolicy: PolicyMirror, SnapshotOnly: only, AutoSnapshot: true}
		m := newTestPeer(t, cloud, [32]byte{1}, "a", nil, []FolderConfig{fc})
		write(t, dir, "Pictures/a b/one", "1")
		write(t, dir, "Pictures/two", "2")
		syncOK(t, m)
		if err := os.Rename(filepath.Join(dir, "Pictures"), filepath.Join(dir, "pictures")); err != nil {
			t.Fatal(err)
		}
		rep, err := m.SyncOnce(context.Background(), SyncOptions{})
		if err != nil {
			t.Fatal(err)
		}
		to := t.TempDir()
		if _, err := m.RestoreBackupSnapshot(context.Background(), rep.Folders[0].SnapshotID, to); err != nil {
			t.Fatal(err)
		}
		if got := listing(t, to); !slices.Equal(got, []string{"pictures", "pictures/a b", "pictures/a b/one", "pictures/two"}) {
			t.Fatalf("snapshot only %v: %v", only, got)
		}
	}
}

// On a disk that ignores case, an excluded file can be in the way of one that is not.
func TestExcludedFileWithTheSameName(t *testing.T) {
	cloud := newFaultyCloud(t)
	a, b := t.TempDir(), t.TempDir()
	write(t, b, "probe", "")
	if _, err := os.Stat(filepath.Join(b, "PROBE")); err != nil {
		t.Skip("this disk does not ignore case")
	}
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
	write(t, a, rulesFileName, "*.log\n")
	syncOK(t, ma, mb)
	write(t, b, "x.log", "not synced")
	write(t, a, "X.LOG", "synced")
	write(t, a, "other", "synced")
	syncOK(t, ma)
	for range 2 {
		rep, err := mb.SyncOnce(context.Background(), SyncOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if m := rep.Folders[0].Missed; len(m) != 1 || m[0].Path != "X.LOG" || !strings.Contains(m[0].Reason, `"x.log"`) {
			t.Fatalf("missed %v", m)
		}
	}
	if got := mustReadFile(t, filepath.Join(b, "other")); got != "synced" {
		t.Fatalf("got %q", got)
	}
	if err := os.Remove(filepath.Join(b, "x.log")); err != nil {
		t.Fatal(err)
	}
	syncOK(t, mb)
	if got := mustReadFile(t, filepath.Join(b, "X.LOG")); got != "synced" {
		t.Fatalf("got %q", got)
	}
}

// The directory with the copies can move at the same time as the file.
func TestConflictCopiesStayInDirectoriesThatMove(t *testing.T) {
	for _, op := range []string{"nothing", "deleted", "moved out", "moved out, directory deleted", "moved up"} {
		for _, dir := range []string{"D", "keep/e"} { // where the directory goes
			t.Run(op+", "+dir, func(t *testing.T) {
				cloud := newFaultyCloud(t)
				a, b := t.TempDir(), t.TempDir()
				ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
				mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
				write(t, a, "keep/x", "x")
				write(t, a, "d/sub/edited", "old")
				syncOK(t, ma, mb)
				write(t, a, "d/sub/edited", "edited by a")
				write(t, b, "d/sub/edited", "edited by b")
				write(t, a, "d/sub/new", "new of a")
				write(t, b, "d/sub/new", "new of b")
				write(t, a, "d/sub/dir", "a file") // is the copy
				write(t, b, "d/sub/dir/below", "in a directory")
				syncOK(t, ma, mb, ma, mb)
				conflicts, err := ma.Conflicts("")
				if err != nil || len(conflicts) != 3 {
					t.Fatalf("%v %v", conflicts, err)
				}

				rename := func(from, to string) {
					t.Helper()
					if err := os.Rename(filepath.Join(a, from), filepath.Join(a, to)); err != nil {
						t.Fatal(err)
					}
				}
				for _, name := range []string{"edited", "new", "dir"} {
					switch op {
					case "nothing":
					case "deleted":
						if err := os.RemoveAll(filepath.Join(a, "d/sub", name)); err != nil {
							t.Fatal(err)
						}
					case "moved up":
						rename("d/sub/"+name, "d/"+name)
					default:
						rename("d/sub/"+name, "keep/"+name)
					}
				}
				if op == "moved out, directory deleted" {
					rename("d/sub", dir+"2") // d itself goes
					if err := os.RemoveAll(filepath.Join(a, "d")); err != nil {
						t.Fatal(err)
					}
				} else {
					rename("d", dir)
				}
				want := treeSnapshot(t, a)
				syncOK(t, ma, mb, ma, mb)
				for _, dir := range []string{a, b} {
					if got := treeSnapshot(t, dir); !maps.Equal(got, want) {
						t.Errorf("%v\nwant\n%v", got, want)
					}
				}
			})
		}
	}
}

// Another file can have the name that a copy would get, which then has a number in it. It keeps that name
// when the other file goes.
func TestNumberedConflictCopiesKeepTheirNames(t *testing.T) {
	cloud := newFaultyCloud(t)
	a, b, c := t.TempDir(), t.TempDir(), t.TempDir()
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
	mc := newTestPeer(t, cloud, [32]byte{1}, "c", nil, bidi(c))
	write(t, a, "edited.txt", "old")
	syncOK(t, ma, mb, mc)
	for _, dir := range []string{a, b} {
		write(t, dir, "edited.txt", "edited in "+dir)
		write(t, dir, "new.txt", "new in "+dir)
	}
	write(t, a, "dir.d/below", "x")
	write(t, b, "dir.d", "a file")
	syncOK(t, ma, mb, ma)
	for name := range treeSnapshot(t, a) {
		if strings.Contains(name, "(conflict-") && !strings.Contains(name, "/") {
			write(t, c, name, "of c") // who has not seen them
		}
	}
	syncOK(t, mc, ma, mb, mc)
	conflicts, err := ma.Conflicts("")
	if err != nil || len(conflicts) != 3 {
		t.Fatalf("%v %v", conflicts, err)
	}
	removed := 0
	for name := range treeSnapshot(t, a) {
		if raw, err := os.ReadFile(filepath.Join(a, name)); err == nil && string(raw) == "of c" {
			removed++
			if err := os.Remove(filepath.Join(a, name)); err != nil {
				t.Fatal(err)
			}
		}
	}
	want := treeSnapshot(t, a)
	if removed != 3 {
		t.Fatalf("%v", want)
	}
	syncOK(t, ma, mb, mc, ma, mb, mc)
	for _, dir := range []string{a, b, c} {
		if got := treeSnapshot(t, dir); !maps.Equal(got, want) {
			t.Errorf("%v\nwant\n%v", got, want)
		}
	}
}

// A directory that somebody has deleted is there because of a file that was changed at the same time. It
// stays when that file goes, also if the directory has moved since the last pass.
func TestDirectoryStaysWithoutTheFileThatSavedIt(t *testing.T) {
	cloud := newFaultyCloud(t)
	a, b := t.TempDir(), t.TempDir()
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
	write(t, a, "keep", "x")
	for _, dir := range []string{"top", "gone"} {
		write(t, a, dir+"/saved/old", "old")
		write(t, a, dir+"/other", "other")
	}
	syncOK(t, ma, mb)
	for _, dir := range []string{"top/saved", "gone/saved"} {
		if err := os.RemoveAll(filepath.Join(a, dir)); err != nil {
			t.Fatal(err)
		}
		write(t, b, dir+"/new", "new")
	}
	syncOK(t, ma, mb, ma)
	if got := mustReadFile(t, filepath.Join(a, "top/saved/new")); got != "new" {
		t.Fatalf("%q", got)
	}
	for _, dir := range []string{"top", "gone"} {
		if err := os.Remove(filepath.Join(a, dir, "saved/new")); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Rename(filepath.Join(a, "top"), filepath.Join(a, "moved")); err != nil {
		t.Fatal(err)
	}
	want := treeSnapshot(t, a)
	syncOK(t, ma, mb, ma, mb)
	for _, dir := range []string{a, b} {
		if got := treeSnapshot(t, dir); !maps.Equal(got, want) {
			t.Errorf("%v\nwant\n%v", got, want)
		}
	}
}

// Nobody is told about files that the rules exclude, so a daemon has to look.
func TestDaemonLeavesDirectoriesWithExcludedFilesDeleted(t *testing.T) {
	a, b := t.TempDir(), t.TempDir()
	requireEvents(t, b)
	cloud := newFaultyCloud(t)
	write(t, a, rulesFileName, "*.secret\n")
	for i := range 6 {
		write(t, a, fmt.Sprintf("d%d/sub/file", i), "x")
	}
	startDaemon(t, cloud, "a", a, nil)
	startDaemon(t, cloud, "b", b, nil)
	waitEqual(t, "the start", a, b)
	want := []string{rulesFileName}
	for i := range 6 {
		write(t, b, fmt.Sprintf("d%d/sub/key.secret", i), "mine")
		if i%2 == 0 { // the directory changes again, without the files that are excluded
			write(t, b, fmt.Sprintf("d%d/sub/file2", i), "x")
			eventually(t, "file2", func() bool { _, err := os.Stat(filepath.Join(a, fmt.Sprintf("d%d/sub/file2", i))); return err == nil })
		}
		if err := os.RemoveAll(filepath.Join(a, fmt.Sprint("d", i))); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "the deletions", func() bool {
		left, _ := filepath.Glob(filepath.Join(b, "d*/sub/file*"))
		return len(left) == 0
	})
	write(t, b, "last", "x")
	eventually(t, "the last file", func() bool { _, err := os.Stat(filepath.Join(a, "last")); return err == nil })
	time.Sleep(300 * time.Millisecond)
	if got := listing(t, a); !slices.Equal(got, append(want, "last")) {
		t.Fatalf("a has %v", got)
	}
	if keys, _ := filepath.Glob(filepath.Join(b, "d*/sub/key.secret")); len(keys) != 6 {
		t.Fatalf("b has %v", keys)
	}
}

// A user can delete a directory in the moment in which a file arrives in it. The file goes with it.
func TestDirectoryIsDeletedWhileAFileArrives(t *testing.T) {
	cloud := newFaultyCloud(t)
	a, b := t.TempDir(), t.TempDir()
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
	write(t, a, "d/sub/file", "x")
	write(t, a, "other", "x")
	syncOK(t, ma, mb)
	write(t, b, "d/sub/file2", "x")
	write(t, b, "other2", "x")
	syncOK(t, mb)
	defer durable.OnRenamesForTest(nil)
	durable.OnRenamesForTest(func(placed []string) {
		durable.OnRenamesForTest(nil)
		if !slices.ContainsFunc(placed, func(p string) bool { return filepath.Base(p) == "file2" }) {
			t.Errorf("only %v arrive", placed)
		}
		if err := os.RemoveAll(filepath.Join(a, "d")); err != nil {
			t.Error(err)
		}
	})
	syncOK(t, ma, ma, mb, ma)
	for name, dir := range map[string]string{"a": a, "b": b} {
		if got := listing(t, dir); !slices.Equal(got, []string{"other", "other2"}) {
			t.Errorf("%s has %v", name, got)
		}
	}
}
