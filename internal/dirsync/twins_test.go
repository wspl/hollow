package dirsync

import (
	"context"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

// twinLab is two or three machines that have synced a file before. None of them asks for news before it
// looks at its own files anymore, so they do not know what the others are just making.
type twinLab struct {
	t        *testing.T
	dirs     []string
	machines []*Manager
}

func newTwinLab(t *testing.T, n int) *twinLab {
	cloud := newFaultyCloud(t)
	l := &twinLab{t: t}
	for i := range n {
		dir := t.TempDir()
		l.dirs = append(l.dirs, dir)
		l.machines = append(l.machines, newTestPeer(t, cloud, [32]byte{1}, string(rune('a'+i)), nil, bidi(dir)))
	}
	write(t, l.dirs[0], "start", "start")
	l.sync()
	return l
}

// files returns the contents of all files, or what links lead to, except for the first one.
func (l *twinLab) files(dir string) map[string]string {
	l.t.Helper()
	out := make(map[string]string)
	for name, what := range treeSnapshot(l.t, dir) {
		if strings.HasPrefix(what, "F:") {
			out[name] = mustReadFile(l.t, filepath.Join(dir, name))
		} else if what != "D" {
			out[name] = what
		}
	}
	delete(out, "start")
	return out
}

func (l *twinLab) sync() {
	l.t.Helper()
	for range 3 {
		syncOK(l.t, l.machines...)
	}
}

func (l *twinLab) each(do func(dir string)) {
	for _, dir := range l.dirs {
		do(dir)
	}
}

// is checks that all machines have exactly these files, and that nobody knows of a conflict.
func (l *twinLab) is(want map[string]string) {
	l.t.Helper()
	for i, dir := range l.dirs {
		if got := l.files(dir); !maps.Equal(got, want) {
			l.t.Errorf("machine %d has %q, want %q", i, got, want)
		}
		if c, err := l.machines[i].Conflicts(""); err != nil || len(c) > 0 {
			l.t.Errorf("machine %d: conflicts %+v, %v", i, c, err)
		}
	}
	if l.t.Failed() {
		l.t.FailNow()
	}
}

// Machines that make the same file at the same time have one file, not a conflict. It behaves like any other
// from then on, whichever machine changes it.
func TestTheSameFileOnSeveralMachines(t *testing.T) {
	l := newTwinLab(t, 3)
	want := map[string]string{"key": "shader", "empty": "", "new/dir/key": "in a new directory", "edited": "old", "deleted": "old", "moved": "old", "mode": "old", "replaced": "old"}
	age := time.Hour
	l.each(func(dir string) {
		for name, content := range want {
			write(t, dir, name, content)
			at := time.Now().Add(-age)
			if err := os.Chtimes(filepath.Join(dir, name), at, at); err != nil {
				t.Fatal(err)
			}
		}
		age += time.Hour
	})
	l.sync()
	l.is(want)

	// Each time another machine, so that it is not always the one whose file they have agreed on.
	for i, name := range []string{"edited", "key", "empty"} {
		write(t, l.dirs[i], name, name+" again")
		want[name] = name + " again"
	}
	for i, name := range []string{"deleted", "new/dir/key"} {
		if err := os.Remove(filepath.Join(l.dirs[i], name)); err != nil {
			t.Fatal(err)
		}
		delete(want, name)
	}
	if err := os.Rename(filepath.Join(l.dirs[1], "moved"), filepath.Join(l.dirs[1], "new/moved")); err != nil {
		t.Fatal(err)
	}
	delete(want, "moved")
	want["new/moved"] = "old"
	write(t, l.dirs[2], "replacement", "new")
	if err := os.Rename(filepath.Join(l.dirs[2], "replacement"), filepath.Join(l.dirs[2], "replaced")); err != nil {
		t.Fatal(err)
	}
	want["replaced"] = "new"
	if err := os.Chmod(filepath.Join(l.dirs[0], "mode"), 0o600); err != nil {
		t.Fatal(err)
	}
	l.sync()
	l.is(want)
	if runtime.GOOS != "windows" {
		for i, dir := range l.dirs {
			if fi, err := os.Stat(filepath.Join(dir, "mode")); err != nil || fi.Mode().Perm() != 0o600 {
				t.Errorf("machine %d: %v %v", i, fi.Mode(), err)
			}
		}
	}

	// A file with one of the old names is a new file.
	write(t, l.dirs[0], "deleted", "new")
	want["deleted"] = "new"
	l.sync()
	l.is(want)
}

func TestTheSameLinkOnSeveralMachines(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("links need a privilege there")
	}
	l := newTwinLab(t, 2)
	l.each(func(dir string) {
		if err := os.Symlink("target", filepath.Join(dir, "link")); err != nil {
			t.Fatal(err)
		}
	})
	l.sync()
	link := filepath.Join(l.dirs[1], "link")
	if err := os.Remove(link); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("other", link); err != nil {
		t.Fatal(err)
	}
	l.sync()
	l.is(map[string]string{"link": "L:other"})
}

// Of three versions, two are the same: there is one copy, and it is not one of those.
func TestTheSameFileAndAnotherOne(t *testing.T) {
	l := newTwinLab(t, 3)
	for i, content := range []string{"same", "other", "same"} {
		write(t, l.dirs[i], "file.txt", content)
	}
	l.sync()
	l.each(func(dir string) {
		if got := slices.Sorted(maps.Values(l.files(dir))); !slices.Equal(got, []string{"other", "same"}) {
			t.Errorf("%q", l.files(dir))
		}
	})
}

// A copy goes away by itself when its content is that of the file: this is also what happens to the copies
// that older versions have made of files that are the same.
func TestCopiesWithNothingOfTheirOwnGoAway(t *testing.T) {
	l := newTwinLab(t, 2)
	l.each(func(dir string) {
		for _, name := range []string{"file.txt", "kept.txt", "edited.txt"} {
			write(t, dir, name, name+" of "+dir)
		}
	})
	l.sync()
	copyOf := func(name string) (found string) {
		stem := strings.TrimSuffix(name, ".txt")
		err := filepath.WalkDir(l.dirs[0], func(p string, d fs.DirEntry, err error) error {
			if strings.HasPrefix(d.Name(), stem+" (conflict-") {
				found = d.Name()
			}
			return err
		})
		if err != nil || found == "" {
			t.Fatalf("no copy of %s: %v", name, err)
		}
		return found
	}
	want := l.files(l.dirs[0])
	name := copyOf("file.txt")
	write(t, l.dirs[0], name, want["file.txt"])
	delete(want, name)
	l.sync()
	l.each(func(dir string) {
		if got := l.files(dir); !maps.Equal(got, want) {
			t.Fatalf("%q\nwant\n%q", got, want)
		}
	})

	// They have become the same on one machine; on the other, where both are still there, somebody changes
	// the copy, or keeps it and deletes the file.
	edited, kept := copyOf("edited.txt"), copyOf("kept.txt")
	write(t, l.dirs[0], edited, want["edited.txt"])
	write(t, l.dirs[0], kept, want["kept.txt"])
	syncOK(t, l.machines[0])
	write(t, l.dirs[1], edited, "edited here")
	if err := os.Remove(filepath.Join(l.dirs[1], "kept.txt")); err != nil {
		t.Fatal(err)
	}
	l.sync()
	l.each(func(dir string) {
		got := l.files(dir)
		if got["edited.txt"] != want["edited.txt"] || !slices.Contains(slices.Collect(maps.Values(got)), "edited here") ||
			got[kept] != want["kept.txt"] || got["kept.txt"] != "" {
			t.Errorf("%q", got)
		}
	})
}

// A folder that has nothing in it anymore is still one that is synced: directories that come next get the
// permissions that they have elsewhere.
func TestDirectoryInAFolderThatWasEmptied(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("no permissions there")
	}
	l := newTwinLab(t, 2)
	if err := os.Remove(filepath.Join(l.dirs[0], "start")); err != nil {
		t.Fatal(err)
	}
	l.sync()
	for i, mode := range []os.FileMode{0o755, 0o700} {
		dir := filepath.Join(l.dirs[i], "dir")
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(dir, mode); err != nil {
			t.Fatal(err)
		}
		syncOK(t, l.machines[i])
		if i == 0 { // the other one hears of it before it looks at its own directory
			if _, err := l.machines[1].Engine().PullNow(context.Background()); err != nil {
				t.Fatal(err)
			}
		}
	}
	l.sync()
	var modes []os.FileMode
	l.each(func(dir string) {
		fi, err := os.Stat(filepath.Join(dir, "dir"))
		if err != nil {
			t.Fatal(err)
		}
		modes = append(modes, fi.Mode().Perm())
	})
	if modes[0] != modes[1] {
		t.Errorf("%v", modes)
	}
}

// Two machines have made the same change. Whoever goes on from there leaves nothing behind.
func TestTheSameEditOnSeveralMachines(t *testing.T) {
	l := newTwinLab(t, 3)
	write(t, l.dirs[0], "file", "old")
	l.sync()
	l.each(func(dir string) { write(t, dir, "file", "the same edit") })
	l.sync()
	l.is(map[string]string{"file": "the same edit"})
	for i := range l.dirs {
		content := "edit " + string(rune('0'+i))
		write(t, l.dirs[i], "file", content)
		l.sync()
		l.is(map[string]string{"file": content})
	}
}
