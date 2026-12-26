package dirsync

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/wspl/hollow/internal/store"
)

// filesIn lists what is in a folder, with the content of the files.
func filesIn(t *testing.T, dir string) []string {
	t.Helper()
	var out []string
	if err := filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err != nil || p == dir || d.Name() == FolderMarkerName || d.Name() == ".hollowignore" {
			return err
		}
		if d.Name() == stagingDirName {
			return filepath.SkipDir
		}
		rel, _ := filepath.Rel(dir, p)
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			out = append(out, rel+"/")
		} else {
			data, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			out = append(out, rel+"="+string(data))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	slices.Sort(out)
	return out
}

func TestIgnoringWhatWasSynced(t *testing.T) {
	type lab struct {
		*vaultLab
		dirs [2]string
		ms   [2]*Manager
	}
	const a, b = 0, 1
	start := map[string]string{"p/1": "one", "p/sub/2": "two", "q/3": "three", "q/p/4": "four", "top": "top"}
	setup := func(t *testing.T) *lab {
		l := &lab{vaultLab: newVaultLab(t)}
		for i := range l.dirs {
			l.dirs[i] = t.TempDir()
			l.ms[i] = l.machine(l.dirs[i], synced)
		}
		for rel, data := range start {
			mustWriteFile(t, filepath.Join(l.dirs[a], rel), []byte(data))
		}
		l.backup(l.ms[a])
		l.backup(l.ms[b])
		return l
	}
	write := func(l *lab, m int, rel, data string) {
		mustWriteFile(l.t, filepath.Join(l.dirs[m], rel), []byte(data))
	}
	remove := func(l *lab, m int, rel string) { l.must(os.RemoveAll(filepath.Join(l.dirs[m], rel))) }
	ignore := func(l *lab, m int, rules ...string) { write(l, m, ".hollowignore", strings.Join(rules, "\n")+"\n") }
	settle := func(l *lab) {
		l.t.Helper()
		for range 3 {
			l.backup(l.ms[a])
			l.backup(l.ms[b])
		}
		for _, m := range l.ms {
			rep, err := m.SyncOnce(l.ctx, SyncOptions{})
			l.must(err)
			if fr := rep.Folders[0]; rep.PushedOps+fr.RemoteApplied+fr.RemoteDeleted+fr.RemoteMoved > 0 {
				l.t.Errorf("the machines do not come to rest: %+v", rep)
			}
		}
	}
	has := func(l *lab, m int, want ...string) {
		l.t.Helper()
		got := filesIn(l.t, l.dirs[m])
		slices.Sort(want)
		if !slices.Equal(got, want) {
			l.t.Errorf("%s has\n %v, not\n %v", []string{"a", "b"}[m], got, want)
		}
	}
	all := []string{"p/", "p/1=one", "p/sub/", "p/sub/2=two", "q/", "q/3=three", "q/p/", "q/p/4=four", "top=top"}

	for name, rule := range map[string]string{"a folder": "p", "with a slash": "p/", "below it": "p/sub", "one file": "3", "a pattern": "q/*"} {
		t.Run("nothing happens to "+name, func(t *testing.T) {
			l := setup(t)
			ignore(l, a, rule)
			settle(l)
			has(l, a, all...)
			has(l, b, all...)
		})
	}

	t.Run("the rest is still synced", func(t *testing.T) {
		l := setup(t)
		ignore(l, a, "p")
		write(l, a, "p/1", "changed on a")
		write(l, a, "q/3", "new three")
		settle(l)
		write(l, b, "p/1", "changed on b")
		remove(l, b, "top")
		settle(l)
		has(l, a, "p/", "p/1=changed on a", "p/sub/", "p/sub/2=two", "q/", "q/3=new three", "q/p/", "q/p/4=four")
		has(l, b, "p/", "p/1=changed on b", "p/sub/", "p/sub/2=two", "q/", "q/3=new three", "q/p/", "q/p/4=four")
	})

	t.Run("removed after the rule was synced", func(t *testing.T) {
		l := setup(t)
		ignore(l, a, "p")
		settle(l)
		remove(l, a, "p")
		settle(l)
		has(l, a, "q/", "q/3=three", "q/p/", "q/p/4=four", "top=top")
		has(l, b, all...)
	})

	t.Run("removed together with the new rule", func(t *testing.T) {
		l := setup(t)
		ignore(l, a, "p")
		remove(l, a, "p")
		settle(l)
		has(l, a, "q/", "q/3=three", "q/p/", "q/p/4=four", "top=top")
		has(l, b, all...)
	})

	t.Run("a new rule while a scan runs", func(t *testing.T) {
		l := setup(t)
		defer func() { stepHook = nil }()
		for _, rule := range []string{"p", "p\n3"} { // the first one, and another one
			gone := filepath.Join(l.dirs[a], map[string]string{"p": "p", "p\n3": "q/3"}[rule])
			stepHook = func() {
				if _, err := os.Stat(gone); err == nil {
					ignore(l, a, rule)
					l.must(os.RemoveAll(gone))
				}
			}
			l.backup(l.ms[a])
			stepHook = nil
			settle(l)
			has(l, b, all...)
		}
		has(l, a, "q/", "q/p/", "q/p/4=four", "top=top")
	})

	t.Run("removed with the folder around it", func(t *testing.T) {
		l := setup(t)
		ignore(l, a, "p")
		settle(l)
		remove(l, a, "q")
		settle(l)
		has(l, a, "p/", "p/1=one", "p/sub/", "p/sub/2=two", "top=top")
		has(l, b, "p/", "p/1=one", "p/sub/", "p/sub/2=two", "q/", "q/p/", "q/p/4=four", "top=top")
	})

	t.Run("the folder around it is renamed", func(t *testing.T) {
		l := setup(t)
		ignore(l, a, "p")
		settle(l)
		l.must(os.Rename(filepath.Join(l.dirs[a], "q"), filepath.Join(l.dirs[a], "r")))
		settle(l)
		want := []string{"p/", "p/1=one", "p/sub/", "p/sub/2=two", "r/", "r/3=three", "r/p/", "r/p/4=four", "top=top"}
		has(l, a, want...)
		has(l, b, want...)
	})

	t.Run("the rule is taken back", func(t *testing.T) {
		l := setup(t)
		ignore(l, a, "p")
		settle(l)
		write(l, a, "p/1", "changed on a")
		write(l, a, "p/5", "new on a")
		remove(l, b, "p/sub")
		ignore(l, a)
		settle(l)
		if got, want := filesIn(t, l.dirs[a]), filesIn(t, l.dirs[b]); !slices.Equal(got, want) {
			t.Errorf("a has\n %v, b\n %v", got, want)
		}
		got := strings.Join(filesIn(t, l.dirs[a]), "\n")
		for _, want := range []string{"=one", "=changed on a", "p/5=new on a", "p/sub/2=two"} {
			if !strings.Contains(got, want) {
				t.Errorf("%s is lost:\n%s", want, got)
			}
		}
	})

	t.Run("a machine that joins later", func(t *testing.T) {
		l := setup(t)
		ignore(l, a, "p")
		settle(l)
		for name, before := range map[string]map[string]string{
			"empty":               nil,
			"with some of it":     {"p/1": "one", "q/3": "three"},
			"with something else": {"p/1": "other", "q/p/9": "nine"},
		} {
			dir := t.TempDir()
			want := []string{"q/", "q/3=three", "top=top"}
			for rel, data := range before {
				mustWriteFile(t, filepath.Join(dir, rel), []byte(data))
				if ignoredPath(&folderIgnoreMatcher{patterns: []string{"p"}}, rel) {
					want = append(want, rel+"="+data, filepath.ToSlash(filepath.Dir(rel))+"/")
				}
			}
			m := l.machine(dir, synced)
			for i := range 3 {
				rep := l.backup(m)
				if i > 0 && rep.LocalCreated+rep.LocalDeleted+rep.LocalModified+rep.RemoteApplied+rep.RemoteDeleted+rep.Conflicts > 0 {
					t.Errorf("%s: pass %d still has something to do: %+v", name, i, rep)
				}
			}
			got := filesIn(t, dir)
			slices.Sort(want)
			if !slices.Equal(got, want) {
				t.Errorf("%s: it has\n %v, not\n %v", name, got, want)
			}
		}
		settle(l)
		has(l, a, all...)
		has(l, b, all...)
	})

	t.Run("a move out of an ignored folder", func(t *testing.T) {
		l := setup(t)
		ignore(l, a, "p")
		settle(l)
		l.must(os.Rename(filepath.Join(l.dirs[a], "p/1"), filepath.Join(l.dirs[a], "one")))
		settle(l)
		has(l, a, "one=one", "p/", "p/sub/", "p/sub/2=two", "q/", "q/3=three", "q/p/", "q/p/4=four", "top=top")
		has(l, b, append(slices.Clone(all), "one=one")...)
	})

	t.Run("a move into an ignored folder", func(t *testing.T) {
		l := setup(t)
		ignore(l, a, "p")
		settle(l)
		l.must(os.Rename(filepath.Join(l.dirs[a], "top"), filepath.Join(l.dirs[a], "p/top")))
		settle(l)
		has(l, a, "p/", "p/1=one", "p/sub/", "p/sub/2=two", "p/top=top", "q/", "q/3=three", "q/p/", "q/p/4=four")
		has(l, b, slices.DeleteFunc(slices.Clone(all), func(s string) bool { return s == "top=top" })...)
	})

	// a does not know the rule yet when it moves something to a place that b excludes.
	t.Run("moved to an excluded place elsewhere", func(t *testing.T) {
		for name, tc := range map[string]struct {
			move [2]string
			own  map[string]string // what b has there
			want []string
		}{
			"a folder": {[2]string{"q", "x"}, nil,
				[]string{"p/", "p/1=one", "p/sub/", "p/sub/2=two", "top=top", "x/", "x/3=changed on b", "x/new=new on b", "x/p/", "x/p/4=four"}},
			"a file into a new folder": {[2]string{"q/3", "x/3"}, nil,
				[]string{"p/", "p/1=one", "p/sub/", "p/sub/2=two", "q/", "q/new=new on b", "q/p/", "q/p/4=four", "top=top", "x/", "x/3=changed on b"}},
			"a file into a folder that b has": {[2]string{"q/3", "x/3"}, map[string]string{"x/own": "own"},
				[]string{"p/", "p/1=one", "p/sub/", "p/sub/2=two", "q/", "q/new=new on b", "q/p/", "q/p/4=four", "top=top", "x/", "x/3=changed on b", "x/own=own"}},
			"a folder that b has": {[2]string{"q", "x"}, map[string]string{"x/own": "own"},
				[]string{"p/", "p/1=one", "p/sub/", "p/sub/2=two", "top=top", "x/", "x/3=changed on b", "x/new=new on b", "x/own=own", "x/p/", "x/p/4=four"}},
			"a file that b has": {[2]string{"q/3", "x/3"}, map[string]string{"x/3": "own"},
				[]string{"p/", "p/1=one", "p/sub/", "p/sub/2=two", "q/", "q/new=new on b", "q/p/", "q/p/4=four", "top=top", "x/", "x/3=own"}},
			"below a file that b has": {[2]string{"q/3", "x/3"}, map[string]string{"x": "own"},
				[]string{"p/", "p/1=one", "p/sub/", "p/sub/2=two", "q/", "q/new=new on b", "q/p/", "q/p/4=four", "top=top", "x=own"}},
		} {
			t.Run(name, func(t *testing.T) {
				l := setup(t)
				to := filepath.Join(l.dirs[a], tc.move[1])
				l.must(os.MkdirAll(filepath.Dir(to), 0o755))
				l.must(os.Rename(filepath.Join(l.dirs[a], tc.move[0]), to))
				l.backup(l.ms[a])
				ignore(l, b, "x")
				write(l, b, "q/3", "changed on b")
				write(l, b, "q/new", "new on b")
				for rel, data := range tc.own {
					write(l, b, rel, data)
				}
				settle(l)
				has(l, b, tc.want...)
				if tc.move[0] == "q/3" { // a has not lost anything either
					has(l, a, "p/", "p/1=one", "p/sub/", "p/sub/2=two", "q/", "q/new=new on b", "q/p/", "q/p/4=four", "top=top", "x/", "x/3=changed on b")
				}
			})
		}
	})

	t.Run("moved to a place that only one machine excludes", func(t *testing.T) {
		l := setup(t)
		l.ms[b].folders[0].ExtraIgnore = []string{"x"}
		l.must(os.Rename(filepath.Join(l.dirs[a], "q"), filepath.Join(l.dirs[a], "x")))
		settle(l)
		has(l, a, "p/", "p/1=one", "p/sub/", "p/sub/2=two", "top=top", "x/", "x/3=three", "x/p/", "x/p/4=four")
		has(l, b, "p/", "p/1=one", "p/sub/", "p/sub/2=two", "top=top")
	})

	t.Run("a rule of one machine only", func(t *testing.T) {
		l := setup(t)
		l.ms[a].folders[0].ExtraIgnore = []string{"p"}
		settle(l)
		remove(l, a, "p/1")
		write(l, b, "p/sub/2", "new two")
		remove(l, b, "q")
		settle(l)
		has(l, a, "p/", "p/sub/", "p/sub/2=two", "q/", "q/p/", "q/p/4=four", "top=top")
		has(l, b, "p/", "p/1=one", "p/sub/", "p/sub/2=new two", "top=top")
	})
}

func TestIgnoringWhatWasBackedUp(t *testing.T) {
	for name, edit := range map[string]func(*FolderConfig){
		"snapshots": func(fc *FolderConfig) {},
		"mirror":    func(fc *FolderConfig) { fc.SnapshotOnly, fc.BackupPolicy = false, PolicyMirror },
	} {
		t.Run(name, func(t *testing.T) {
			l := newVaultLab(t)
			dir := t.TempDir()
			for _, rel := range []string{"p/1", "p/sub/2", "q/3"} {
				mustWriteFile(t, filepath.Join(dir, rel), []byte(rel))
			}
			m := l.machine(dir, edit)
			first := l.backup(m).SnapshotID
			mustWriteFile(t, filepath.Join(dir, ".hollowignore"), []byte("p\n"))
			mustWriteFile(t, filepath.Join(dir, "q/3"), []byte("new"))
			mustWriteFile(t, filepath.Join(dir, "p/1"), []byte("newer than the backup"))
			second := l.backup(m).SnapshotID
			l.backup(m)
			for _, check := range []struct {
				snapshot string
				want     []string
			}{
				{first, []string{"p/", "p/1=p/1", "p/sub/", "p/sub/2=p/sub/2", "q/", "q/3=q/3"}},
				{second, []string{"q/", "q/3=new"}},
			} {
				dst := t.TempDir()
				if _, err := l.machine(t.TempDir()).RestoreBackupSnapshot(l.ctx, check.snapshot, dst); err != nil {
					t.Fatal(err)
				}
				if got := filesIn(t, dst); !slices.Equal(got, check.want) {
					t.Errorf("the backup has\n %v, not\n %v", got, check.want)
				}
			}
		})
	}
}

func TestIgnoringWhatDaemonsHaveSynced(t *testing.T) {
	cloud, err := store.NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	a, b := t.TempDir(), t.TempDir()
	for _, rel := range []string{"p/1", "p/sub/2", "q/3"} {
		mustWriteFile(t, filepath.Join(a, rel), []byte(rel))
	}
	startDaemon(t, cloud, "dev-a", a, nil)
	startDaemon(t, cloud, "dev-b", b, nil)
	arrives := func(dir, rel, want string) {
		t.Helper()
		eventually(t, rel+" arrives", func() bool {
			got, err := os.ReadFile(filepath.Join(dir, rel))
			return err == nil && string(got) == want
		})
	}
	arrives(b, "p/sub/2", "p/sub/2")
	arrives(b, "q/3", "q/3")

	mustWriteFile(t, filepath.Join(a, ".hollowignore"), []byte("p\n"))
	arrives(b, ".hollowignore", "p\n")
	if err := os.RemoveAll(filepath.Join(a, "p")); err != nil {
		t.Fatal(err)
	}
	mustWriteFile(t, filepath.Join(a, "q/4"), []byte("later"))
	arrives(b, "q/4", "later")
	mustWriteFile(t, filepath.Join(b, "q/5"), []byte("back"))
	arrives(a, "q/5", "back")
	if got, want := filesIn(t, b), []string{"p/", "p/1=p/1", "p/sub/", "p/sub/2=p/sub/2", "q/", "q/3=q/3", "q/4=later", "q/5=back"}; !slices.Equal(got, want) {
		t.Errorf("b has\n %v, not\n %v", got, want)
	}
	if got, want := filesIn(t, a), []string{"q/", "q/3=q/3", "q/4=later", "q/5=back"}; !slices.Equal(got, want) {
		t.Errorf("a has\n %v, not\n %v", got, want)
	}

	// Without the rule, the folder comes back.
	mustWriteFile(t, filepath.Join(a, ".hollowignore"), nil)
	arrives(a, "p/sub/2", "p/sub/2")
}
