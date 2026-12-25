package dirsync

import (
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// foldersIn returns synced folders below root that share one data directory and vault.
func foldersIn(t *testing.T, root string, ids ...string) []FolderConfig {
	t.Helper()
	var out []FolderConfig
	for _, id := range ids {
		dir := filepath.Join(root, id)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		out = append(out, FolderConfig{ID: id, LocalDir: dir, RemotePrefix: "/" + id, Mode: ModeBidirectional})
	}
	return out
}

// passOver runs a pass of the daemon that scans only the given folders.
func passOver(t *testing.T, m *Manager, ids ...string) {
	t.Helper()
	plan := &passPlan{scan: map[string]bool{}}
	for _, id := range ids {
		plan.scan[id] = true
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, _, err := m.syncPassLocked(context.Background(), SyncOptions{plan: plan}); err != nil {
		t.Fatal(err)
	}
}

// A change in one folder brings every folder in line with the vault, also those that the pass did not
// scan. What has just been deleted or renamed there must not be taken for something that is missing.
func TestChangeInOneFolderKeepsDeletionsInOthers(t *testing.T) {
	cloud := newFaultyCloud(t)
	rootA, rootB := t.TempDir(), t.TempDir()
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, foldersIn(t, rootA, "big", "small"))
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, foldersIn(t, rootB, "big", "small"))
	big := filepath.Join(rootA, "big")
	for i := range 40 {
		write(t, big, fmt.Sprintf("tree/%d/%d", i%4, i), fmt.Sprint("content ", i))
	}
	write(t, big, "single", "deleted alone")
	write(t, big, "old name", "renamed")
	write(t, big, "old dir/file", "in a renamed directory")
	write(t, big, "stays", "v1")
	links := runtime.GOOS != "windows"
	if links {
		if err := os.Symlink("stays", filepath.Join(big, "link")); err != nil {
			t.Fatal(err)
		}
	}
	syncOK(t, ma, mb)

	for _, name := range []string{"tree", "single", "link"} {
		if err := os.RemoveAll(filepath.Join(big, name)); err != nil {
			t.Fatal(err)
		}
	}
	for from, to := range map[string]string{"old name": "new name", "old dir": "new dir"} {
		if err := os.Rename(filepath.Join(big, from), filepath.Join(big, to)); err != nil {
			t.Fatal(err)
		}
	}
	want := treeSnapshot(t, big)
	gets := cloud.packGets.Load()
	for i := range 3 {
		write(t, filepath.Join(rootA, "small"), "note", fmt.Sprint("change ", i))
		passOver(t, ma, "small")
		if got := treeSnapshot(t, big); !maps.Equal(got, want) {
			t.Fatalf("a pass over another folder changed this one\nwant %v\ngot  %v", want, got)
		}
	}
	if n := cloud.packGets.Load() - gets; n > 0 {
		t.Fatalf("downloaded %d ranges although nothing is missing", n)
	}
	passOver(t, ma, "big")
	syncOK(t, mb, ma)
	assertTreesEqual(t, "a", rootA, "b", rootB)
	if got := treeSnapshot(t, big); !maps.Equal(got, want) {
		t.Fatalf("want %v, got %v", want, got)
	}
}

// The folder that was not scanned also gets news from other machines. An edit there outlives a deletion
// here, and the rest of the deletion stands.
func TestNewsForAFolderThatWasNotScanned(t *testing.T) {
	cloud := newFaultyCloud(t)
	rootA, rootB := t.TempDir(), t.TempDir()
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, foldersIn(t, rootA, "big", "small"))
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, foldersIn(t, rootB, "big", "small"))
	big, bigB := filepath.Join(rootA, "big"), filepath.Join(rootB, "big")
	for _, name := range []string{"dir/edited", "dir/untouched", "dir/renamed", "local edit", "gone there"} {
		write(t, big, name, "v1 of "+name)
	}
	syncOK(t, ma, mb)

	write(t, bigB, "dir/edited", "v2, important")
	write(t, bigB, "dir/new", "new on b")
	if err := os.Rename(filepath.Join(bigB, "dir/renamed"), filepath.Join(bigB, "moved by b")); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"local edit", "gone there"} {
		if err := os.Remove(filepath.Join(bigB, name)); err != nil {
			t.Fatal(err)
		}
	}
	syncOK(t, mb)
	if err := os.RemoveAll(filepath.Join(big, "dir")); err != nil {
		t.Fatal(err)
	}
	write(t, big, "local edit", "edited here, longer")
	write(t, filepath.Join(rootA, "small"), "note", "a change")
	passOver(t, ma, "small") // it pulls because it has something to push
	syncOK(t, ma, mb, ma)

	assertTreesEqual(t, "a", rootA, "b", rootB)
	assertNoConflicts(t, rootA)
	for name, content := range map[string]string{
		"dir/edited": "v2, important", "dir/new": "new on b", "moved by b": "v1 of dir/renamed", "local edit": "edited here, longer",
	} {
		if got := mustReadFile(t, filepath.Join(big, name)); got != content {
			t.Errorf("%s: want %q, got %q", name, content, got)
		}
	}
	for _, name := range []string{"dir/untouched", "dir/renamed", "gone there"} {
		if _, err := os.Lstat(filepath.Join(big, name)); !os.IsNotExist(err) {
			t.Errorf("%s came back", name)
		}
	}
}

// Daemons with several folders and a slow vault. Every path is changed on one machine only, so what is
// deleted there has to stay away at every moment, and the other machine has to end up with the same.
func TestDeletedFilesNeverComeBack(t *testing.T) {
	if testing.Short() {
		t.Skip("takes a while")
	}
	cloud := newFaultyCloud(t)
	slow := func() { time.Sleep(time.Duration(5+rand.IntN(40)) * time.Millisecond) }
	cloud.beforePut(func(int64) error { slow(); return nil })
	cloud.beforeGet(func(string, int64, int64) error { slow(); return nil })
	cloud.beforePoll(slow)

	ids := []string{"one", "two", "three", "four"}
	roots := []string{t.TempDir(), t.TempDir()}
	requireEvents(t, roots[0])
	seed := uint64(time.Now().UnixNano())
	t.Logf("seed %d", seed)
	stop := make([]func(), len(roots))
	start := make([]func(), len(roots))
	for i, root := range roots {
		folders := foldersIn(t, root, ids...)
		data := t.TempDir()
		start[i] = func() {
			cfg := DefaultConfig(data, [32]byte{1})
			cfg.DeviceID = fmt.Sprintf("dev%d", i)
			cfg.ScanInterval, cfg.SyncInterval = 100*time.Millisecond, 150*time.Millisecond
			cfg.Quiescence = 50 * time.Millisecond
			m, err := NewManager(cfg, cloud, folders)
			if err != nil {
				t.Error(err)
				stop[i] = func() {}
				return
			}
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan struct{})
			go func() {
				defer close(done)
				_ = m.Run(ctx, SyncOptions{}, nil)
			}()
			stop[i] = func() {
				cancel()
				<-done
				_ = m.Close()
			}
		}
		start[i]()
	}
	defer func() {
		for _, s := range stop {
			s()
		}
	}()

	models := make([]map[string]string, len(roots)) // what each machine's own part has to hold
	var wg sync.WaitGroup
	for i, root := range roots {
		models[i] = map[string]string{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(seed, uint64(i)))
			model, gone := models[i], map[string]bool{}
			abs := func(rel string) string { return filepath.Join(root, filepath.FromSlash(rel)) }
			check := func(when string) bool {
				for rel := range gone {
					if _, err := os.Lstat(abs(rel)); err == nil {
						t.Errorf("machine %d, %s: %s came back", i, when, rel)
						return false
					}
				}
				return true
			}
			for n := range 220 {
				dir := fmt.Sprintf("%s/m%d/d%d", ids[r.IntN(len(ids))], i, r.IntN(3))
				inDir := func() (out []string) {
					for rel := range model {
						if strings.HasPrefix(rel, dir+"/") {
							out = append(out, rel)
						}
					}
					slices.Sort(out)
					return out
				}
				switch op := r.IntN(12); {
				case op < 5:
					for range 1 + r.IntN(6) {
						rel := fmt.Sprintf("%s/f%d", dir, r.IntN(20))
						_ = os.MkdirAll(abs(dir), 0o755)
						content := fmt.Sprintf("machine %d, step %d, %s", i, n, strings.Repeat("x", r.IntN(3000)))
						if err := os.WriteFile(abs(rel), []byte(content), 0o644); err != nil {
							t.Error(err)
							return
						}
						model[rel] = content
						delete(gone, rel)
					}
				case op < 7: // everything in a directory
					for _, rel := range inDir() {
						gone[rel] = true
						delete(model, rel)
					}
					if err := os.RemoveAll(abs(dir)); err != nil {
						t.Error(err)
						return
					}
				case op < 9: // some files
					for _, rel := range inDir() {
						if r.IntN(2) == 0 {
							if err := os.Remove(abs(rel)); err != nil {
								t.Error(err)
								return
							}
							gone[rel] = true
							delete(model, rel)
						}
					}
				case op < 11: // a directory gets a new name, also in another folder
					files := inDir()
					to := fmt.Sprintf("%s/m%d/moved%d", ids[r.IntN(len(ids))], i, n)
					if len(files) == 0 {
						break
					}
					_ = os.MkdirAll(filepath.Dir(abs(to)), 0o755)
					if err := os.Rename(abs(dir), abs(to)); err != nil {
						t.Error(err)
						return
					}
					for _, rel := range files {
						model[to+strings.TrimPrefix(rel, dir)] = model[rel]
						gone[rel] = true
						delete(model, rel)
					}
				default:
					if r.IntN(6) == 0 {
						stop[i]()
						start[i]()
					}
				}
				time.Sleep(time.Duration(r.IntN(60)) * time.Millisecond)
				if !check(fmt.Sprint("step ", n)) {
					return
				}
			}
		}()
	}
	wg.Wait()
	if t.Failed() {
		return
	}
	want := maps.Clone(models[0])
	maps.Copy(want, models[1])
	var got map[string]string
	for i, root := range roots {
		eventually(t, fmt.Sprintf("machine %d holds what was left on both", i), func() bool {
			got = quickTree(root)
			maps.DeleteFunc(got, func(p, content string) bool {
				return content == "dir" || strings.HasPrefix(filepath.Base(p), ".hollow")
			})
			for rel, content := range want {
				if raw, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel))); err != nil || string(raw) != content {
					return false
				}
			}
			return len(got) == len(want)
		})
	}
}
