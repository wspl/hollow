package dirsync

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/store"
)

func openWatch(t *testing.T, root string, view *diskView) {
	t.Helper()
	w, err := watchDir(root, watchHandler{changed: view.mark, lost: func(err error) { t.Logf("watch lost: %v", err) }})
	if errors.Is(err, errNoFileEvents) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
}

// diskDiff describes how got differs from want; directory times are left out, they move with
// every entry and nothing depends on them.
func diskDiff(got, want map[string]*diskEntry) string {
	var out []string
	for rel, w := range want {
		g := got[rel]
		if g == nil {
			out = append(out, "missing "+rel)
			continue
		}
		gc, wc := *g, *w
		if wc.Kind == meta.KindDir {
			gc.MtimeNS, wc.MtimeNS, gc.Size, wc.Size = 0, 0, 0, 0
		}
		if !reflect.DeepEqual(gc, wc) {
			out = append(out, fmt.Sprintf("%s: got %+v want %+v", rel, gc, wc))
		}
	}
	for rel := range got {
		if want[rel] == nil {
			out = append(out, "stale "+rel)
		}
	}
	return strings.Join(out, "\n")
}

func waitForView(t *testing.T, view *diskView, matcher *folderIgnoreMatcher, what string) {
	t.Helper()
	var diff string
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		want, _, err := scanDiskTree(view.root, matcher)
		if err != nil {
			t.Fatal(err)
		}
		got, err := view.refresh(matcher)
		if err != nil {
			t.Fatal(err)
		}
		if diff = diskDiff(got, want); diff == "" {
			return
		}
	}
	t.Fatalf("%s: the view never caught up:\n%s", what, diff)
}

// The view must equal a complete scan after any sequence of changes, without ever doing one.
func TestDiskViewFollowsRandomChanges(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	view := newDiskView(root)
	openWatch(t, root, view)
	matcher := &folderIgnoreMatcher{patterns: append([]string{"ignored"}, transientIgnorePatterns...)}
	if _, err := view.refresh(matcher); err != nil {
		t.Fatal(err)
	}
	rounds := 60
	if testing.Short() {
		rounds = 20
	}
	seed := uint64(time.Now().UnixNano())
	t.Logf("seed %d", seed)
	r := rand.New(rand.NewPCG(seed, 0))
	names := []string{"a", "b", "c", "ignored", "x.tmp", "long name with spaces"}
	randPath := func() string {
		parts := make([]string, 1+r.IntN(4))
		for i := range parts {
			parts[i] = names[r.IntN(len(names))]
		}
		return filepath.Join(root, filepath.Join(parts...))
	}
	for round := range rounds {
		for range 1 + r.IntN(40) {
			p := randPath()
			switch r.IntN(12) {
			case 0, 1, 2:
				_ = os.MkdirAll(filepath.Dir(p), 0o755)
				_ = os.WriteFile(p, make([]byte, r.IntN(5000)), 0o644)
			case 3:
				_ = os.MkdirAll(p, 0o755)
			case 4:
				_ = os.RemoveAll(p)
			case 5, 6:
				_ = os.Rename(p, randPath())
			case 7:
				if f, err := os.OpenFile(p, os.O_APPEND|os.O_WRONLY, 0); err == nil {
					_, _ = f.WriteString("more")
					_ = f.Close()
				}
			case 8:
				_ = os.Chmod(p, 0o700)
			case 9:
				old := time.Now().Add(-time.Duration(r.IntN(1e6)) * time.Second)
				_ = os.Chtimes(p, old, old)
			case 10:
				_ = os.Symlink("target", p)
			case 11: // out of the folder and back in, as a whole tree
				tmp := filepath.Join(outside, "moved")
				if os.Rename(p, tmp) == nil {
					_ = os.WriteFile(filepath.Join(tmp, "made outside"), []byte("x"), 0o644)
					_ = os.RemoveAll(randPath())
					if os.Rename(tmp, randPath()) != nil {
						_ = os.RemoveAll(tmp)
					}
				}
			}
		}
		waitForView(t, view, matcher, fmt.Sprintf("round %d", round))
	}
}

func TestDiskViewSeesQuietEdits(t *testing.T) {
	root := t.TempDir()
	write(t, root, "open", "start")
	write(t, root, "Name.txt", "case")
	view := newDiskView(root)
	openWatch(t, root, view)
	matcher := &folderIgnoreMatcher{patterns: transientIgnorePatterns}
	if _, err := view.refresh(matcher); err != nil {
		t.Fatal(err)
	}
	// A log file is written for hours without being closed.
	f, err := os.OpenFile(filepath.Join(root, "open"), os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteString(" and more"); err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS == "linux" { // others announce a write once the file is closed; see checkRecent
		waitForView(t, view, matcher, "append to an open file")
	}
	// The old spelling still opens the file on macOS and Windows.
	if err := os.Rename(filepath.Join(root, "Name.txt"), filepath.Join(root, "name.TXT")); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	waitForView(t, view, matcher, "case-only rename")
	if view.entries["Name.txt"] != nil || view.entries["name.TXT"] == nil {
		t.Fatalf("case-only rename: %v", view.entries)
	}
}

type daemon struct {
	m      *Manager
	cancel context.CancelFunc
	done   chan struct{}
	passes atomic.Int64
}

func startDaemon(t *testing.T, cloud store.Backend, id, dir string, tune func(*Config)) *daemon {
	t.Helper()
	cfg := DefaultConfig(t.TempDir(), [32]byte{1})
	cfg.DeviceID = id
	cfg.ScanInterval = 100 * time.Millisecond
	cfg.Quiescence = 50 * time.Millisecond
	cfg.FullScanInterval = 24 * time.Hour // these tests are about events
	if tune != nil {
		tune(&cfg)
	}
	m, err := NewManager(cfg, cloud, bidi(dir))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	d := &daemon{m: m, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(d.done)
		_ = m.Run(ctx, SyncOptions{}, func(*SyncReport) { d.passes.Add(1) })
	}()
	t.Cleanup(d.stop)
	return d
}

func (d *daemon) stop() {
	d.cancel()
	<-d.done
	_ = d.m.Close()
}

func waitEqual(t *testing.T, what, a, b string) {
	t.Helper()
	var sa, sb map[string]string
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		sa, sb = quickTree(a), quickTree(b)
		if sa != nil && reflect.DeepEqual(sa, sb) {
			return
		}
	}
	t.Fatalf("%s: folders still differ\na: %v\nb: %v", what, sa, sb)
}

// quickTree is treeSnapshot for a folder that is changing right now; nil means "look again".
func quickTree(root string) map[string]string {
	out := map[string]string{}
	err := filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.Name() == stagingDirName {
			return filepath.SkipDir
		}
		rel, _ := filepath.Rel(root, p)
		if d.IsDir() {
			out[rel] = "dir"
			return nil
		}
		b, err := os.ReadFile(p)
		out[rel] = string(b)
		return err
	})
	if err != nil {
		return nil
	}
	return out
}

func requireEvents(t *testing.T, dir string) {
	t.Helper()
	openWatch(t, dir, newDiskView(dir))
}

func TestDaemonSyncsFromEvents(t *testing.T) {
	a, b := t.TempDir(), t.TempDir()
	requireEvents(t, a)
	cloud := newFaultyCloud(t)
	write(t, a, "before/start", "1")
	startDaemon(t, cloud, "a", a, nil)
	startDaemon(t, cloud, "b", b, nil)
	waitEqual(t, "initial content", a, b)

	write(t, a, "new", "from a")
	waitEqual(t, "new file", a, b)
	write(t, b, "new", "edited on b")
	waitEqual(t, "edit on the other side", a, b)
	for i := range 200 {
		write(t, a, fmt.Sprintf("tree/%d/%d/f", i%7, i), fmt.Sprint(i))
	}
	waitEqual(t, "a whole tree", a, b)
	rename(t, filepath.Join(a, "tree"), filepath.Join(a, "renamed"))
	waitEqual(t, "directory rename", a, b)
	write(t, b, "renamed/3/3/f", "edited inside a directory that was renamed remotely")
	waitEqual(t, "edit below a renamed directory", a, b)
	if err := os.RemoveAll(filepath.Join(b, "renamed")); err != nil {
		t.Fatal(err)
	}
	waitEqual(t, "recursive delete", a, b)
	if _, err := os.Stat(filepath.Join(a, "renamed")); !os.IsNotExist(err) {
		t.Fatal("the deleted tree is back")
	}
	rename(t, filepath.Join(a, "new"), filepath.Join(a, "NEW"))
	waitEqual(t, "case-only rename", a, b)
	assertNoConflicts(t, a, b)
}

func TestDaemonFollowsIgnoreRules(t *testing.T) {
	a, b := t.TempDir(), t.TempDir()
	requireEvents(t, a)
	cloud := newFaultyCloud(t)
	write(t, a, ".hollowignore", "build\n")
	write(t, a, "build/out", "artifact")
	write(t, a, "src", "code")
	startDaemon(t, cloud, "a", a, nil)
	startDaemon(t, cloud, "b", b, nil)
	eventually(t, "src arrives", func() bool { return quickTree(b)["src"] == "code" })
	write(t, a, "build/more", "artifact 2")
	write(t, a, "src2", "code 2")
	eventually(t, "src2 arrives", func() bool { return quickTree(b)["src2"] == "code 2" })
	if _, err := os.Stat(filepath.Join(b, "build")); !os.IsNotExist(err) {
		t.Fatal("ignored directory was synced")
	}
	// Lifting the rule brings in what was never watched, and later changes below it as well.
	write(t, a, ".hollowignore", "other\n")
	waitEqual(t, "rule removed", a, b)
	write(t, a, "build/late", "artifact 3")
	waitEqual(t, "change below a directory that used to be ignored", a, b)
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("never happened: %s", what)
}

// While nothing changes, a daemon uploads nothing, lists nothing, and writes nothing locally.
func TestIdleDaemonDoesNothing(t *testing.T) {
	a := t.TempDir()
	requireEvents(t, a)
	cloud := newFaultyCloud(t)
	for i := range 300 {
		write(t, a, fmt.Sprintf("d%d/f%d", i%9, i), fmt.Sprint(i))
	}
	d := startDaemon(t, cloud, "a", a, nil)
	eventually(t, "initial sync", func() bool { return d.passes.Load() > 0 })
	time.Sleep(time.Second)

	dbState := func() string {
		var sb strings.Builder
		for _, name := range []string{"dirsync.db", "dirsync.db-wal"} {
			fi, err := os.Stat(filepath.Join(d.m.cfg.DataDir, "dirsync", name))
			if err != nil {
				t.Fatal(err)
			}
			fmt.Fprintln(&sb, name, fi.Size(), fi.ModTime().UnixNano())
		}
		return sb.String()
	}
	start := time.Now()
	puts, lists, polls, db := cloud.puts.Load(), cloud.lists.Load(), cloud.polls.Load(), dbState()
	passes := d.passes.Load()
	time.Sleep(2 * time.Second)
	if n := cloud.puts.Load() - puts; n != 0 {
		t.Errorf("%d uploads while idle", n)
	}
	if n := cloud.lists.Load() - lists; n != 0 {
		t.Errorf("%d full cloud listings while idle", n)
	}
	n := cloud.polls.Load() - polls
	if took := time.Since(start); n < 10 || n > int64(took/(25*time.Millisecond))+2 {
		t.Errorf("%d polls in %v at an interval of 25 ms", n, took)
	}
	if now := dbState(); now != db {
		t.Errorf("the state database was written while idle:\n%s%s", db, now)
	}
	if n := d.passes.Load() - passes; n != 0 {
		t.Errorf("%d active passes while idle", n)
	}
}

type fakeWatch struct {
	mu       sync.Mutex
	handlers []watchHandler
	starts   atomic.Int64
	fail     atomic.Bool
}

func (f *fakeWatch) open(_ string, h watchHandler) (io.Closer, error) {
	f.starts.Add(1)
	if f.fail.Load() {
		return nil, errors.New("simulated: out of watches")
	}
	f.mu.Lock()
	f.handlers = append(f.handlers, h)
	f.mu.Unlock()
	return io.NopCloser(nil), nil
}

func (f *fakeWatch) last() watchHandler {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.handlers[len(f.handlers)-1]
}

func TestDaemonWithoutReliableEvents(t *testing.T) {
	t.Run("missed events are caught by the full scan", func(t *testing.T) {
		a, b := t.TempDir(), t.TempDir()
		cloud := newFaultyCloud(t)
		deaf := &fakeWatch{}
		startDaemon(t, cloud, "a", a, func(c *Config) {
			c.watch = deaf.open
			c.FullScanInterval = 500 * time.Millisecond
		})
		startDaemon(t, cloud, "b", b, nil)
		write(t, a, "x", "never announced")
		waitEqual(t, "create", a, b)
		if err := os.Remove(filepath.Join(a, "x")); err != nil {
			t.Fatal(err)
		}
		waitEqual(t, "delete", a, b)
	})
	t.Run("no events at all", func(t *testing.T) {
		a, b := t.TempDir(), t.TempDir()
		cloud := newFaultyCloud(t)
		startDaemon(t, cloud, "a", a, func(c *Config) {
			c.watch = func(string, watchHandler) (io.Closer, error) { return nil, errNoFileEvents }
		})
		startDaemon(t, cloud, "b", b, nil)
		write(t, a, "x", "found by scanning")
		waitEqual(t, "create", a, b)
		write(t, b, "x", "edited remotely")
		waitEqual(t, "remote edit", a, b)
	})
	t.Run("a watch that ends is replaced", func(t *testing.T) {
		a, b := t.TempDir(), t.TempDir()
		cloud := newFaultyCloud(t)
		fw := &fakeWatch{}
		startDaemon(t, cloud, "a", a, func(c *Config) { c.watch = fw.open })
		startDaemon(t, cloud, "b", b, nil)
		eventually(t, "first watch", func() bool { return fw.starts.Load() == 1 })
		write(t, a, "x", "written while the watch breaks")
		fw.last().lost(errors.New("simulated"))
		waitEqual(t, "after the watch broke", a, b)
		if fw.starts.Load() != 2 {
			t.Fatalf("%d watches started, want 2", fw.starts.Load())
		}
		// The new one works.
		write(t, a, "y", "announced")
		fw.last().changed("y", false)
		waitEqual(t, "with the new watch", a, b)
		// The next one cannot be started: scanning takes over.
		fw.fail.Store(true)
		fw.last().lost(errors.New("simulated"))
		time.Sleep(200 * time.Millisecond)
		write(t, a, "z", "found by scanning")
		waitEqual(t, "without a watch", a, b)
	})
}

// A file that is written all the time is uploaded once it rests, without a new event.
func TestDaemonRetriesBusyFiles(t *testing.T) {
	a, b := t.TempDir(), t.TempDir()
	cloud := newFaultyCloud(t)
	fw := &fakeWatch{}
	startDaemon(t, cloud, "a", a, func(c *Config) {
		c.watch = fw.open
		c.Quiescence = 700 * time.Millisecond
	})
	startDaemon(t, cloud, "b", b, nil)
	eventually(t, "watch", func() bool { return fw.starts.Load() == 1 })
	time.Sleep(300 * time.Millisecond)
	write(t, a, "log", "line 1")
	fw.last().changed("log", false) // the only event
	waitEqual(t, "busy file", a, b)
}

// While files keep being written, some have to rest in every pass. The last ones wait no longer than the first.
func TestDaemonIsPromptAfterALongBurst(t *testing.T) {
	a, b := t.TempDir(), t.TempDir()
	requireEvents(t, a)
	cloud := newFaultyCloud(t)
	startDaemon(t, cloud, "a", a, func(c *Config) { c.Quiescence = 300 * time.Millisecond })
	startDaemon(t, cloud, "b", b, nil)
	for i, end := 0, time.Now().Add(3*time.Second); time.Now().Before(end); i++ {
		write(t, a, fmt.Sprintf("f%d", i%7), fmt.Sprint("step ", i))
		time.Sleep(10 * time.Millisecond)
	}
	write(t, a, "last", "the end")
	written := time.Now()
	eventually(t, "the last file arrives", func() bool {
		_, err := os.Stat(filepath.Join(b, "last"))
		return err == nil
	})
	waitEqual(t, "after the burst", a, b)
	if d := time.Since(written); d > 2*time.Second {
		t.Fatalf("the last files took %s", d)
	}
}

// Archives, cameras, and other machines leave files whose time lies ahead of this machine's clock.
func TestDaemonSyncsFilesFromTheFuture(t *testing.T) {
	a, b := t.TempDir(), t.TempDir()
	requireEvents(t, a)
	cloud := newFaultyCloud(t)
	write(t, a, "changes", "v1")
	startDaemon(t, cloud, "a", a, nil)
	startDaemon(t, cloud, "b", b, nil)
	waitEqual(t, "first pass", a, b)
	future := time.Now().Add(8 * time.Hour)
	for name, content := range map[string]string{"new": "new", "changes": "v2 of it"} {
		write(t, a, name, content)
		if err := os.Chtimes(filepath.Join(a, name), future, future); err != nil {
			t.Fatal(err)
		}
	}
	waitEqual(t, "files from the future", a, b)
}

// A log file is appended to for hours without being closed. No system but Linux sends events then.
func TestDaemonSeesWritesToOpenFiles(t *testing.T) {
	a, b := t.TempDir(), t.TempDir()
	cloud := newFaultyCloud(t)
	fw := &fakeWatch{} // never announces anything
	write(t, a, "app.log", "start\n")
	for i := range 2 * recentFiles {
		write(t, a, fmt.Sprintf("old/%d", i), "x")
		past := time.Now().Add(-time.Duration(i+1) * time.Hour)
		if err := os.Chtimes(filepath.Join(a, "old", fmt.Sprint(i)), past, past); err != nil {
			t.Fatal(err)
		}
	}
	startDaemon(t, cloud, "a", a, func(c *Config) { c.watch = fw.open })
	startDaemon(t, cloud, "b", b, nil)
	waitEqual(t, "initial content", a, b)
	f, err := os.OpenFile(filepath.Join(a, "app.log"), os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	for i := range 3 {
		if _, err := fmt.Fprintf(f, "line %d\n", i); err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil { // Windows updates the visible size only then
			t.Fatal(err)
		}
		waitEqual(t, fmt.Sprintf("line %d", i), a, b)
	}
}

// A deletion must not swallow an edit made elsewhere that this device has not received yet, even
// if it has already heard that there is news.
func TestDaemonRecordsDeletionBeforeApplyingRemoteEdit(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart=%v", restart), func(t *testing.T) { testDeletionAgainstRemoteEdit(t, restart) })
	}
}

func testDeletionAgainstRemoteEdit(t *testing.T, restart bool) {
	a, b := t.TempDir(), t.TempDir()
	cloud := newFaultyCloud(t)
	write(t, a, "doc", "v1")
	write(t, a, "junk", "deleted for good")
	cfg := DefaultConfig(t.TempDir(), [32]byte{1})
	cfg.DeviceID = "a"
	ma, err := NewManager(cfg, cloud, bidi(a))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ma.Close() }()
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
	syncOK(t, ma, mb)
	write(t, b, "doc", "v2, important")
	syncOK(t, mb)
	for _, name := range []string{"doc", "junk"} {
		if err := os.Remove(filepath.Join(a, name)); err != nil {
			t.Fatal(err)
		}
	}
	// The first pass after a start pulls before it scans. The edit has to survive that as well.
	if restart {
		_ = ma.Close()
		if ma, err = NewManager(cfg, cloud, bidi(a)); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ma.Close() })
	}
	news, err := ma.pollCloud(context.Background())
	if err != nil || !news {
		t.Fatalf("news=%v err=%v", news, err)
	}
	ma.mu.Lock()
	_, _, err = ma.syncPassLocked(context.Background(), SyncOptions{plan: &passPlan{scan: map[string]bool{"s": true}, pull: true}})
	ma.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	syncOK(t, mb, ma)
	for _, d := range []string{a, b} {
		if got := mustReadFile(t, filepath.Join(d, "doc")); got != "v2, important" {
			t.Fatalf("edit lost: %q", got)
		}
		if _, err := os.Stat(filepath.Join(d, "junk")); !os.IsNotExist(err) {
			t.Fatal("the other deletion was undone")
		}
	}
}

// Several daemons change the same tree at the same time, driven by real events.
func TestDaemonsConvergeUnderRandomChanges(t *testing.T) {
	if testing.Short() {
		t.Skip("takes a while")
	}
	cloud := newFaultyCloud(t)
	dirs := []string{t.TempDir(), t.TempDir(), t.TempDir()}
	requireEvents(t, dirs[0])
	for i, d := range dirs {
		startDaemon(t, cloud, fmt.Sprintf("dev%d", i), d, nil)
	}
	seed := uint64(time.Now().UnixNano())
	t.Logf("seed %d", seed)
	var wg sync.WaitGroup
	for i, dir := range dirs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(seed, uint64(i)))
			for n := range 250 {
				p := filepath.Join(dir, fmt.Sprintf("d%d", r.IntN(4)), fmt.Sprintf("f%d", r.IntN(12)))
				switch r.IntN(8) {
				case 0, 1, 2, 3:
					_ = os.MkdirAll(filepath.Dir(p), 0o755)
					_ = os.WriteFile(p, []byte(fmt.Sprintf("dev%d op%d", i, n)), 0o644)
				case 4:
					_ = os.Remove(p)
				case 5:
					_ = os.Rename(p, filepath.Join(dir, fmt.Sprintf("d%d", r.IntN(4)), fmt.Sprintf("f%d", r.IntN(12))))
				case 6:
					if n%10 == 0 {
						_ = os.RemoveAll(filepath.Dir(p))
					}
				case 7:
					if n%10 == 0 {
						_ = os.Rename(filepath.Dir(p), filepath.Join(dir, fmt.Sprintf("d%d", r.IntN(4))))
					}
				}
				time.Sleep(time.Duration(r.IntN(15)) * time.Millisecond)
			}
		}()
	}
	wg.Wait()
	time.Sleep(time.Second)
	waitEqual(t, "devices 0 and 1", dirs[0], dirs[1])
	waitEqual(t, "devices 1 and 2", dirs[1], dirs[2])
	waitEqual(t, "devices 0 and 1 again", dirs[0], dirs[1])
}
