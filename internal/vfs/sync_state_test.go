package vfs

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
)

func withoutSync(t *testing.T, n *vfsSyncNode, use func(f *FS)) {
	t.Helper()
	n.close()
	m, err := meta.Open(n.dbPath)
	if err != nil {
		t.Fatal(err)
	}
	c, err := cache.New(n.stgDir, n.cacheDir, 16<<20)
	if err != nil {
		t.Fatal(err)
	}
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence, pcfg.TinyQuiescence = 0, 0
	f := New(DefaultConfig(), pcfg, n.mk, m, c, n.backend)
	use(f)
	if err := f.FlushAll(t.Context()); err != nil {
		t.Fatal(err)
	}
	f.Stop()
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	n.open(t, 0, 0, 0, 0)
}

// A drive is used on its own for a while, and then with --sync. All that is there is there for everybody.
func TestSyncOfADriveThatHasFiles(t *testing.T) {
	ctx := t.Context()
	cloud, err := store.NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	a := newVFSSyncNode(t, "aa", cloud, [32]byte{1}, time.Now(), 0, 0, 0, 0)
	b := newVFSSyncNode(t, "bb", cloud, [32]byte{1}, time.Now(), 0, 0, 0, 0)
	for _, n := range []*vfsSyncNode{a, b} {
		withoutSync(t, n, func(f *FS) {
			d, err := f.Mkdir(1, "dir", 0o700)
			if err != nil {
				t.Fatal(err)
			}
			writeFileVFS(t, ctx, f, d.Ino, "same", []byte(strings.Repeat("the same everywhere", 50_000)))
			writeFileVFS(t, ctx, f, 1, "of "+n.name, []byte("only on "+n.name))
			writeFileVFS(t, ctx, f, 1, "both", []byte("of "+n.name))
			if _, err := f.Symlink(d.Ino, "link", "same"); err != nil {
				t.Fatal(err)
			}
		})
	}
	before := vfsTreeDigest(t, ctx, a.fs)
	if _, err := a.fs.SyncNow(ctx, false); err != nil {
		t.Fatal(err)
	}
	if got := vfsTreeDigest(t, ctx, a.fs); got != before {
		t.Fatalf("the first sync has changed the files:\n%s\nbefore\n%s", got, before)
	}
	nodes := []*vfsSyncNode{b, a}
	syncAllNodes(t, ctx, nodes)
	assertAllNodesIdentical(t, ctx, nodes)
	got := strings.Split(vfsTreeDigest(t, ctx, a.fs), "\n")
	if len(got) != 7 || len(a.fs.SyncConflicts()) != 1 { // dir, dir/same, dir/link, of aa, of bb, both and its copy
		t.Fatalf("%s", strings.Join(got, "\n"))
	}
	for _, name := range []string{"/of aa", "/of bb"} {
		for _, n := range nodes {
			if got := string(readFileByPathVFS(t, ctx, n.fs, name)); got != "only on "+strings.TrimPrefix(name, "/of ") {
				t.Fatalf("%q", got)
			}
		}
	}

	// Again without for some time.
	withoutSync(t, b, func(f *FS) {
		writeFileVFS(t, ctx, f, 1, "later", []byte("written later"))
		if _, err := f.RemovePath("/dir/same", false); err != nil {
			t.Fatal(err)
		}
		e, err := f.LookupPath("/of aa")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.WriteAt(ctx, e.Ino, []byte("ONLY"), 0); err != nil {
			t.Fatal(err)
		}
		f.CloseFile(e.Ino)
		if err := f.Rename(1, "of bb", 1, "of b"); err != nil {
			t.Fatal(err)
		}
		if err := f.Rename(1, "dir", 1, "folder"); err != nil {
			t.Fatal(err)
		}
		mode := uint32(0o600)
		if err := f.SetAttr(e.Ino, &mode, nil); err != nil {
			t.Fatal(err)
		}
	})
	before = vfsTreeDigest(t, ctx, b.fs)
	writeFileVFS(t, ctx, a.fs, 1, "meanwhile", []byte("written meanwhile"))
	syncAllNodes(t, ctx, []*vfsSyncNode{a, b, a, b})
	assertAllNodesIdentical(t, ctx, nodes)
	if _, err := a.fs.RemovePath("/meanwhile", false); err != nil {
		t.Fatal(err)
	}
	if got := vfsTreeDigest(t, ctx, a.fs); got != before {
		t.Fatalf("what has changed without sync is not the same later:\n%s\nbefore\n%s", got, before)
	}
}

type slowMetadata struct {
	*store.LocalDir
	slow  atomic.Bool
	calls atomic.Int64
}

func (s *slowMetadata) wait() {
	if s.slow.Load() {
		s.calls.Add(1)
		time.Sleep(700 * time.Millisecond)
	}
}

func (s *slowMetadata) PutObject(ctx context.Context, p string, b []byte) (string, error) {
	s.wait()
	return s.LocalDir.PutObject(ctx, p, b)
}

func (s *slowMetadata) ListObjects(ctx context.Context, p string) ([]store.SnapshotInfo, error) {
	s.wait()
	return s.LocalDir.ListObjects(ctx, p)
}

func (s *slowMetadata) PollSyncChanges(ctx context.Context, tok string) (string, []store.SnapshotInfo, bool, error) {
	s.wait()
	return s.LocalDir.PollSyncChanges(ctx, tok)
}

// Users do not wait for the cloud, nor for the number of files in the drive.
func TestUsersDoNotWaitForSync(t *testing.T) {
	ctx := t.Context()
	l, err := store.NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	cloud := &slowMetadata{LocalDir: l}
	n := newVFSSyncNode(t, "aa", cloud, [32]byte{1}, time.Now(), 0, 0, 0, 0)
	for d := range 50 {
		dir, err := n.fs.Mkdir(1, fmt.Sprint("dir", d), 0o755)
		if err != nil {
			t.Fatal(err)
		}
		for i := range 100 {
			if _, err := n.fs.Symlink(dir.Ino, fmt.Sprint("link", i), "x"); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := n.fs.SyncNow(ctx, true); err != nil {
		t.Fatal(err)
	}
	state := func() (size int) {
		raw, changes, _, err := n.m.LoadSyncState(syncEngineKVKey)
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range append(changes, raw) {
			size += len(c)
		}
		return size
	}
	before := state()

	cloud.slow.Store(true)
	done, stop := make(chan error), make(chan bool)
	go func() {
		for {
			select {
			case <-stop:
				done <- nil
				return
			default:
				if _, err := n.fs.SyncNow(ctx, false); err != nil {
					done <- err
					return
				}
			}
		}
	}()
	var times []time.Duration
	for i := range 200 {
		start := time.Now()
		name := fmt.Sprint("new", i)
		if _, err := n.fs.Mkdir(1, name, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := n.fs.Rename(1, name, 1, name+"er"); err != nil {
			t.Fatal(err)
		}
		if err := n.fs.Rmdir(1, name+"er"); err != nil {
			t.Fatal(err)
		}
		times = append(times, time.Since(start))
		time.Sleep(10 * time.Millisecond)
	}
	close(stop)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if cloud.calls.Load() < 3 {
		t.Fatal("no sync was running")
	}
	slices.Sort(times)
	// Shorter than a single request. A few may wait for something else on a busy computer.
	if most := times[len(times)*95/100]; most > 500*time.Millisecond {
		t.Errorf("users have waited for %v, and up to %v", most, times[len(times)-1])
	}
	if grown := state() - before; grown > 1<<20 {
		t.Errorf("600 small changes are %d bytes", grown)
	}
	want := vfsTreeDigest(t, ctx, n.fs)
	cloud.slow.Store(false)
	n.restart(t, 0, 0, 0, 0)
	b := newVFSSyncNode(t, "bb", l, [32]byte{1}, time.Now(), 0, 0, 0, 0)
	syncAllNodes(t, ctx, []*vfsSyncNode{n, b})
	for _, x := range []*vfsSyncNode{n, b} {
		if got := vfsTreeDigest(t, ctx, x.fs); got != want {
			t.Fatalf("%s has something else", x.name)
		}
	}
}

// The state of the engine can be unreadable, such as for an older version after a newer one has written it.
// The drive reads the vault again then, and loses nothing.
func TestStateThatCannotBeRead(t *testing.T) {
	ctx := t.Context()
	cloud, err := store.NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	mk, start := [32]byte{1}, time.Now()
	a := newVFSSyncNode(t, "aa", cloud, mk, start, 0, 0, 0, 0)
	b := newVFSSyncNode(t, "bb", cloud, mk, start, 0, 0, 0, 0)
	sync := func() {
		t.Helper()
		for range 3 {
			for _, n := range []*vfsSyncNode{a, b} {
				n.advance(time.Minute)
				if _, err := n.fs.SyncNow(ctx, true); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	remove := func(n *vfsSyncNode, name string) {
		t.Helper()
		if err := n.fs.Unlink(1, name); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"kept", "deleted by a", "deleted by b", "changed by a", "changed by b"} {
		writeFileVFS(t, ctx, a.fs, 1, name, []byte(name))
	}
	sync()
	// a has changes that nobody knows when its state is lost, and so has b.
	writeFileVFS(t, ctx, a.fs, 1, "new from a", []byte("a"))
	remove(a, "changed by a")
	writeFileVFS(t, ctx, a.fs, 1, "changed by a", []byte("A"))
	writeFileVFS(t, ctx, b.fs, 1, "new from b", []byte("b"))
	remove(b, "changed by b")
	writeFileVFS(t, ctx, b.fs, 1, "changed by b", []byte("B"))
	remove(b, "deleted by b")
	if _, err := b.fs.SyncNow(ctx, true); err != nil {
		t.Fatal(err)
	}
	if err := a.fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	if err := a.m.SaveSyncState(syncEngineKVKey, []byte("(\xb5/\xfdsomething that is newer")); err != nil {
		t.Fatal(err)
	}
	a.restart(t, 0, 0, 0, 0)
	sync()
	for _, n := range []*vfsSyncNode{a, b} {
		for name, want := range map[string]string{"kept": "kept", "new from a": "a", "new from b": "b", "changed by a": "A", "changed by b": "B", "deleted by a": "deleted by a"} {
			if got := readFileByPathVFS(t, ctx, n.fs, "/"+name); string(got) != want {
				t.Errorf("%s: %s is %q", n.name, name, got)
			}
		}
		if _, err := n.fs.LookupPath("/deleted by b"); !errors.Is(err, meta.ErrNotFound) {
			t.Errorf("%s: a deleted file is back: %v", n.name, err)
		}
		// Nobody knows anymore that a had deleted the first version of its file, so that is there, too.
		if l, err := n.fs.ReadDir(1); err != nil || len(l) != 7 {
			t.Errorf("%s has %d entries, %v", n.name, len(l), err)
		}
	}
}
