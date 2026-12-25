package vfs

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
)

// meddlingStore does something in the middle of the next download.
type meddlingStore struct {
	*store.LocalDir
	mu   sync.Mutex
	next func()
}

func (s *meddlingStore) do(what func()) {
	s.mu.Lock()
	s.next = what
	s.mu.Unlock()
}

func (s *meddlingStore) GetRange(ctx context.Context, id string, off, n int64) ([]byte, error) {
	s.mu.Lock()
	next := s.next
	s.next = nil
	s.mu.Unlock()
	if next != nil {
		next()
	}
	return s.LocalDir.GetRange(ctx, id, off, n)
}

func offloaded(t *testing.T, files ...string) (f *FS, cloud *meddlingStore, src string, root *meta.Inode) {
	t.Helper()
	dir := t.TempDir()
	m, err := meta.Open(filepath.Join(dir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	c, err := cache.New(filepath.Join(dir, "staging"), filepath.Join(dir, "cache"), 1) // everything comes from the cloud
	if err != nil {
		t.Fatal(err)
	}
	c.SetRAMCap(1)
	l, err := store.NewLocalDir(filepath.Join(dir, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	cloud = &meddlingStore{LocalDir: l}
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence, pcfg.TinyQuiescence = 0, 0
	f = New(DefaultConfig(), pcfg, [32]byte{1}, m, c, cloud)
	t.Cleanup(func() { f.Stop(); _ = m.Close() })
	mnt := filepath.Join(dir, "mnt")
	src = filepath.Join(dir, "work", "project")
	for _, d := range []string{mnt, src} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range files {
		if err := os.WriteFile(filepath.Join(src, name), []byte("content of "+name), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := f.OffloadLocalDirWithOptions(OffloadOptions{SrcDir: src, MountPoint: mnt, EvictAfterUpload: true}); err != nil {
		t.Fatal(err)
	}
	if err := f.FlushAll(t.Context()); err != nil {
		t.Fatal(err)
	}
	if root, err = f.LookupPath("/offloads/project"); err != nil {
		t.Fatal(err)
	}
	return f, cloud, src, root
}

func contents(t *testing.T, dir string) map[string]string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	out := make(map[string]string)
	for _, e := range entries {
		b, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		out[e.Name()] = string(b)
	}
	return out
}

func leftOfRestore(t *testing.T, src string) {
	t.Helper()
	if left, _ := filepath.Glob(filepath.Join(filepath.Dir(src), ".hollow-restore-*")); len(left) > 0 {
		t.Errorf("left: %v", left)
	}
}

// The drive has names that differ in case only, and most Macs and PCs have disks that do not tell them
// apart. The restore wrote one over the other, and then removed both from the vault.
func TestRestoreOfNamesThatAreTheSameHere(t *testing.T) {
	ctx := t.Context()
	f, _, src, root := offloaded(t, "Makefile")
	want := map[string]bool{"content of Makefile": true}
	for _, name := range []string{"makefile", "MAKEFILE"} {
		writeFileVFS(t, ctx, f, root.Ino, name, []byte("content of "+name))
		want["content of "+name] = true
	}
	if n, _, err := f.RestoreLocalDir(ctx, src); err != nil || n != 3 {
		t.Fatalf("%d files, %v", n, err)
	}
	got := contents(t, src)
	for _, c := range got {
		delete(want, c)
	}
	if len(got) != 3 || len(want) != 0 {
		t.Fatalf("%q; lost %v", got, want)
	}
	leftOfRestore(t, src)
}

// While the files are on their way, a program writes one more, and changes one that has arrived.
func TestRestoreOfFilesInUse(t *testing.T) {
	ctx := t.Context()
	f, cloud, src, root := offloaded(t, "a", "b", "c")
	cloud.do(func() {
		writeFileVFS(t, ctx, f, root.Ino, "new", []byte("written meanwhile"))
		n, err := f.LookupPath("/offloads/project/c")
		if err != nil {
			t.Error(err)
			return
		}
		if _, err := f.WriteAt(ctx, n.Ino, []byte("CONTENT"), 0); err != nil {
			t.Error(err)
		}
		f.CloseFile(n.Ino)
	})
	if n, _, err := f.RestoreLocalDir(ctx, src); err != nil || n != 4 {
		t.Fatalf("%d files, %v", n, err)
	}
	got := fmt.Sprint(contents(t, src))
	if got != "map[a:content of a b:content of b c:CONTENT of c new:written meanwhile]" {
		t.Fatalf("%s", got)
	}
	leftOfRestore(t, src)
}

// If the restore cannot go on, everything stays as it was, and is uploaded.
func TestRestoreThatFails(t *testing.T) {
	defer func(d time.Duration) { restorePatience = d }(restorePatience)
	restorePatience = 200 * time.Millisecond
	ctx := t.Context()
	f, _, src, root := offloaded(t, "a")
	n := writeFileVFS(t, ctx, f, root.Ino, "log", []byte("one "))
	h, err := f.OpenWrite(ctx, n.Ino)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := f.RestoreLocalDir(ctx, src); err == nil || !strings.Contains(err.Error(), "open for writing") {
		t.Fatalf("restored a file that is open for writing: %v", err)
	}
	leftOfRestore(t, src)
	if fi, err := os.Lstat(src); err != nil || fi.Mode()&(os.ModeSymlink|os.ModeIrregular) == 0 {
		t.Fatalf("%v %v", fi, err)
	}
	if _, err := h.WriteAt([]byte("two"), 4); err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	if n, err := f.LookupPath("/offloads/project/log"); err != nil || n.State == meta.StateLocalDirty {
		t.Fatalf("a file is not uploaded after a restore that failed: %+v %v", n, err)
	}
	if _, _, err := f.RestoreLocalDir(ctx, src); err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(contents(t, src)); got != "map[a:content of a log:one two]" {
		t.Fatalf("%s", got)
	}
}
