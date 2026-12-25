package vfs

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/store"
)

func twoSyncedMounts(t *testing.T) (a, b *vfsSyncNode) {
	t.Helper()
	cloud, err := store.NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	a = newVFSSyncNode(t, "aa", cloud, [32]byte{1}, time.Now(), 0, 0, 0, 0)
	b = newVFSSyncNode(t, "bb", cloud, [32]byte{1}, time.Now(), 0, 0, 0, 0)
	return a, b
}

func stagedCopies(t *testing.T, n *vfsSyncNode) int {
	t.Helper()
	p, err := filepath.Glob(filepath.Join(n.stgDir, copyPrefix+"*"))
	if err != nil {
		t.Fatal(err)
	}
	return len(p)
}

// Programs like git give a finished file its name with a link, and remove the first name.
func TestLinksInSyncedMounts(t *testing.T) {
	ctx := t.Context()
	a, b := twoSyncedMounts(t)
	d, err := a.fs.Mkdir(1, "d", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	link := func(ino int64, name string) *meta.Inode {
		t.Helper()
		n, err := a.fs.Link(d.Ino, name, ino)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	content := func(s string) []byte { return []byte(strings.Repeat(s+" ", 100_000)) }

	fresh := writeFileVFS(t, ctx, a.fs, 1, "tmp1", content("fresh"))
	link(fresh.Ino, "fresh")
	open, err := a.fs.CreateFile(1, "tmp2", 0o640)
	if err != nil {
		t.Fatal(err)
	}
	h, err := a.fs.OpenWrite(ctx, open.Ino)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.WriteAt(content("open"), 0); err != nil {
		t.Fatal(err)
	}
	link(open.Ino, "open")
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	uploaded := writeFileVFS(t, ctx, a.fs, 1, "tmp3", content("uploaded"))
	if _, err := a.fs.SyncNow(ctx, true); err != nil {
		t.Fatal(err)
	}
	if n := stagedCopies(t, a); n != 0 {
		t.Fatalf("%d copies are left after the upload", n)
	}
	if n := link(uploaded.Ino, "uploaded"); n.State == meta.StateLocalDirty || stagedCopies(t, a) != 0 {
		t.Fatalf("content that is in the cloud is copied: %+v", n)
	}
	sym, err := a.fs.Symlink(1, "tmp4", "d/fresh")
	if err != nil {
		t.Fatal(err)
	}
	link(sym.Ino, "symlink")
	if _, err := a.fs.Link(d.Ino, "fresh", uploaded.Ino); !errors.Is(err, meta.ErrExists) {
		t.Fatalf("link to a name that is taken: %v", err)
	}
	if _, err := a.fs.Link(1, "directory", d.Ino); !errors.Is(err, meta.ErrIsDir) {
		t.Fatalf("link to a directory: %v", err)
	}
	for _, name := range []string{"tmp1", "tmp2", "tmp3", "tmp4"} {
		if err := a.fs.Unlink(1, name); err != nil {
			t.Fatal(err)
		}
	}

	check := func(n *vfsSyncNode) {
		t.Helper()
		for _, name := range []string{"fresh", "open", "uploaded"} {
			if got := string(readFileByPathVFS(t, ctx, n.fs, "/d/"+name)); got != string(content(name)) {
				t.Fatalf("%s: %s has %d other bytes", n.name, name, len(got))
			}
		}
		if e, err := n.fs.LookupPath("/d/symlink"); err != nil || e.Target != "d/fresh" {
			t.Fatalf("%s: %+v %v", n.name, e, err)
		}
		if got := strings.Count(vfsTreeDigest(t, ctx, n.fs), "\n"); got > 5 {
			t.Fatalf("%s has more than the 5 entries:\n%s", n.name, vfsTreeDigest(t, ctx, n.fs))
		}
	}
	check(a)
	a.restart(t, 0, 0, 0, 0) // before anything is uploaded
	a.fs.RecoverOnStartup()
	nodes := []*vfsSyncNode{a, b}
	syncAllNodes(t, ctx, nodes)
	assertAllNodesIdentical(t, ctx, nodes)
	check(a)
	check(b)
}

// A drive that was used without --sync has files with several names. Each is there for everybody later, also
// if one of them is removed before the first sync.
func TestSyncOfADriveThatHasLinks(t *testing.T) {
	ctx := t.Context()
	a, b := twoSyncedMounts(t)
	writeFileVFS(t, ctx, a.fs, 1, "known", []byte("known"))
	nodes := []*vfsSyncNode{a, b}
	syncAllNodes(t, ctx, nodes)
	withoutSync(t, a, func(f *FS) {
		link := func(from, to string) {
			t.Helper()
			n, err := f.LookupPath(from)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.Link(1, to, n.Ino); err != nil {
				t.Fatal(err)
			}
		}
		link("/known", "a name before")
		link("/known", "known, too")
		writeFileVFS(t, ctx, f, 1, "one", []byte("one"))
		link("/one", "two")
	})
	// One more that is not uploaded yet.
	a.close()
	m, err := meta.Open(a.dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(a.stgDir, "import_x"), []byte("new"), 0o600); err != nil {
		t.Fatal(err)
	}
	n, err := m.CreateNode(1, "new", meta.KindFile, 0o600, meta.StateLocalDirty, 3, 0, "", "import_x")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Link(1, "newer", n.Ino); err != nil {
		t.Fatal(err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}

	a.open(t, 0, 0, 0, 0)
	if err := a.fs.Unlink(1, "known"); err != nil {
		t.Fatal(err)
	}
	syncAllNodes(t, ctx, nodes)
	assertAllNodesIdentical(t, ctx, nodes)
	for name, want := range map[string]string{"a name before": "known", "known, too": "known", "one": "one", "two": "one", "new": "new", "newer": "new"} {
		if got := string(readFileByPathVFS(t, ctx, b.fs, "/"+name)); got != want {
			t.Errorf("%s: %q", name, got)
		}
	}
	if _, err := b.fs.LookupPath("/known"); !errors.Is(err, meta.ErrNotFound) {
		t.Errorf("the name that was removed: %v", err)
	}
	// They are separate files.
	if e, err := b.fs.LookupPath("/two"); err != nil {
		t.Fatal(err)
	} else if _, err := b.fs.WriteAt(ctx, e.Ino, []byte("TWO"), 0); err != nil {
		t.Fatal(err)
	}
	syncAllNodes(t, ctx, nodes)
	if got := string(readFileByPathVFS(t, ctx, a.fs, "/one")); got != "one" {
		t.Errorf("%q", got)
	}
}

func TestCopiesNobodyNeeds(t *testing.T) {
	ctx := t.Context()
	a, _ := twoSyncedMounts(t)
	n := writeFileVFS(t, ctx, a.fs, 1, "file", []byte("content"))
	if _, err := a.fs.Link(1, "copy", n.Ino); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(a.stgDir, copyPrefix+"left"), []byte("content"), 0o600); err != nil {
		t.Fatal(err)
	}
	a.restart(t, 0, 0, 0, 0)
	a.fs.RecoverOnStartup()
	if n := stagedCopies(t, a); n != 1 {
		t.Fatalf("%d copies", n)
	}
	if got := string(readFileByPathVFS(t, ctx, a.fs, "/copy")); got != "content" {
		t.Fatalf("%q", got)
	}
}

// Copies are part of the snapshots of the metadata.
func TestCopiesInMetadataSnapshots(t *testing.T) {
	ctx := t.Context()
	be, err := store.NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	fs, m, dbPath, mk := newTestIncrementalFS(t, be, nil)
	ino := writeAndFlushFile(t, ctx, fs, 1, "file", []byte(strings.Repeat("content ", 5000)))
	sym, err := fs.Symlink(1, "symlink", "file")
	if err != nil {
		t.Fatal(err)
	}
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := fs.SnapshotMetaIncremental(ctx); err != nil {
		t.Fatal(err)
	}
	for i, from := range []int64{ino, sym.Ino} {
		if _, err := m.CopyFile(from, 1, "copy "+string(rune('0'+i)), "", 0, false); err != nil {
			t.Fatal(err)
		}
	}
	res, err := fs.SnapshotMetaIncremental(ctx)
	if err != nil || res.Kind != "delta" || res.OpCount != 2 {
		t.Fatalf("%+v %v", res, err)
	}
	recovered := filepath.Join(t.TempDir(), "meta.db")
	if _, err := RecoverMetaDBWithReport(ctx, mk, be, recovered, ""); err != nil {
		t.Fatal(err)
	}
	assertDBEquivalent(t, "copies", dbPath, recovered)
}
