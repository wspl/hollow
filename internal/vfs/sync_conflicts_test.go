package vfs

import (
	"context"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/store"
)

// What a user does with a file that has conflict copies, or with one of the copies, does not change the
// others: nobody has touched them. Everybody gets what he sees.
func TestConflictCopiesInAMount(t *testing.T) {
	ctx := context.Background()
	cloud, err := store.NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 12, 16, 15, 0, 0, 0, time.UTC)
	a := newVFSSyncNode(t, "aa", cloud, [32]byte{1}, start, 0, 0, 0, 0)
	b := newVFSSyncNode(t, "bb", cloud, [32]byte{1}, start.Add(time.Second), 0, 0, 0, 0)
	nodes := []*vfsSyncNode{a, b}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	files := func(f *FS) map[string]string {
		t.Helper()
		out := make(map[string]string)
		entries, err := f.ReadDir(1)
		must(err)
		for _, e := range entries {
			if e.Inode.Kind == meta.KindFile {
				out[e.Name] = string(readFileByPathVFS(t, ctx, f, "/"+e.Name))
			} else if !strings.HasPrefix(e.Name, ".") {
				out[e.Name] = "directory"
			}
		}
		return out
	}
	changed := []string{"deleted", "moved", "edited", "mode.txt", "chosen", "copy moved", "copy deleted", "quiet"}
	for _, name := range changed {
		writeFileVFS(t, ctx, a.fs, 1, name, []byte("old"))
	}
	syncAllNodes(t, ctx, nodes)
	for _, n := range nodes {
		for _, name := range append(slices.Clone(changed), "new") {
			if name != "new" {
				ino, err := n.fs.LookupPath("/" + name)
				must(err)
				must(n.fs.Truncate(ctx, ino.Ino, 0))
				_, err = n.fs.WriteAt(ctx, ino.Ino, []byte(name+" of "+n.name), 0)
				must(err)
				n.fs.CloseFile(ino.Ino)
			} else {
				writeFileVFS(t, ctx, n.fs, 1, name, []byte(name+" of "+n.name))
			}
		}
	}
	_, err = a.fs.Mkdir(1, "dir", 0o755)
	must(err)
	writeFileVFS(t, ctx, b.fs, 1, "dir", []byte("dir of bb"))
	syncAllNodes(t, ctx, nodes)
	assertAllNodesIdentical(t, ctx, nodes)
	copies := make(map[string]string)
	for _, c := range a.fs.SyncConflicts() {
		copies[strings.TrimPrefix(c.PrimaryPath, "/")] = strings.TrimPrefix(c.Path, "/")
	}
	if len(copies) != len(changed)+2 {
		t.Fatalf("%v", copies)
	}

	must(a.fs.Unlink(1, "deleted"))
	must(a.fs.Rename(1, "moved", 1, "elsewhere"))
	must(a.fs.Unlink(1, "new"))
	if n, err := a.fs.LookupPath("/dir"); err != nil || n.Kind != meta.KindDir {
		must(a.fs.Unlink(1, "dir"))
	} else {
		must(a.fs.Rmdir(1, "dir"))
	}
	edited, err := a.fs.LookupPath("/" + copies["edited"])
	must(err)
	_, err = a.fs.WriteAt(ctx, edited.Ino, []byte("EDITED"), 0)
	must(err)
	a.fs.CloseFile(edited.Ino)
	mode, err := a.fs.LookupPath("/" + copies["mode.txt"])
	must(err)
	perm := uint32(0o600)
	must(a.fs.SetAttr(mode.Ino, &perm, nil))
	must(a.fs.Rename(1, copies["chosen"], 1, "chosen"))
	must(a.fs.Rename(1, copies["copy moved"], 1, "moved copy"))
	must(a.fs.Unlink(1, copies["copy deleted"]))

	want := files(a.fs)
	if want[copies["deleted"]] == "" || want[copies["moved"]] == "" || want[copies["new"]] == "" || want[copies["dir"]] == "" || !strings.HasPrefix(want[copies["edited"]], "EDITED") {
		t.Fatalf("%v", want)
	}
	syncAllNodes(t, ctx, nodes)
	syncAllNodes(t, ctx, nodes)
	for _, n := range nodes {
		if got := files(n.fs); !maps.Equal(got, want) {
			t.Errorf("%s has\n%v\nwant\n%v", n.name, got, want)
		}
		if n := n.fs.SyncConflicts(); len(n) != 1 || n[0].PrimaryPath != "/quiet" {
			t.Errorf("conflicts %+v", n)
		}
		for name, private := range map[string]bool{"mode.txt": false, copies["mode.txt"]: true} {
			if ino, err := n.fs.LookupPath("/" + name); err != nil || (ino.Mode&0o777 == 0o600) != private {
				t.Errorf("%s: %s: %+v %v", n.name, name, ino, err)
			}
		}
	}

	// They are independent of each other from now on.
	must(b.fs.Unlink(1, "elsewhere"))
	must(b.fs.Unlink(1, "edited"))
	delete(want, "elsewhere")
	delete(want, "edited")
	b.restart(t, 0, 0, 0, 0)
	syncAllNodes(t, ctx, nodes)
	for _, n := range nodes {
		if got := files(n.fs); !maps.Equal(got, want) {
			t.Errorf("%s has\n%v\nwant\n%v", n.name, got, want)
		}
	}
}

// Mounts that make the same file at the same time have one file. Programs that have it open notice nothing.
func TestTheSameFileInSeveralMounts(t *testing.T) {
	ctx := context.Background()
	cloud, err := store.NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	start := time.Date(2026, 12, 16, 15, 0, 0, 0, time.UTC)
	var nodes []*vfsSyncNode
	for i, name := range []string{"aa", "bb", "cc"} {
		nodes = append(nodes, newVFSSyncNode(t, name, cloud, [32]byte{1}, start.Add(time.Duration(i)*time.Second), 0, 0, 0, 0))
	}
	names := []string{"key", "edited", "deleted", "moved", "mode", "replaced", "open", "being written"}
	inos := make(map[string]int64)
	for _, n := range nodes {
		for _, name := range names {
			inos[n.name+name] = writeFileVFS(t, ctx, n.fs, 1, name, []byte("same")).Ino
		}
		_, err := n.fs.Symlink(1, "link", "target")
		must(err)
	}
	// Somebody is changing it when the machines hear of each other.
	_, err = nodes[0].fs.WriteAt(ctx, inos["aabeing written"], []byte("S"), 0)
	must(err)
	is := func(want map[string]string) {
		t.Helper()
		for _, n := range nodes {
			entries, err := n.fs.ReadDir(1)
			must(err)
			got := make(map[string]string)
			for _, e := range entries {
				if e.Inode.Kind == meta.KindFile {
					got[e.Name] = string(readFileByPathVFS(t, ctx, n.fs, "/"+e.Name))
				} else if e.Inode.Kind == meta.KindSymlink {
					got[e.Name] = "-> " + e.Inode.Target
				}
			}
			if !maps.Equal(got, want) {
				t.Errorf("%s has\n%q\nwant\n%q", n.name, got, want)
			}
			if c := n.fs.SyncConflicts(); len(c) > 0 {
				t.Errorf("%s: %+v", n.name, c)
			}
		}
		if t.Failed() {
			t.FailNow()
		}
	}
	nodes[0].fs.CloseFile(inos["aabeing written"])
	syncAllNodes(t, ctx, nodes)
	syncAllNodes(t, ctx, nodes)
	want := map[string]string{"link": "-> target", "being written": "Same"}
	for _, name := range names[:len(names)-1] {
		want[name] = "same"
	}
	delete(want, "being written")
	for _, n := range nodes {
		// That one has become a different file on the first machine, before it knew of the others.
		for _, c := range n.fs.SyncConflicts() {
			if !strings.HasPrefix(c.Path, "/being written") {
				t.Errorf("%s: %+v", n.name, c)
			}
		}
		for _, name := range names[:len(names)-1] {
			if e, err := n.fs.LookupPath("/" + name); err != nil || e.Ino != inos[n.name+name] {
				t.Errorf("%s: %s was replaced: %+v %v", n.name, name, e, err)
			}
		}
	}
	var others []string
	for _, c := range nodes[0].fs.SyncConflicts() {
		others = append(others, c.Path)
	}
	for _, p := range append(others, "/being written") {
		must(nodes[0].fs.Unlink(1, strings.TrimPrefix(p, "/")))
	}
	syncAllNodes(t, ctx, nodes)
	is(want)

	edit := func(n *vfsSyncNode, name, content string) {
		e, err := n.fs.LookupPath("/" + name)
		must(err)
		must(n.fs.Truncate(ctx, e.Ino, 0))
		_, err = n.fs.WriteAt(ctx, e.Ino, []byte(content), 0)
		must(err)
		n.fs.CloseFile(e.Ino)
	}
	for i, n := range nodes { // each on another machine
		name := []string{"edited", "key", "open"}[i]
		edit(n, name, "by "+n.name)
		want[name] = "by " + n.name
	}
	must(nodes[1].fs.Unlink(1, "deleted"))
	delete(want, "deleted")
	must(nodes[2].fs.Rename(1, "moved", 1, "elsewhere"))
	delete(want, "moved")
	want["elsewhere"] = "same"
	writeFileVFS(t, ctx, nodes[0].fs, 1, "new", []byte("new"))
	must(nodes[0].fs.Rename(1, "new", 1, "replaced"))
	want["replaced"] = "new"
	mode := uint32(0o600)
	e, err := nodes[1].fs.LookupPath("/mode")
	must(err)
	must(nodes[1].fs.SetAttr(e.Ino, &mode, nil))
	nodes[2].restart(t, 0, 0, 0, 0)
	syncAllNodes(t, ctx, nodes)
	syncAllNodes(t, ctx, nodes)
	is(want)
	for _, n := range nodes {
		if e, err := n.fs.LookupPath("/mode"); err != nil || e.Mode&0o777 != 0o600 {
			t.Errorf("%s: %+v %v", n.name, e, err)
		}
	}
}

// Another file can have the name that a copy would get, which then has a number in it. It keeps that name
// when the other file goes.
func TestNumberedConflictCopiesInAMount(t *testing.T) {
	ctx := context.Background()
	cloud, err := store.NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 12, 16, 15, 0, 0, 0, time.UTC)
	var nodes []*vfsSyncNode
	for i, name := range []string{"aa", "bb", "cc"} {
		nodes = append(nodes, newVFSSyncNode(t, name, cloud, [32]byte{1}, start.Add(time.Duration(i)*time.Second), 0, 0, 0, 0))
	}
	writeFileVFS(t, ctx, nodes[0].fs, 1, "edited.txt", []byte("old"))
	syncAllNodes(t, ctx, nodes)
	for _, n := range nodes[:2] {
		ino, err := n.fs.LookupPath("/edited.txt")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := n.fs.WriteAt(ctx, ino.Ino, []byte("edited by "+n.name), 0); err != nil {
			t.Fatal(err)
		}
		n.fs.CloseFile(ino.Ino)
		writeFileVFS(t, ctx, n.fs, 1, "new.txt", []byte("new by "+n.name))
	}
	syncAllNodes(t, ctx, nodes[:2])
	conflicts := nodes[0].fs.SyncConflicts()
	for _, c := range conflicts {
		writeFileVFS(t, ctx, nodes[2].fs, 1, strings.TrimPrefix(c.Path, "/"), []byte("of cc")) // who has not seen them
	}
	syncAllNodes(t, ctx, nodes)
	assertAllNodesIdentical(t, ctx, nodes)
	if len(conflicts) != 2 || len(nodes[0].fs.SyncConflicts()) != 2 {
		t.Fatalf("%v", conflicts)
	}
	for i, remove := range []func(f *FS, name string) error{
		func(f *FS, name string) error { return f.Unlink(1, name) },
		func(f *FS, name string) error { return f.Rename(1, name, 1, "elsewhere") },
	} {
		if got := string(readFileByPathVFS(t, ctx, nodes[0].fs, conflicts[i].Path)); got != "of cc" {
			t.Fatalf("%q", got)
		}
		if err := remove(nodes[0].fs, strings.TrimPrefix(conflicts[i].Path, "/")); err != nil {
			t.Fatal(err)
		}
	}
	want := vfsTreeDigest(t, ctx, nodes[0].fs)
	syncAllNodes(t, ctx, nodes)
	for _, n := range nodes {
		if got := vfsTreeDigest(t, ctx, n.fs); got != want {
			t.Errorf("%s has\n%s\nwant\n%s", n.name, got, want)
		}
	}
}
