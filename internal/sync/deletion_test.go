package hsync

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"
)

// peers are devices that exchange their changes in memory.
type peers []*Engine

func newPeers(names ...string) peers {
	var p peers
	for _, n := range names {
		p = append(p, NewEngine(EngineConfig{DeviceID: n}, nil))
	}
	return p
}

// sync gives everybody what the others have done since the last time.
func (p peers) sync() {
	for _, from := range p {
		for _, op := range from.pendingOps {
			for _, to := range p {
				to.State.Apply(op)
				to.clock.Observe(op.HLC)
			}
		}
		from.pendingOps = nil
	}
}

// write gives a file new content, which is its name in the tests.
func write(e *Engine, id, content string) {
	e.LocalPutContent(id, nil, 0o644, int64(len(content)), 0, []ExtentRef{{Length: int64(len(content)), BlobHash: content}})
}

func (p peers) expect(t *testing.T, want ...string) {
	t.Helper()
	p.sync()
	for _, e := range p {
		var got []string
		for path, pe := range e.Project().ByPath {
			if path == "/" {
				continue
			}
			for _, ex := range pe.Extents {
				path += "=" + ex.BlobHash
			}
			got = append(got, path)
		}
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Fatalf("%s sees\n  %s\nwant\n  %s", e.DeviceID(), strings.Join(got, "\n  "), strings.Join(want, "\n  "))
		}
	}
}

// An edit wins over a deletion. What else was deleted must stay so when the file or directory that is
// back because of the edit moves on.
func TestMovesDoNotUndoDeletions(t *testing.T) {
	p := newPeers("a", "b", "c")
	a, b, c := p[0], p[1], p[2]
	dir, _ := a.LocalCreateDir(RootObjID, "dir", 0o755)
	sub, _ := a.LocalCreateDir(dir, "sub", 0o755)
	gone, _ := a.LocalCreateDir(sub, "gone", 0o755)
	ids := make(map[string]string)
	for parent, names := range map[string][]string{dir: {"one", "two"}, sub: {"edited", "three"}, gone: {"four"}} {
		for _, name := range names {
			ids[name], _, _ = a.LocalCreateAndPutFile(parent, name, 0o644, 1, 0, []ExtentRef{{Length: 1, BlobHash: name}})
		}
	}
	p.expect(t, "/dir", "/dir/sub", "/dir/sub/gone", "/dir/one=one", "/dir/two=two", "/dir/sub/edited=edited", "/dir/sub/three=three", "/dir/sub/gone/four=four")

	a.LocalDelete(dir)
	write(b, ids["edited"], "v2")
	p.expect(t, "/dir", "/dir/sub", "/dir/sub/edited=v2")
	c.LocalMove([]string{dir}, RootObjID, "moved")
	p.expect(t, "/moved", "/moved/sub", "/moved/sub/edited=v2")
	b.LocalMove([]string{sub}, RootObjID, "sub")
	p.expect(t, "/moved", "/sub", "/sub/edited=v2")

	// All of a deleted directory comes back if somebody takes it out of the trash.
	a.LocalDelete(sub)
	p.expect(t, "/moved")
	b.LocalMove([]string{sub}, RootObjID, "again")
	p.expect(t, "/moved", "/again", "/again/edited=v2")
}

// What is moved into a directory while that is deleted elsewhere is not deleted with it.
func TestDeletionsCoverOnlyWhatWasThere(t *testing.T) {
	for name, move := range map[string]func(e *Engine, dir, file, target string) []string{
		"file": func(e *Engine, dir, file, target string) []string {
			e.LocalMove([]string{file}, target, "f")
			return []string{"/project", "/project/deep", "/target", "/target/f=f", "/project/deep/g=g"}
		},
		"directory": func(e *Engine, dir, file, target string) []string {
			e.LocalMove([]string{dir}, target, "p")
			return []string{"/target", "/target/p", "/target/p/f=f", "/target/p/deep", "/target/p/deep/g=g"}
		},
	} {
		t.Run(name, func(t *testing.T) {
			p := newPeers("a", "b")
			a, b := p[0], p[1]
			target, _ := a.LocalCreateDir(RootObjID, "target", 0o755)
			dir, _ := a.LocalCreateDir(RootObjID, "project", 0o755)
			deep, _ := a.LocalCreateDir(dir, "deep", 0o755)
			create := func(parent, name string) string {
				id, _, _ := a.LocalCreateAndPutFile(parent, name, 0o644, 1, 0, []ExtentRef{{Length: 1, BlobHash: name}})
				return id
			}
			f := create(dir, "f")
			create(deep, "g")
			create(target, "old")
			p.expect(t, "/target", "/target/old=old", "/project", "/project/f=f", "/project/deep", "/project/deep/g=g")
			a.LocalDelete(target)
			want := move(b, dir, f, target)
			p.expect(t, want...)
			// The same after the directory has moved on.
			a.LocalMove([]string{target}, RootObjID, "moved")
			for i := range want {
				want[i] = strings.Replace(want[i], "/target", "/moved", 1)
			}
			p.expect(t, want...)
		})
	}
}

// One of two versions of a file is deleted, with the file, on the machine that has only this one.
func TestDeletedVersionsStayDeletedAfterMoves(t *testing.T) {
	p := newPeers("a", "b", "c")
	a, b, c := p[0], p[1], p[2]
	f, _, _ := a.LocalCreateAndPutFile(RootObjID, "f", 0o644, 1, 0, []ExtentRef{{Length: 1, BlobHash: "v1"}})
	p.expect(t, "/f=v1")
	write(b, f, "by b")
	write(c, f, "by c")
	b.LocalDelete(f)
	p.expect(t, "/f=by c")
	a.LocalMove([]string{f}, RootObjID, "g")
	p.expect(t, "/g=by c")
	write(b, f, "v3")
	p.expect(t, "/g=v3")
}

// Of files with the same name, all but one get another. Editing them does not change who has which.
func TestConflictNamesStay(t *testing.T) {
	p := newPeers("a", "b")
	a, b := p[0], p[1]
	fa, _, _ := a.LocalCreateAndPutFile(RootObjID, "f", 0o644, 1, 0, []ExtentRef{{Length: 1, BlobHash: "a1"}})
	fb, _, _ := b.LocalCreateAndPutFile(RootObjID, "f", 0o644, 1, 0, []ExtentRef{{Length: 1, BlobHash: "b1"}})
	p.sync()
	names := func() map[string]string {
		out := make(map[string]string)
		for path, pe := range a.Project().ByPath {
			out[pe.ObjID] = path
		}
		return out
	}
	want := names()
	if len(want) != 3 || want[fa] == want[fb] {
		t.Fatalf("%v", want)
	}
	for _, id := range []string{fa, fb, fa, fb} {
		write(b, id, "edit of "+id)
		p.sync()
		if got := names(); !maps.Equal(got, want) {
			t.Fatalf("%v, before %v", got, want)
		}
	}
}

// A file that really has a name like those of conflict copies keeps it when there is such a copy.
func TestMadeUpNamesGiveWay(t *testing.T) {
	// The order of the names matters: "f" comes before the name of its copy, "f.txt" after it.
	for _, ext := range []string{"", ".txt"} {
		for copied, made := range map[string]func(p peers) string{ // what name the copy gets
			"of another file": func(p peers) string {
				id := create(p[1], RootObjID, "f"+ext, "loser")
				p.sync()
				return "f (conflict-b-" + shortObj(id) + ")" + ext
			},
			"of another version": func(p peers) string {
				id := create(p[0], RootObjID, "f"+ext, "old")
				p.sync()
				heads := p[1].ActiveHeadIDs(id)
				for i, content := range map[int]string{1: "loser", 2: "winner"} {
					if i == 2 {
						p[2].clock.Observe(HLC{PhysMS: time.Now().Add(time.Hour).UnixMilli(), Device: "b"})
					}
					p[i].LocalPutContent(id, heads, 0o644, 5, 0, []ExtentRef{{Length: 5, BlobHash: content}})
				}
				op := p[1].pendingOps[len(p[1].pendingOps)-1]
				return fmt.Sprintf("f (conflict-b-%d)%s", op.ID.Seq, ext)
			},
		} {
			for _, content := range []string{"loser", "something else"} {
				t.Run(fmt.Sprintf("%s, f%s, %s", copied, ext, content), func(t *testing.T) {
					p := newPeers("a", "b", "c")
					name := made(p)
					real := create(p[0], RootObjID, name, content)
					p.sync()
					if copied == "of another file" {
						p[2].clock.Observe(p[0].clock.Tick())
						create(p[2], RootObjID, "f"+ext, "winner") // the last one gets the name
						p.sync()
					}
					for _, opt := range []ProjectionOptions{{}, {CaseInsensitive: true, WindowsNames: true}} {
						proj := p[1].ProjectWith(opt)
						if pe := proj.ByPath["/"+name]; pe == nil || pe.ObjID != real || pe.IsConflictCopy {
							t.Errorf("%s is %+v", name, pe)
						}
						if len(proj.ByPath) != 4 || len(proj.Conflicts) != 1 {
							t.Errorf("%d entries, %d of them copies", len(proj.ByPath), len(proj.Conflicts))
						}
						if pe := proj.ByPath["/f"+ext]; pe == nil || pe.Extents[0].BlobHash != "winner" {
							t.Errorf("f%s is %+v", ext, pe)
						}
					}
				})
			}
		}
	}
}

// A directory was deleted, and is there only because somebody has changed a file in it at the same time. It
// stays when that file goes.
func TestDirectoryStaysWithoutTheFileThatSavedIt(t *testing.T) {
	for _, how := range []string{"deleted", "moved", "with its directory"} {
		t.Run(how, func(t *testing.T) {
			p := newPeers("a", "b", "c")
			a, b, c := p[0], p[1], p[2]
			dir, _ := a.LocalCreateDir(RootObjID, "dir", 0o755)
			sub, _ := a.LocalCreateDir(dir, "sub", 0o755)
			gone, _ := a.LocalCreateDir(dir, "gone", 0o755)
			file, _, _ := a.LocalCreateAndPutFile(sub, "file", 0o644, 1, 0, []ExtentRef{{Length: 1, BlobHash: "1"}})
			a.LocalCreateAndPutFile(gone, "old", 0o644, 1, 0, []ExtentRef{{Length: 1, BlobHash: "old"}})
			a.LocalCreateAndPutFile(sub, "old", 0o644, 1, 0, []ExtentRef{{Length: 1, BlobHash: "old"}})
			p.sync()
			a.LocalDelete(dir)
			write(b, file, "2")
			p.sync()
			b.LocalCreateAndPutFile(RootObjID, "dir", 0o644, 1, 0, []ExtentRef{{Length: 1, BlobHash: "new"}})
			p.expect(t, "/dir=new", "/dir (conflict-a-"+shortObj(dir)+")", "/dir (conflict-a-"+shortObj(dir)+")/sub", "/dir (conflict-a-"+shortObj(dir)+")/sub/file=2")
			switch how {
			case "deleted":
				c.KeepParents(file)
				c.LocalDelete(file)
				p.expect(t, "/dir=new", "/dir (conflict-a-"+shortObj(dir)+")", "/dir (conflict-a-"+shortObj(dir)+")/sub")
			case "moved":
				c.KeepParents(file)
				c.LocalMove([]string{file}, RootObjID, "file")
				p.expect(t, "/dir=new", "/dir (conflict-a-"+shortObj(dir)+")", "/dir (conflict-a-"+shortObj(dir)+")/sub", "/file=2")
			case "with its directory":
				c.KeepParents(sub)
				c.LocalDelete(sub)
				p.expect(t, "/dir=new", "/dir (conflict-a-"+shortObj(dir)+")")
			}
			// It is an ordinary directory now.
			b.LocalDelete(dir)
			if how == "moved" {
				p.expect(t, "/dir=new", "/file=2")
			} else {
				p.expect(t, "/dir=new")
			}
			if n := len(a.pendingOps); n != 0 {
				t.Fatal(n)
			}
		})
	}
}

// Two users have moved two directories into each other, and one of them was deleted later. It does not come
// back when something in the other one is deleted or replaced.
func TestDirectoriesThatWereInEachOther(t *testing.T) {
	p := newPeers("a", "b", "c")
	a, b, c := p[0], p[1], p[2]
	outer, _ := a.LocalCreateDir(RootObjID, "outer", 0o755) // the older one is shown as the outer one
	inner, _ := a.LocalCreateDir(RootObjID, "inner", 0o755)
	file := create(a, outer, "file", "1")
	create(a, outer, "other", "2")
	p.sync()
	b.LocalMove([]string{inner}, outer, "inner")
	a.clock.Observe(b.clock.Tick())
	a.LocalDelete(inner)
	c.clock.Observe(a.clock.Tick())
	c.LocalMove([]string{outer}, inner, "outer")
	p.expect(t, "/outer", "/outer/inner", "/outer/file=1", "/outer/other=2")
	b.KeepParents(inner)
	b.LocalDelete(inner)
	p.expect(t, "/outer", "/outer/file=1", "/outer/other=2")
	b.KeepParents(file)
	b.LocalDelete(file)
	p.expect(t, "/outer", "/outer/other=2")
}

// Something was deleted by one user and moved by another, and then its directory was deleted. It must not
// come back when the directory does.
func TestDeletedTwiceStaysDeleted(t *testing.T) {
	p := newPeers("a", "b", "c")
	a, b, c := p[0], p[1], p[2]
	dir, _ := a.LocalCreateDir(RootObjID, "dir", 0o755)
	file, _, _ := a.LocalCreateAndPutFile(dir, "file", 0o644, 1, 0, []ExtentRef{{Length: 1, BlobHash: "1"}})
	sub, _ := a.LocalCreateDir(dir, "sub", 0o755)
	a.LocalCreateAndPutFile(sub, "below", 0o644, 1, 0, []ExtentRef{{Length: 1, BlobHash: "below"}})
	other, _, _ := a.LocalCreateAndPutFile(dir, "other", 0o644, 1, 0, []ExtentRef{{Length: 1, BlobHash: "1"}})
	p.sync()
	b.LocalMove([]string{file}, dir, "moved")
	b.LocalMove([]string{sub}, dir, "moved sub")
	a.clock.Observe(b.clock.Tick()) // the deletions are later, even within the same millisecond
	a.LocalDelete(file)
	a.LocalDelete(sub)
	p.expect(t, "/dir", "/dir/moved=1", "/dir/moved sub", "/dir/other=1")
	b.LocalDelete(dir)
	write(a, other, "2")
	p.expect(t, "/dir", "/dir/other=2")
	n := len(c.LocalMove([]string{dir}, RootObjID, "DIR"))
	if n != 1 || len(c.pendingOps) != 3 {
		t.Fatalf("%d operations", len(c.pendingOps))
	}
	p.expect(t, "/DIR", "/DIR/other=2")
}

// Several versions of a file: each can be deleted or become a file of its own without touching the others.
func TestVersionsOfAFile(t *testing.T) {
	setup := func() (p peers, file string, heads []OpID) {
		p = newPeers("a", "b", "c", "d")
		file, _, _ = p[0].LocalCreateAndPutFile(RootObjID, "f", 0o644, 1, 0, []ExtentRef{{Length: 1, BlobHash: "0"}})
		p.sync()
		write(p[3], file, "same")
		write(p[0], file, "other")
		time.Sleep(2 * time.Millisecond) // the last one wins
		write(p[1], file, "same")
		p.sync()
		for _, h := range p[2].State.ActiveHeads(file) {
			heads = append(heads, h.OpID)
		}
		if len(heads) != 2 {
			t.Fatal(heads)
		}
		return p, file, heads
	}
	p, file, heads := setup()
	p.expect(t, "/f=same", fmt.Sprintf("/f (conflict-a-%d)=other", heads[1].Seq))
	p[2].LocalResolveConflict(file, heads[0]) // both that are the same
	p.expect(t, "/f=other")

	p, file, heads = setup()
	copied := fmt.Sprintf("f (conflict-a-%d)", heads[1].Seq)
	var ids []string
	for _, e := range p[1:3] { // two machines at the same time
		id, version, ok := e.DetachVersion(file, heads[1], RootObjID, copied)
		if !ok || version.Device != e.DeviceID() {
			t.Fatal(id, version, ok)
		}
		e.LocalDelete(file)
		ids = append(ids, id)
	}
	if ids[0] != ids[1] {
		t.Fatal(ids)
	}
	p.expect(t, "/"+copied+"=other")
	if c := p[0].Project().Conflicts; len(c) != 0 {
		t.Fatalf("%+v", c[0])
	}

	// An edit of the deleted one comes back on its own.
	p, file, heads = setup()
	p[1].DetachVersion(file, heads[1], RootObjID, copied)
	p[1].LocalDelete(file)
	write(p[0], file, "edited")
	p.expect(t, "/"+copied+"=other", "/f=edited")
}

// Taking the last file out of a deleted directory must not undo what others do with the directory.
func TestUndeleteTakesNothingBack(t *testing.T) {
	setup := func() (peers, string, string) {
		p := newPeers("a", "b", "c")
		dir, _ := p[0].LocalCreateDir(RootObjID, "dir", 0o755)
		file, _, _ := p[0].LocalCreateAndPutFile(dir, "file", 0o644, 1, 0, []ExtentRef{{Length: 1, BlobHash: "1"}})
		p.sync()
		p[0].LocalDelete(dir)
		write(p[1], file, "2")
		p.sync()
		return p, dir, file
	}
	take := func(e *Engine, file string) {
		e.KeepParents(file)
		e.LocalDelete(file)
	}
	p, dir, file := setup()
	p[1].LocalMove([]string{dir}, RootObjID, "renamed")
	take(p[2], file)
	p.expect(t, "/renamed")

	p, dir, file = setup()
	take(p[2], file)
	p[1].LocalMove([]string{dir}, RootObjID, "renamed")
	p.expect(t, "/renamed")

	// The deletion of a directory above it covers all that was there.
	p, dir, file = setup()
	above, _ := p[0].LocalCreateDir(RootObjID, "above", 0o755)
	p[0].LocalCreateAndPutFile(dir, "seen", 0o644, 1, 0, []ExtentRef{{Length: 1, BlobHash: "seen"}})
	p.sync()
	p[0].LocalMove([]string{dir}, above, "dir")
	p.expect(t, "/above", "/above/dir", "/above/dir/file=2", "/above/dir/seen=seen")
	p[0].LocalDelete(dir)
	write(p[1], file, "3")
	p.expect(t, "/above", "/above/dir", "/above/dir/file=3")
	p[0].LocalCreateAndPutFile(dir, "new", 0o644, 1, 0, []ExtentRef{{Length: 1, BlobHash: "new"}})
	p.sync()
	p[1].LocalDelete(above)
	take(p[2], file)
	p.expect(t, "/above", "/above/dir")
}

// A gc looks at one pack after the other and marks many of them. The files are the same all the time.
func TestGCReadsTheTreeOnce(t *testing.T) {
	e := NewEngine(EngineConfig{DeviceID: "a"}, nil)
	const packs = 2000
	for i := range packs {
		blob := fmt.Sprintf("blob%d", i)
		e.RegisterLocalPack(PackRecord{PackID: fmt.Sprintf("pack%d", i), Blobs: []BlobRecord{{Hash: blob, PackID: fmt.Sprintf("pack%d", i)}}})
		for j := range 10 {
			id, _, _ := e.LocalCreateAndPutFile(RootObjID, fmt.Sprintf("%d-%d", i, j), 0o644, 1, 0, []ExtentRef{{Length: 1, BlobHash: blob}})
			if i%2 == 0 {
				e.LocalDelete(id)
			}
		}
	}
	marked := 0
	for i := range packs {
		id := fmt.Sprintf("pack%d", i)
		if ok, _, _ := e.GCPackSafety(id, nil); ok {
			before := e.projectLocked(ProjectionOptions{})
			e.TombstonePack(id)
			marked++
			if e.projectLocked(ProjectionOptions{}) != before {
				t.Fatal("the tree is computed again after every pack")
			}
		}
	}
	if marked != packs/2 {
		t.Fatalf("%d packs", marked)
	}
}

// Resolving a conflict drops the version of one side with all that led to it.
func TestResolvedConflictsStayResolved(t *testing.T) {
	p := newPeers("a", "b")
	a, b := p[0], p[1]
	f, _, _ := a.LocalCreateAndPutFile(RootObjID, "f", 0o644, 1, 0, []ExtentRef{{Length: 1, BlobHash: "v1"}})
	p.expect(t, "/f=v1")
	for _, v := range []string{"b1", "b2", "b3"} {
		write(b, f, v)
	}
	write(a, f, "a1")
	write(a, f, "a2")
	p.sync()
	heads := a.ActiveHeadIDs(f)
	if len(heads) != 2 {
		t.Fatalf("%d versions", len(heads))
	}
	conflicts := maps.Clone(a.Project().ByPath)
	if len(conflicts) != 3 {
		t.Fatalf("%d entries", len(conflicts))
	}
	keep := a.State.ActiveHeads(f)[0].Extents[0].BlobHash
	a.LocalResolveConflict(f, heads[1])
	p.expect(t, "/f="+keep)
	write(b, f, "v2")
	p.expect(t, "/f=v2")

	// Two users keep different versions: nothing is lost.
	write(a, f, "a4")
	write(b, f, "b4")
	p.sync()
	heads = a.ActiveHeadIDs(f)
	a.LocalResolveConflict(f, heads[0])
	b.LocalResolveConflict(f, heads[1])
	p.sync()
	for _, e := range p {
		seen := make(map[string]bool)
		for _, pe := range e.Project().ByPath {
			for _, ex := range pe.Extents {
				seen[ex.BlobHash] = true
			}
		}
		if !seen["a4"] || !seen["b4"] {
			t.Fatalf("%s sees only %v", e.DeviceID(), seen)
		}
	}
}
