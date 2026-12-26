package hsync

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/wspl/hollow/internal/meta"
)

// create makes a file with a content, which is its name in the tests.
func create(e *Engine, dir, name, content string) string {
	id, _, _ := e.LocalCreateAndPutFile(dir, name, 0o644, int64(len(content)), 0, []ExtentRef{{Length: int64(len(content)), BlobHash: content}})
	return id
}

// at returns what a machine sees at a path.
func at(t *testing.T, e *Engine, path string) *ProjectedEntry {
	t.Helper()
	pe := e.Project().ByPath[path]
	if pe == nil {
		t.Fatalf("%s sees nothing at %s", e.DeviceID(), path)
	}
	return pe
}

func edit(t *testing.T, e *Engine, path, content string) {
	t.Helper()
	pe := at(t, e, path)
	e.LocalPutContent(pe.ObjID, []OpID{pe.HeadOpID}, 0o644, int64(len(content)), 0, []ExtentRef{{Length: int64(len(content)), BlobHash: content}}, pe.MergedObjIDs...)
}

func move(t *testing.T, e *Engine, path, name string) {
	t.Helper()
	e.LocalMove(ids(at(t, e, path)), RootObjID, name)
}

func ids(pe *ProjectedEntry) []string {
	if len(pe.MergedObjIDs) > 0 {
		return pe.MergedObjIDs
	}
	return []string{pe.ObjID}
}

func TestTwins(t *testing.T) {
	twins := func(t *testing.T, names ...string) peers {
		p := newPeers(names...)
		for _, e := range p {
			create(e, RootObjID, "f", "same")
		}
		p.expect(t, "/f=same")
		return p
	}

	t.Run("one is edited while the file is moved", func(t *testing.T) {
		for _, first := range []int{0, 1} { // whoever is later must not bring the old content back
			p := twins(t, "a", "b", "c")
			for i := range 2 {
				if i == first {
					edit(t, p[0], "/f", "new")
				} else {
					move(t, p[1], "/f", "g")
				}
			}
			p.expect(t, "/g=new")
		}
	})
	t.Run("edited twice", func(t *testing.T) {
		p := twins(t, "a", "b", "c")
		edit(t, p[0], "/f", "x")
		edit(t, p[1], "/f", "y")
		p.sync()
		if proj := p[2].Project(); len(proj.ByPath) != 3 || len(proj.Conflicts) != 1 {
			t.Errorf("%v", proj.Conflicts)
		}
		copied := p[2].Project().Conflicts[0]
		p[2].LocalResolveConflict(copied.ObjID, copied.HeadOpID, copied.MergedObjIDs...)
		p.expect(t, "/f="+at(t, p[2], "/f").Extents[0].BlobHash)
	})
	t.Run("deleted while it is edited", func(t *testing.T) {
		p := twins(t, "a", "b")
		p[0].LocalDelete(ids(at(t, p[0], "/f"))...)
		edit(t, p[1], "/f", "new")
		p.expect(t, "/f=new")
		p[0].LocalDelete(ids(at(t, p[0], "/f"))...)
		p.expect(t)
	})
	t.Run("another one that somebody has not seen", func(t *testing.T) {
		p := twins(t, "a", "b")
		edit(t, p[0], "/f", "new")
		create(p[1], RootObjID, "g", "same")
		move(t, p[1], "/g", "f2")
		p.expect(t, "/f=new", "/f2=same")
	})
	t.Run("one of them is a file of its own by now", func(t *testing.T) {
		// A machine with an older version shows two files, and its user gives one of them a name.
		p := twins(t, "a", "b")
		pe := at(t, p[0], "/f")
		p[1].LocalMove(pe.MergedObjIDs[1:2], RootObjID, "important")
		p.sync()
		edit := func(e *Engine) { // by somebody who has not seen that yet
			e.LocalPutContent(pe.ObjID, []OpID{pe.HeadOpID}, 0o644, 3, 0, []ExtentRef{{Length: 3, BlobHash: "new"}}, pe.MergedObjIDs...)
		}
		edit(p[0])
		p.expect(t, "/f=new", "/important=same")
	})
	t.Run("one of them has got something else by now", func(t *testing.T) {
		p := twins(t, "a", "b")
		pe := at(t, p[0], "/f")
		write(p[1], pe.MergedObjIDs[1], "of an older version") // which knows only one of the two
		p.sync()
		p[0].LocalPutContent(pe.ObjID, []OpID{pe.HeadOpID}, 0o644, 3, 0, []ExtentRef{{Length: 3, BlobHash: "new"}}, pe.MergedObjIDs...)
		p.sync()
		var got []string
		for _, pe := range p[0].Project().ByPath {
			if pe.Path != "/" {
				got = append(got, pe.Extents[0].BlobHash)
			}
		}
		slices.Sort(got)
		if !slices.Equal(got, []string{"new", "of an older version"}) {
			t.Errorf("%q", got)
		}
	})
	t.Run("the same edit, and then another one", func(t *testing.T) {
		p := newPeers("a", "b", "c")
		create(p[0], RootObjID, "f", "old")
		p.sync()
		for _, e := range p {
			edit(t, e, "/f", "same")
		}
		p.expect(t, "/f=same")
		edit(t, p[1], "/f", "new")
		p.expect(t, "/f=new")
	})
	t.Run("one of them has other versions", func(t *testing.T) {
		p := newPeers("a", "b", "c")
		id := create(p[0], RootObjID, "f", "old")
		p.sync()
		edit(t, p[0], "/f", "same")
		p[1].clock.Observe(p[0].clock.Tick())
		edit(t, p[1], "/f", "other") // which is newer, and would get the name otherwise
		p.sync()
		create(p[2], RootObjID, "f", "third")
		p.sync()
		create(p[1], RootObjID, "f", "same") // the last one gets the name
		p.sync()
		for _, e := range p {
			pe := at(t, e, "/f")
			if pe.ObjID != id || pe.Extents[0].BlobHash != "same" || len(pe.MergedObjIDs) != 2 || len(e.Project().ByPath) != 4 {
				t.Errorf("%+v among %d", pe, len(e.Project().ByPath))
			}
		}
	})
	t.Run("only some versions are the same", func(t *testing.T) {
		p := newPeers("a", "b")
		for _, name := range []string{"f", "g"} {
			create(p[0], RootObjID, name, "old "+name)
			p.sync()
			edit(t, p[0], "/"+name, "only "+name)
			edit(t, p[1], "/"+name, "same")
			p.sync()
		}
		move(t, p[0], "/g", "f")
		p.sync()
		contents := func(e *Engine) (out []string) {
			for path, pe := range e.Project().ByPath {
				if path != "/" {
					out = append(out, pe.Extents[0].BlobHash)
				}
			}
			slices.Sort(out)
			return out
		}
		if got := contents(p[1]); !slices.Equal(got, []string{"only f", "only g", "same"}) {
			t.Errorf("%q", got)
		}
		p[1].LocalDelete(ids(at(t, p[1], "/f"))...) // the other one still has all that it had
		p.sync()
		if got := contents(p[0]); !slices.Equal(got, []string{"only f", "same"}) {
			t.Errorf("%q", got)
		}
	})
	t.Run("in directories that are merged as well", func(t *testing.T) {
		p := newPeers("a", "b")
		for _, e := range p {
			dir, _ := e.LocalCreateDir(RootObjID, "d", 0o755)
			create(e, dir, "f", "same")
		}
		p.expect(t, "/d", "/d/f=same")
		edit(t, p[0], "/d/f", "new")
		p.expect(t, "/d", "/d/f=new")
	})
	t.Run("permissions", func(t *testing.T) {
		p := newPeers("a", "b")
		for i, e := range p {
			e.LocalCreateAndPutFile(RootObjID, "f", []uint32{0o600, 0o644}[i], 0, int64(1+i), nil)
		}
		p.expect(t, "/f")
		pe := at(t, p[0], "/f")
		p[0].LocalChmod(pe.ObjID, 0o400, 0, pe.MergedObjIDs...)
		p.expect(t, "/f")
		if pe := at(t, p[1], "/f"); pe.Mode != 0o400 {
			t.Errorf("%o", pe.Mode)
		}
		p[1].LocalDelete(pe.ObjID) // an older version shows two files
		p.expect(t, "/f")
		if pe := at(t, p[0], "/f"); pe.Mode != 0o400 {
			t.Errorf("%o", pe.Mode)
		}
	})
	t.Run("permissions when another version goes", func(t *testing.T) {
		p := newPeers("a", "b", "c")
		id := create(p[0], RootObjID, "f", "old")
		p.sync()
		edit(t, p[0], "/f", "same")
		edit(t, p[1], "/f", "other")
		p.sync()
		p[2].LocalCreateAndPutFile(RootObjID, "f", 0o600, 4, 0, []ExtentRef{{Length: 4, BlobHash: "same"}})
		p.sync()
		if pe := at(t, p[0], "/f"); pe.ObjID != id || pe.Mode != 0o600 {
			t.Errorf("%+v", pe)
		}
		c := p[0].Project().Conflicts[0]
		p[0].LocalResolveConflict(c.ObjID, c.HeadOpID, c.MergedObjIDs...)
		p.expect(t, "/f=same")
		if pe := at(t, p[0], "/f"); pe.Mode != 0o600 {
			t.Errorf("%+v", pe)
		}
	})
	t.Run("a name that Windows does not allow", func(t *testing.T) {
		p := newPeers("a", "b")
		for _, e := range p {
			create(e, RootObjID, "a:b", "same")
		}
		p.sync()
		if proj := p[0].ProjectWith(ProjectionOptions{WindowsNames: true, CaseInsensitive: true}); len(proj.ByPath) != 2 || len(proj.Conflicts) != 0 {
			t.Errorf("%v", proj.ByPath)
		}
	})
}

// Whatever several users do to files that are the same: everybody sees the same, no copy has a content that
// the file or another copy of it has, and nothing is lost that nobody has changed or deleted.
func TestTwinsAtRandom(t *testing.T) {
	seeds := 400
	if testing.Short() {
		seeds = 50
	}
	for seed := range uint64(seeds) {
		r := rand.New(rand.NewPCG(seed, 1))
		p := newPeers("a", "b", "c")
		var log []string
		alive := make(map[string]bool)
		n := 0
		fail := func(format string, args ...any) {
			t.Helper()
			t.Fatalf("seed %d: %s\n%q", seed, fmt.Sprintf(format, args...), log)
		}
		for range 12 {
			for range 1 + r.IntN(6) { // without knowing of each other
				e := p[r.IntN(len(p))]
				name := string("fg"[r.IntN(2)])
				proj := e.Project()
				var files []*ProjectedEntry
				for path, pe := range proj.ByPath {
					if path != "/" {
						files = append(files, pe)
					}
				}
				slices.SortFunc(files, func(a, b *ProjectedEntry) int { return strings.Compare(a.Path, b.Path) })
				if k := r.IntN(8); k < 3 || len(files) == 0 {
					if proj.ByPath["/"+name] != nil {
						continue
					}
					content := fmt.Sprintf("s%d", r.IntN(3))
					if k == 0 { // all of them at once
						for _, e := range p {
							if e.Project().ByPath["/"+name] == nil {
								create(e, RootObjID, name, content)
							}
						}
					} else {
						create(e, RootObjID, name, content)
					}
					alive[content] = true
					log = append(log, fmt.Sprintf("%s: create %s=%s", e.DeviceID(), name, content))
					continue
				}
				pe := files[r.IntN(len(files))]
				had := pe.Extents[0].BlobHash
				switch k := r.IntN(6); {
				case k < 3 && !pe.IsConflictCopy:
					content := fmt.Sprintf("s%d", r.IntN(3))
					if r.IntN(2) == 0 {
						n++
						content = fmt.Sprintf("only%d", n)
					}
					edit(t, e, pe.Path, content)
					delete(alive, had)
					alive[content] = true
					log = append(log, fmt.Sprintf("%s: edit %s: %s -> %s", e.DeviceID(), pe.Path, had, content))
				case k == 3 && !pe.IsConflictCopy && proj.ByPath["/"+name] == nil:
					move(t, e, pe.Path, name)
					log = append(log, fmt.Sprintf("%s: move %s=%s to %s", e.DeviceID(), pe.Path, had, name))
				case k == 4:
					if pe.ConflictKind == "content" {
						e.LocalResolveConflict(pe.ObjID, pe.HeadOpID, pe.MergedObjIDs...)
					} else {
						e.LocalDelete(ids(pe)...)
						for _, c := range proj.Conflicts { // they belong to the file, see Engine.DetachVersion
							if c.ObjID == pe.ObjID {
								delete(alive, c.Extents[0].BlobHash)
							}
						}
					}
					delete(alive, had)
					log = append(log, fmt.Sprintf("%s: delete %s=%s", e.DeviceID(), pe.Path, had))
				case k == 5:
					e.LocalChmod(pe.ObjID, 0o600, 0, pe.MergedObjIDs...)
				}
			}
			p.sync()
			log = append(log, "sync")
			seen := make(map[string]bool)
			first := p[0].Project()
			for path, pe := range first.ByPath {
				if pe.Kind == meta.KindDir {
					continue
				}
				seen[pe.Extents[0].BlobHash] = true
				for other, q := range first.ByPath {
					if (q.PrimaryPath == path || q.PrimaryPath != "" && q.PrimaryPath == pe.PrimaryPath) && other != path && q.ContentHash == pe.ContentHash {
						fail("%s and %s are the same", path, other)
					}
				}
			}
			for _, e := range p[1:] {
				proj := e.Project()
				if len(proj.ByPath) != len(first.ByPath) {
					fail("%s sees %d entries, not %d", e.DeviceID(), len(proj.ByPath), len(first.ByPath))
				}
				for path, pe := range first.ByPath {
					if q := proj.ByPath[path]; q == nil || q.ObjID != pe.ObjID || q.HeadOpID != pe.HeadOpID || q.Mode != pe.Mode || !slices.Equal(q.MergedObjIDs, pe.MergedObjIDs) {
						fail("%s sees %+v, not %+v", e.DeviceID(), q, pe)
					}
				}
			}
			for content := range alive {
				if !seen[content] {
					fail("%s is lost", content)
				}
			}
		}
	}
}
