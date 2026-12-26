package vfs

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/store"
)

// This is TestEverythingTogether of the package dirsync for a vault that is mounted on several machines.
// The users change the same files at the same time; the connection breaks; mounts end and start again.
//
//   - What a user has written and nobody has changed or deleted since is still there.
//   - Without changes, all machines have the same. What one user does alone comes out exactly like that.

// breakingStore loses its connection after a number of requests. A negative number stands for never.
type breakingStore struct {
	*store.LocalDir
	mu   sync.Mutex
	left int
}

var errBroken = errors.New("no connection")

func (s *breakingStore) allow(requests int) {
	s.mu.Lock()
	s.left = requests
	s.mu.Unlock()
}

func (s *breakingStore) use() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.left == 0 {
		return errBroken
	}
	s.left--
	return nil
}

func (s *breakingStore) PutPack(ctx context.Context, id string, b []byte) (string, error) {
	if err := s.use(); err != nil {
		return "", err
	}
	return s.LocalDir.PutPack(ctx, id, b)
}

func (s *breakingStore) PutObject(ctx context.Context, p string, b []byte) (string, error) {
	if err := s.use(); err != nil {
		return "", err
	}
	return s.LocalDir.PutObject(ctx, p, b)
}

func (s *breakingStore) GetRange(ctx context.Context, id string, off, n int64) ([]byte, error) {
	if err := s.use(); err != nil {
		return nil, err
	}
	return s.LocalDir.GetRange(ctx, id, off, n)
}

func (s *breakingStore) ListObjects(ctx context.Context, p string) ([]store.SnapshotInfo, error) {
	if err := s.use(); err != nil {
		return nil, err
	}
	return s.LocalDir.ListObjects(ctx, p)
}

type mountsTogether struct {
	t     *testing.T
	r     *rand.Rand
	nodes []*vfsSyncNode
	links []*breakingStore
	n     int
	alive map[string]string // content that must still be somewhere -> who wrote it where
	dead  map[string]bool
	log   []string

	conflicts int
}

func (w *mountsTogether) must(err error) {
	w.t.Helper()
	if err != nil {
		w.t.Fatal(err)
	}
}

// tree returns what a user sees.
func (w *mountsTogether) tree(n *vfsSyncNode) map[string]string {
	w.t.Helper()
	out := make(map[string]string)
	var walk func(ino int64, dir string)
	walk = func(ino int64, dir string) {
		entries, err := n.fs.ReadDir(ino)
		w.must(err)
		for _, e := range entries {
			if dir == "" && e.Name == ".snapshots" {
				continue
			}
			p := dir + "/" + e.Name
			switch e.Inode.Kind {
			case meta.KindDir:
				out[p] = fmt.Sprintf("%o directory", e.Inode.Mode&0o777)
				walk(e.Inode.Ino, p)
			case meta.KindSymlink:
				out[p] = "link to " + e.Inode.Target
			default:
				b, err := readAllVFS(w.t.Context(), n.fs, e.Inode.Ino, e.Inode.Size, 64*1024)
				if err != nil {
					w.t.Fatalf("%s: read %s: %v", n.name, p, err)
				}
				out[p] = fmt.Sprintf("%o %s", e.Inode.Mode&0o777, b)
			}
		}
	}
	walk(1, "")
	return out
}

func contentOf(what string) (string, bool) {
	_, c, _ := strings.Cut(what, " ")
	return c, strings.HasPrefix(c, "content ")
}

func (w *mountsTogether) gone(tree map[string]string, p string) {
	for q, what := range tree {
		if c, ok := contentOf(what); ok && (q == p || strings.HasPrefix(q, p+"/")) {
			delete(w.alive, c)
			w.dead[c] = true
		}
	}
}

func (w *mountsTogether) content(where string) []byte {
	w.n++
	c := fmt.Sprintf("content %d %s", w.n, strings.Repeat(fmt.Sprint(w.n), w.r.IntN(2000)))
	w.alive[c] = where
	return []byte(c)
}

// everywhere is what programs do that make the same file on several machines, before they hear of each other.
func (w *mountsTogether) everywhere() {
	name := []string{"x", "y", "z.txt", "same.txt"}[w.r.IntN(4)]
	b := w.content("/" + name)
	written := false
	for _, n := range w.nodes {
		if _, err := n.fs.LookupPath("/" + name); err == nil || w.r.IntN(6) == 0 {
			continue
		}
		w.log = append(w.log, n.name+": the same as others: "+name)
		e, err := n.fs.CreateFile(1, name, []uint32{0o644, 0o600}[w.r.IntN(2)])
		w.must(err)
		_, err = n.fs.WriteAt(w.t.Context(), e.Ino, b, 0)
		w.must(err)
		n.fs.CloseFile(e.Ino)
		written = true
	}
	if !written {
		delete(w.alive, string(b))
	}
}

func (w *mountsTogether) change(n *vfsSyncNode) {
	r, ctx := w.r, w.t.Context()
	n.advance(time.Duration(r.IntN(3)) * time.Millisecond)
	tree := w.tree(n)
	var files, dirs []string
	for _, p := range slices.Sorted(maps.Keys(tree)) {
		if strings.HasSuffix(tree[p], "directory") {
			dirs = append(dirs, p)
		} else {
			files = append(files, p)
		}
	}
	pick := func(from []string) string {
		if len(from) == 0 {
			return ""
		}
		return from[r.IntN(len(from))]
	}
	dir := ""
	if r.IntN(3) > 0 {
		dir = pick(dirs)
	}
	ino := func(p string) int64 {
		if p == "" || p == "/" {
			return 1
		}
		e, err := n.fs.LookupPath(p)
		if err != nil {
			w.t.Fatalf("%s: %s: %v", n.name, p, err)
		}
		return e.Ino
	}
	name := []string{"x", "y", "z.txt"}[r.IntN(3)]
	if r.IntN(2) == 0 {
		w.n++
		name = fmt.Sprintf("%s%d", n.name, w.n)
	}
	target := dir + "/" + name
	say := func(format string, args ...any) {
		w.log = append(w.log, n.name+": "+fmt.Sprintf(format, args...))
	}
	write := func(ino int64, b []byte) {
		_, err := n.fs.WriteAt(ctx, ino, b, 0)
		w.must(err)
		n.fs.CloseFile(ino)
	}
	create := func(p string) {
		b := w.content(n.name + ":" + p)
		e, err := n.fs.CreateFile(ino(path.Dir(p)), path.Base(p), 0o644)
		w.must(err)
		write(e.Ino, b)
	}
	switch k := r.IntN(27); {
	case k >= 25: // another name, or a new file that gets its name like that
		if p := pick(files); p != "" && tree[target] == "" {
			say("ln %s %s", p, target)
			_, err := n.fs.Link(ino(dir), name, ino(p))
			w.must(err)
			if r.IntN(2) == 0 {
				say("delete %s", p)
				w.must(n.fs.Unlink(ino(path.Dir(p)), path.Base(p)))
			}
		}
	case k < 6:
		if tree[target] == "" {
			say("create %s", target)
			create(target)
		}
	case k < 10: // edit in place
		if p := pick(files); p != "" && !strings.HasPrefix(tree[p], "link") {
			say("edit %s", p)
			w.gone(tree, p)
			w.must(n.fs.Truncate(ctx, ino(p), 0))
			write(ino(p), w.content(n.name+":"+p))
		}
	case k < 12: // or by replacing it
		if p := pick(files); p != "" {
			say("save %s", p)
			w.gone(tree, p)
			tmp := path.Join(path.Dir(p), "saving")
			create(tmp)
			w.must(n.fs.Rename(ino(path.Dir(p)), "saving", ino(path.Dir(p)), path.Base(p)))
		}
	case k < 14:
		if tree[target] == "" {
			say("mkdir %s", target)
			_, err := n.fs.Mkdir(ino(dir), name, 0o755)
			w.must(err)
		}
	case k < 18: // rename or move, sometimes over something else
		p := pick(append(files, dirs...))
		if p == "" || dir == p || strings.HasPrefix(dir, p+"/") || target == p {
			return
		}
		if over, isDir := tree[target], strings.HasSuffix(tree[p], "directory"); over != "" && (isDir || strings.HasSuffix(over, "directory")) {
			return
		}
		say("move %s -> %s", p, target)
		w.gone(tree, target)
		w.must(n.fs.Rename(ino(path.Dir(p)), path.Base(p), ino(dir), name))
	case k < 20:
		p := pick(files)
		if r.IntN(3) == 0 {
			p = pick(dirs)
		}
		if p != "" {
			say("delete %s", p)
			w.gone(tree, p)
			_, err := n.fs.RemovePath(p, true)
			w.must(err)
		}
	case k == 20:
		if tree[target] == "" {
			say("link %s", target)
			_, err := n.fs.Symlink(ino(dir), name, "x")
			w.must(err)
		}
	case k == 21:
		if p := pick(append(files, dirs...)); p != "" && !strings.HasPrefix(tree[p], "link") {
			mode := []uint32{0o644, 0o600, 0o755, 0o700}[r.IntN(4)]
			say("chmod %o %s", mode, p)
			w.must(n.fs.SetAttr(ino(p), &mode, nil))
		}
	case k == 22:
		_, _, _ = n.fs.Evict("/")
	default:
		say("start again")
		n.restart(w.t, 0, 0, 0, 0)
	}
}

// sync may fail only if the connection breaks.
func (w *mountsTogether) sync(i, requests int) *SyncReport {
	w.t.Helper()
	w.links[i].allow(requests)
	rep, err := w.nodes[i].fs.SyncNow(w.t.Context(), true)
	w.links[i].allow(-1)
	if err != nil {
		if requests < 0 || !errors.Is(err, errBroken) {
			w.t.Fatalf("%s: %v", w.nodes[i].name, err)
		}
		w.log = append(w.log, w.nodes[i].name+" lost the connection")
		return nil
	}
	w.log = append(w.log, w.nodes[i].name+" synced")
	return rep
}

func (w *mountsTogether) settle() {
	w.t.Helper()
	for round := 0; ; round++ {
		moved := 0
		for i := range w.nodes {
			rep := w.sync(i, -1)
			moved += rep.PulledOps + rep.PushedOps
		}
		if moved == 0 {
			break
		}
		if round == 10 {
			w.t.Fatal("the machines do not come to rest")
		}
	}
	want := w.tree(w.nodes[0])
	for p := range want {
		if strings.Contains(p, "(conflict-") {
			w.conflicts++
		}
	}
	here := make(map[string]bool)
	for _, c := range w.nodes[0].fs.SyncConflicts() {
		a, _ := contentOf(want[c.Path])
		if b, ok := contentOf(want[c.PrimaryPath]); ok && a == b {
			w.t.Errorf("%s is the same as its file", c.Path)
		}
	}
	for _, what := range want {
		if c, ok := contentOf(what); ok {
			here[c] = true
			if w.alive[c] == "" && !w.dead[c] {
				w.t.Errorf("content that nobody wrote: %.40q", c)
			}
		}
	}
	for _, n := range w.nodes[1:] {
		w.compare(n.name+" and "+w.nodes[0].name, w.tree(n), want)
	}
	for c, where := range w.alive {
		if !here[c] {
			w.t.Errorf("%.20q, written to %s, is lost", c, where)
		}
	}
	if w.t.Failed() {
		w.t.FailNow()
	}
}

func (w *mountsTogether) compare(what string, got, want map[string]string) {
	w.t.Helper()
	var diff []string
	for _, t := range []struct {
		sign string
		a, b map[string]string
	}{{"-", want, got}, {"+", got, want}} {
		for p, c := range t.a {
			if t.b[p] != c {
				diff = append(diff, fmt.Sprintf("%s %s: %.40s", t.sign, p, c))
			}
		}
	}
	if len(diff) > 0 {
		slices.Sort(diff)
		w.t.Fatalf("%s:\n%s", what, strings.Join(diff, "\n"))
	}
}

func TestMountsTogether(t *testing.T) {
	seeds, rounds := 8, 15
	if testing.Short() {
		seeds, rounds = 3, 8
	}
	first := uint64(1)
	if s := os.Getenv("HOLLOW_TEST_SEEDS"); s != "" { // "<first> <count> <rounds>"
		if _, err := fmt.Sscan(s, &first, &seeds, &rounds); err != nil {
			t.Fatal(err)
		}
	}
	var conflicts atomic.Int64
	t.Cleanup(func() {
		if !t.Failed() && !testing.Short() && conflicts.Load() == 0 {
			t.Error("the users never got in each other's way")
		}
	})
	for seed := first; seed < first+uint64(seeds); seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			r := rand.New(rand.NewPCG(seed, 6))
			w := &mountsTogether{t: t, r: r, alive: map[string]string{}, dead: map[string]bool{}}
			defer func() {
				if t.Failed() {
					t.Logf("history:\n  %s", strings.Join(w.log, "\n  "))
				}
			}()
			cloud, err := store.NewLocalDir(t.TempDir(), 0)
			w.must(err)
			start := time.Date(2026, 12, 16, 15, 0, 0, 0, time.UTC)
			for i := range 2 + r.IntN(2) {
				w.links = append(w.links, &breakingStore{LocalDir: cloud, left: -1})
				w.nodes = append(w.nodes, newVFSSyncNode(t, strings.Repeat(string(rune('a'+i)), 2), w.links[i], [32]byte{1}, start.Add(time.Duration(r.IntN(2000))*time.Millisecond), 0, 0, 0, 0))
			}
			for range rounds {
				for range 1 + r.IntN(4) {
					if r.IntN(3) == 0 {
						w.everywhere()
					}
					i := r.IntN(len(w.nodes))
					for range r.IntN(8) {
						w.change(w.nodes[i])
					}
					requests := -1
					if r.IntN(3) == 0 {
						requests = r.IntN(8)
					}
					w.sync(i, requests)
				}
				w.settle()

				n := w.nodes[r.IntN(len(w.nodes))]
				for range 1 + r.IntN(6) {
					w.change(n)
				}
				want := w.tree(n)
				w.log = append(w.log, n.name+" was alone")
				w.settle()
				w.compare("only "+n.name+" has changed anything", w.tree(n), want)
			}
			conflicts.Add(int64(w.conflicts))
		})
	}
}
