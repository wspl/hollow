package dirsync

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"maps"
	"math/rand/v2"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/store"
	hsync "github.com/wspl/hollow/internal/sync"
)

// The other random tests vary one thing each. Here, everything happens to the same folders: several of
// them on every machine, synced and backed up; users who change the same files on two machines; renames,
// links, permissions, ignore rules, and files that cannot be read; a connection that breaks; processes that
// die. Three things must be true whatever happens:
//
//   - What a user has written and nobody has changed or deleted since is still there.
//   - Without changes, all machines have the same. What one user does alone comes out exactly like that.
//   - A backup gives back what was there.

// togetherRun tells the child process what to do in a pass.
type togetherRun struct {
	Device, Cloud, Data string
	Folders             []FolderConfig
	Steps               int // changes and commits until it dies; negative: it does not
	Requests            int // until the connection breaks; negative: it does not
	Now                 int64
	Checkpoint          bool // after the pass, and all journals that are in it go
}

// The clock of a virtual machine can jump back by a second, and then the newest backup looks like an old one.
var togetherStart = time.Now()

func togetherNow() int64 { return togetherStart.UnixNano() + int64(time.Since(togetherStart)) }

type togetherResult struct {
	Report *SyncReport
	Error  string
}

// breakingCloud loses its connection after a number of requests.
type breakingCloud struct {
	*faultyCloud
	mu   sync.Mutex
	left int
}

func (c *breakingCloud) use() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.left == 0 {
		return errOffline
	}
	c.left--
	return nil
}

func (c *breakingCloud) PutPack(ctx context.Context, id string, b []byte) (string, error) {
	if err := c.use(); err != nil {
		return "", err
	}
	return c.faultyCloud.PutPack(ctx, id, b)
}

func (c *breakingCloud) PutObject(ctx context.Context, p string, b []byte) (string, error) {
	if err := c.use(); err != nil {
		return "", err
	}
	return c.faultyCloud.PutObject(ctx, p, b)
}

func (c *breakingCloud) GetRange(ctx context.Context, id string, off, n int64) ([]byte, error) {
	if err := c.use(); err != nil {
		return nil, err
	}
	return c.faultyCloud.GetRange(ctx, id, off, n)
}

func (c *breakingCloud) ListObjects(ctx context.Context, p string) ([]store.SnapshotInfo, error) {
	if err := c.use(); err != nil {
		return nil, err
	}
	return c.faultyCloud.ListObjects(ctx, p)
}

// TestTogetherProcess is not a test: TestEverythingTogether runs it in processes of their own.
func TestTogetherProcess(t *testing.T) {
	raw := os.Getenv("HOLLOW_TEST_TOGETHER")
	if raw == "" {
		t.Skip("only runs as a child process")
	}
	var run togetherRun
	if err := json.Unmarshal([]byte(raw), &run); err != nil {
		t.Fatal(err)
	}
	if run.Steps >= 0 {
		stepHook = func() {
			if run.Steps--; run.Steps < 0 {
				os.Exit(crashExitCode)
			}
		}
	}
	l, err := store.NewLocalDir(run.Cloud, 0)
	if err != nil {
		t.Fatal(err)
	}
	cfg := DefaultConfig(run.Data, [32]byte{1})
	cfg.DeviceID = run.Device
	cfg.NowFn = func() time.Time { return time.Unix(0, run.Now).Add(time.Since(togetherStart)) }
	cfg.placeBatchBytes = 60_000
	cfg.TargetPackSize = 256 << 10
	hsync.MaxJournalOps = 4
	var res togetherResult
	m, err := NewManager(cfg, &breakingCloud{faultyCloud: &faultyCloud{LocalDir: l}, left: run.Requests}, run.Folders)
	if err == nil {
		res.Report, err = m.SyncOnce(context.Background(), SyncOptions{})
		if err == nil && run.Checkpoint {
			if _, err = m.WriteCheckpoint(context.Background()); err == nil {
				_, _, err = m.eng.PruneObsoleteJournals(context.Background(), 0)
			}
		}
		if err == nil {
			err = m.checkDirModes()
		}
		_ = m.Close()
	}
	if err != nil {
		res.Error = err.Error()
	}
	out, err := json.Marshal(res)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(run.Data, "result.json"), out, 0o644); err != nil {
		t.Fatal(err)
	}
}

// checkDirModes looks for directories that are said to have the permissions they have in the vault, and do
// not. Here, no folder had any directory when it was joined.
func (m *Manager) checkDirModes() error {
	if runtime.GOOS == "windows" {
		return nil
	}
	for id, fs := range m.states {
		for rel, b := range fs.baseline {
			if strings.HasPrefix(b.HeadRev, "mode ") && b.HeadRev != dirRevPending && b.HeadRev != dirRev(b.Mode) {
				return fmt.Errorf("%s: %s has %o, but %s", id, rel, b.Mode, b.HeadRev)
			}
		}
	}
	return nil
}

// togetherMachine is a machine with synced folders, the same as on the others, and backups of its own.
type togetherMachine struct {
	id, root, data string
	folders        []FolderConfig
}

func (m *togetherMachine) dir(folder string) string { return filepath.Join(m.root, folder) }

type together struct {
	t        *testing.T
	r        *rand.Rand
	cloud    string
	machines []*togetherMachine
	n        int
	fixed    bool              // the rules stay: files that were excluded on other machines would come back
	alive    map[string]string // content that must still be somewhere -> who wrote it where
	dead     map[string]bool   // content that a user has changed or deleted
	log      history
}

var togetherSynced = []string{"docs", "code"}

func newTogether(t *testing.T, r *rand.Rand, machines int) *together {
	w := &together{t: t, r: r, cloud: t.TempDir(), alive: map[string]string{}, dead: map[string]bool{}}
	for i := range machines {
		m := &togetherMachine{id: string(rune('a' + i)), root: openAfter(t, t.TempDir()), data: t.TempDir()}
		for _, name := range togetherSynced {
			m.folders = append(m.folders, FolderConfig{ID: name, LocalDir: m.dir(name), RemotePrefix: "/" + name, Mode: ModeBidirectional})
		}
		for _, only := range []bool{false, true} {
			name := map[bool]string{false: "kept", true: "archive"}[only]
			m.folders = append(m.folders, FolderConfig{ID: name + "-" + m.id, LocalDir: m.dir(name), RemotePrefix: "/backups/" + name + "-" + m.id,
				Mode: ModeBackup, BackupPolicy: PolicyMirror, AutoSnapshot: true, SnapshotOnly: only})
		}
		for _, f := range m.folders {
			if err := os.Mkdir(f.LocalDir, 0o755); err != nil {
				t.Fatal(err)
			}
		}
		w.machines = append(w.machines, m)
	}
	return w
}

// paths returns what is in a folder, except for what belongs to hollow.
func (w *together) paths(root string) (files, dirs []string) {
	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			w.t.Fatal(err)
		}
		switch {
		case p == root || d.Name() == FolderMarkerName || d.Name() == rulesFileName:
			return nil
		case d.Name() == stagingDirName:
			return filepath.SkipDir
		case d.IsDir():
			dirs = append(dirs, p)
		default:
			files = append(files, p)
		}
		return nil
	})
	return files, dirs
}

func (w *together) must(err error) {
	w.t.Helper()
	if err != nil {
		w.t.Fatal(err)
	}
}

// contents returns the contents of all files at or below p.
func (w *together) contents(p string) (out []string) {
	_ = filepath.WalkDir(p, func(p string, d fs.DirEntry, err error) error {
		if err == nil && d.Type().IsRegular() && d.Name() != FolderMarkerName && d.Name() != rulesFileName {
			b, err := os.ReadFile(p)
			w.must(err)
			out = append(out, string(b))
		}
		return nil
	})
	return out
}

// gone notes that a user has replaced or deleted what is at p.
func (w *together) gone(p string) {
	for _, c := range w.contents(p) {
		delete(w.alive, c)
		w.dead[c] = true
	}
}

func (w *together) write(p string, note bool) {
	w.n++
	content := fmt.Sprintf("content %d\n%s", w.n, noise(w.n, w.r.IntN(30_000)))
	w.must(os.WriteFile(p+".swp", []byte(content), 0o644))
	w.must(os.Rename(p+".swp", p))
	if note {
		w.alive[content] = p
	}
}

// writable opens the directories on the way to p for a user who wants to change something there, and
// returns a function that closes them again.
func (w *together) writable(ps ...string) func() {
	var opened []string
	for _, p := range ps {
		for _, dir := range []string{p, filepath.Dir(p)} { // a directory that moves has to be writable itself
			if fi, err := os.Lstat(dir); err == nil && fi.IsDir() && fi.Mode()&0o200 == 0 {
				w.must(os.Chmod(dir, fi.Mode().Perm()|0o200))
				opened = append(opened, dir)
			}
		}
	}
	return func() {
		for _, dir := range opened {
			if fi, err := os.Lstat(dir); err == nil && fi.IsDir() { // unless it has moved: then it stays open
				w.must(os.Chmod(dir, 0o555))
			}
		}
	}
}

// everywhere is what programs do that make the same file on several machines, before they hear of each other.
func (w *together) everywhere() {
	r := w.r
	folder := togetherSynced[r.IntN(len(togetherSynced))]
	name := []string{"n0", "n1", "same.txt", "d/same"}[r.IntN(4)]
	w.n++
	content := fmt.Sprintf("content %d\n%s", w.n, noise(w.n, r.IntN(30_000)))
	for _, m := range w.machines {
		p := filepath.Join(m.dir(folder), filepath.FromSlash(name))
		if r.IntN(6) == 0 || !notThere(p) {
			continue
		}
		if dir := filepath.Dir(p); notThere(dir) {
			w.must(os.Mkdir(dir, 0o755))
		} else if fi, err := os.Lstat(dir); err != nil || !fi.IsDir() {
			continue
		}
		w.log.add("%s: the same as others: %s/%s", m.id, folder, name)
		done := w.writable(p)
		w.must(os.WriteFile(p, []byte(content), []os.FileMode{0o644, 0o600}[r.IntN(2)]))
		done()
		w.alive[content] = p
	}
}

// checkNoTwins looks for conflict copies that are the same as their file.
func (w *together) checkNoTwins() {
	w.t.Helper()
	l, err := store.NewLocalDir(w.cloud, 0)
	w.must(err)
	m := w.machines[0]
	mgr, err := NewManager(DefaultConfig(m.data, [32]byte{1}), l, m.folders)
	w.must(err)
	defer mgr.Close()
	proj := mgr.eng.Project()
	for _, c := range proj.Conflicts {
		if file := proj.ByPath[c.PrimaryPath]; file != nil && file.Kind == c.Kind && c.Kind != meta.KindDir && file.ContentHash == c.ContentHash {
			w.t.Fatalf("%s is the same as its file", c.Path)
		}
	}
}

// change makes a random change on a machine, in one of its synced folders or backups.
func (w *together) change(m *togetherMachine) {
	r := w.r
	folder := togetherSynced[r.IntN(len(togetherSynced))]
	synced := true
	if r.IntN(4) == 0 {
		folder, synced = []string{"kept", "archive"}[r.IntN(2)], false
	}
	root := m.dir(folder)
	files, dirs := w.paths(root)
	pick := func(from []string) string {
		if len(from) == 0 {
			return ""
		}
		return from[r.IntN(len(from))]
	}
	parent := root
	if len(dirs) > 0 && r.IntN(4) > 0 {
		parent = pick(dirs)
	}
	names := []string{"n0", "n1", "n2", "N1", "a.skip", "ünï", "with space", "x.log"} // they come back, on all machines
	if runtime.GOOS != "windows" {
		names = append(names, `back\slash`, "trailing.", "con")
	}
	fresh := func() string {
		if r.IntN(2) == 0 {
			if p := filepath.Join(parent, names[r.IntN(len(names))]); notThere(p) {
				return p
			}
		}
		w.n++
		return filepath.Join(parent, fmt.Sprintf("%s%d", m.id, w.n))
	}
	say := func(format string, args ...any) {
		w.log.add("%s: %s", m.id, strings.ReplaceAll(fmt.Sprintf(format, args...), m.root+string(filepath.Separator), ""))
	}
	move := func(p, to string) {
		defer w.writable(p, to)()
		say("move %s -> %s", p, to)
		w.must(os.Rename(p, to))
	}
	switch k := r.IntN(30); {
	case k < 8: // new file
		p := fresh()
		defer w.writable(p)()
		say("create %s", p)
		w.write(p, synced)
	case k < 13: // edit
		if p := pick(files); p != "" {
			fi, err := os.Lstat(p)
			w.must(err)
			if !fi.Mode().IsRegular() {
				return
			}
			defer w.writable(p)()
			say("edit %s", p)
			w.gone(p)
			w.write(p, synced)
		}
	case k < 16:
		p := fresh()
		defer w.writable(p)()
		say("mkdir %s", p)
		w.must(os.Mkdir(p, 0o755))
	case k < 20: // rename or move
		p := pick(append(files, dirs...))
		if p == "" || parent == p || strings.HasPrefix(parent, p+string(filepath.Separator)) {
			return
		}
		move(p, fresh())
	case k == 20: // to the other synced folder
		if p := pick(append(files, dirs...)); p != "" && synced {
			other := togetherSynced[1-slices.Index(togetherSynced, folder)]
			w.n++
			move(p, filepath.Join(m.dir(other), fmt.Sprintf("%s%d", m.id, w.n)))
		}
	case k == 21: // only the case of the name changes
		if p := pick(append(files, dirs...)); p != "" {
			name := filepath.Base(p)
			to := filepath.Join(filepath.Dir(p), strings.ToUpper(name))
			if to == p {
				to = filepath.Join(filepath.Dir(p), strings.ToLower(name))
			}
			if strings.EqualFold(filepath.Ext(p), ".log") || strings.EqualFold(filepath.Ext(p), ".skip") {
				return // a file that is excluded elsewhere can be in the way
			}
			a, _ := os.Lstat(p)
			if b, err := os.Lstat(to); to != p && (err != nil || os.SameFile(a, b)) {
				move(p, to)
			}
		}
	case k < 24:
		p := pick(append(files, files...))
		if r.IntN(4) == 0 {
			p = pick(dirs)
		}
		if p == "" {
			return
		}
		defer w.writable(p)()
		say("delete %s", p)
		w.gone(p)
		w.openBelow(p)
		w.must(os.RemoveAll(p))
	case k == 24: // a file becomes a directory, or the other way round
		p := pick(append(files, dirs...))
		if p == "" {
			return
		}
		fi, err := os.Lstat(p)
		w.must(err)
		defer w.writable(p)()
		say("replace %s", p)
		w.gone(p)
		w.openBelow(p)
		w.must(os.RemoveAll(p))
		if fi.IsDir() {
			w.write(p, synced)
		} else {
			w.must(os.Mkdir(p, 0o755))
			w.write(filepath.Join(p, "inside"), synced)
		}
	case k == 25:
		if runtime.GOOS == "windows" {
			return
		}
		p := fresh()
		defer w.writable(p)()
		target := []string{"n0", "../n1", "/nowhere", "ünï"}[r.IntN(4)]
		say("link %s -> %s", p, target)
		w.must(os.Symlink(target, p))
	case k == 26 && !w.fixed: // the rules change
		p := filepath.Join(root, rulesFileName)
		rules := [][]string{nil, {"*.skip"}, {"*.log"}, {"*.skip", "*.log"}}[r.IntN(4)]
		say("ignore %v", rules)
		w.must(os.WriteFile(p, []byte(strings.Join(rules, "\n")), 0o644))
	default: // permissions
		if runtime.GOOS == "windows" {
			return
		}
		p, modes := pick(files), []os.FileMode{0o644, 0o600, 0o755, 0o444}
		if r.IntN(2) == 0 {
			p, modes = pick(dirs), []os.FileMode{0o755, 0o700, 0o775, 0o555}
		}
		if fi, err := os.Lstat(p); err != nil || fi.Mode()&fs.ModeSymlink != 0 {
			return
		}
		mode := modes[r.IntN(len(modes))]
		say("chmod %o %s", mode, p)
		w.must(os.Chmod(p, mode))
	}
}

// openBelow makes everything below p deletable.
func (w *together) openBelow(p string) {
	_ = filepath.WalkDir(p, func(p string, d fs.DirEntry, err error) error {
		if err == nil && d.IsDir() {
			_ = os.Chmod(p, 0o755)
		}
		return nil
	})
}

func notThere(p string) bool {
	_, err := os.Lstat(p)
	return os.IsNotExist(err)
}

// pass runs a pass on a machine. The report is nil if the process died or the connection broke.
func (w *together) pass(m *togetherMachine, steps, requests int) *SyncReport {
	w.t.Helper()
	raw, err := json.Marshal(togetherRun{m.id, w.cloud, m.data, m.folders, steps, requests, togetherNow(), w.r.IntN(6) == 0})
	w.must(err)
	result := filepath.Join(m.data, "result.json")
	_ = os.Remove(result)
	cmd := exec.Command(os.Args[0], "-test.run=^TestTogetherProcess$")
	cmd.Env = append(os.Environ(), "HOLLOW_TEST_TOGETHER="+string(raw))
	out, err := cmd.CombinedOutput()
	if cmd.ProcessState.ExitCode() == crashExitCode {
		w.log.add("%s died before step %d", m.id, steps)
		return nil
	}
	if err != nil {
		w.t.Fatalf("%s: %v\n%s", m.id, err, out)
	}
	b, err := os.ReadFile(result)
	w.must(err)
	var res togetherResult
	w.must(json.Unmarshal(b, &res))
	if res.Error != "" {
		if requests < 0 || !strings.Contains(res.Error, errOffline.Error()) {
			w.t.Fatalf("%s: %s", m.id, res.Error)
		}
		w.log.add("%s lost the connection after %d requests", m.id, requests)
		return nil
	}
	for _, f := range res.Report.Folders {
		if f.Error != "" || len(f.Missed) > 0 {
			w.t.Fatalf("%s: %s: %s %v", m.id, f.FolderID, f.Error, f.Missed)
		}
	}
	w.log.add("%s synced", m.id)
	return res.Report
}

// tree returns what a synced folder has to have on all machines. Permissions are part of it.
func (w *together) tree(root string) map[string]string {
	out := make(map[string]string)
	files, dirs := w.paths(root)
	for _, p := range append(files, dirs...) {
		rel, _ := filepath.Rel(root, p)
		fi, err := os.Lstat(p)
		w.must(err)
		var what string
		switch {
		case fi.IsDir():
			what = "directory"
		case fi.Mode().IsRegular():
			b, err := os.ReadFile(p)
			w.must(err)
			what = string(b)
		default:
			what, err = os.Readlink(p)
			w.must(err)
			out[filepath.ToSlash(rel)] = "link to " + what
			continue
		}
		if runtime.GOOS != "windows" {
			what = fmt.Sprintf("%o %s", fi.Mode().Perm(), what)
		}
		out[filepath.ToSlash(rel)] = what
	}
	return out
}

// shared is tree without what the rules of the folder leave out. A directory with nothing else in it is
// marked, because it can be on one machine only.
func (w *together) shared(root string) map[string]string {
	out := w.tree(root)
	raw, _ := os.ReadFile(filepath.Join(root, rulesFileName))
	excluded := make(map[string]bool)
	for p := range out {
		for part := p; part != "."; part = path.Dir(part) {
			for _, rule := range strings.Fields(string(raw)) {
				if ok, _ := path.Match(rule, path.Base(part)); ok {
					delete(out, p)
					excluded[path.Dir(p)] = true
				}
			}
		}
	}
	dirs := slices.Collect(maps.Keys(out))
	sortPathsDeepFirst(dirs)
	kept := make(map[string]bool)
	for _, p := range dirs {
		if (excluded[p] || kept[p]) && !slices.ContainsFunc(dirs, func(q string) bool {
			return path.Dir(q) == p && !strings.HasPrefix(out[q], onlyExcluded)
		}) {
			out[p] = onlyExcluded + out[p]
			kept[path.Dir(p)] = true
		}
	}
	out[rulesFileName] = string(raw)
	return out
}

const onlyExcluded = "only excluded files in "

// sameTree compares what shared returns for two machines.
func sameTree(a, b map[string]string) bool {
	for _, t := range [][2]map[string]string{{a, b}, {b, a}} {
		for p, what := range t[0] {
			other, there := t[1][p]
			what, left := strings.CutPrefix(what, onlyExcluded)
			if (left || strings.HasPrefix(other, onlyExcluded)) && strings.HasSuffix(what, "directory") && strings.HasSuffix(other, "directory") {
				continue // it is not synced, and so are its permissions
			}
			if other = strings.TrimPrefix(other, onlyExcluded); other != what && (there || !left) {
				return false
			}
		}
	}
	return true
}

func brief(tree map[string]string) string {
	var sb strings.Builder
	for _, p := range slices.Sorted(maps.Keys(tree)) {
		what, _, _ := strings.Cut(tree[p], "\n")
		fmt.Fprintf(&sb, "    %s: %s\n", p, what)
	}
	return sb.String()
}

// settle lets all machines sync without disturbance until none has anything to do.
func (w *together) settle() {
	w.t.Helper()
	for round := 0; ; round++ {
		busy := false
		for _, m := range w.machines {
			rep := w.pass(m, -1, -1)
			for _, f := range rep.Folders {
				busy = busy || f.Mode == ModeBidirectional && f.DidAnything()
			}
			busy = busy || rep.PushedOps > 0
		}
		if !busy {
			break
		}
		if round == 12 {
			w.t.Fatal("the machines do not come to rest")
		}
	}
	for _, name := range togetherSynced {
		want := w.shared(w.machines[0].dir(name))
		for _, m := range w.machines[1:] {
			if got := w.shared(m.dir(name)); !sameTree(got, want) {
				w.t.Fatalf("%s is not the same on %s and %s:\n%s\n%s\n%s", name, w.machines[0].id, m.id, brief(want), brief(got), w.books(name))
			}
		}
	}
	for _, m := range w.machines {
		for _, name := range togetherSynced {
			if left, _ := os.ReadDir(filepath.Join(m.dir(name), stagingDirName)); len(left) > 0 {
				w.t.Fatalf("%s: %s: left in the staging directory: %v", m.id, name, left)
			}
		}
	}
}

// books returns what the vault and the machines think is in a synced folder, for a failed test.
func (w *together) books(folder string) string {
	l, err := store.NewLocalDir(w.cloud, 0)
	w.must(err)
	var sb strings.Builder
	for i, m := range w.machines {
		mgr, err := NewManager(DefaultConfig(m.data, [32]byte{1}), l, m.folders)
		w.must(err)
		if i == 0 {
			_, err := mgr.eng.Pull(context.Background())
			w.must(err)
			sb.WriteString("in the vault:\n")
			in := extractRemoteSubtree(mgr.eng.Project(), "/"+folder)
			for _, p := range slices.Sorted(maps.Keys(in)) {
				fmt.Fprintf(&sb, "    %q %.6s %s %o\n", p, in[p].ObjID, in[p].HeadOpID, in[p].Mode)
			}
		}
		fmt.Fprintf(&sb, "in the books of %s:\n", m.id)
		in, err := mgr.state.LoadBaseline(folder)
		w.must(err)
		for _, p := range slices.Sorted(maps.Keys(in)) {
			fmt.Fprintf(&sb, "    %q %.6s %s %o\n", p, in[p].ObjID, in[p].HeadRev, in[p].Mode)
		}
		_ = mgr.Close()
	}
	return sb.String()
}

// checkNothingLost looks for everything that nobody has changed or deleted.
func (w *together) checkNothingLost() {
	w.t.Helper()
	here := make(map[string]bool)
	for _, m := range w.machines { // what is ignored may be on one of them only
		for _, name := range togetherSynced {
			for _, c := range w.contents(m.dir(name)) {
				here[c] = true
				if _, ok := w.alive[c]; !ok && !w.dead[c] && strings.HasPrefix(c, "content ") { // and not rules
					w.t.Fatalf("%s has content that nobody wrote: %.60q", m.id, c)
				}
			}
		}
	}
	for c, p := range w.alive {
		if !here[c] {
			what, _, _ := strings.Cut(c, "\n")
			w.t.Errorf("%s, written to %s, is lost", what, p)
		}
	}
	if w.t.Failed() {
		w.t.FailNow()
	}
}

// checkBackups compares the backups that a pass has just made with the folders.
func (w *together) checkBackups(m *togetherMachine) {
	w.t.Helper()
	rep := w.pass(m, -1, -1)
	l, err := store.NewLocalDir(w.cloud, 0)
	w.must(err)
	cfg := DefaultConfig(m.data, [32]byte{1})
	cfg.DeviceID = m.id
	mgr, err := NewManager(cfg, l, m.folders)
	w.must(err)
	defer mgr.Close()
	for _, f := range rep.Folders {
		if f.Mode != ModeBackup {
			continue
		}
		snaps, err := mgr.ListBackupSnapshots(context.Background(), f.RemotePrefix)
		w.must(err)
		if len(snaps) == 0 {
			w.t.Fatalf("%s: no snapshot of %s", m.id, f.FolderID)
		}
		newest := slices.MaxFunc(snaps, func(a, b hsync.BackupSnapshotSummary) int { return cmp.Compare(a.CreatedNS, b.CreatedNS) })
		dir := openAfter(w.t, w.t.TempDir())
		if _, err := mgr.RestoreBackupSnapshot(context.Background(), newest.ID, dir); err != nil {
			w.t.Fatal(err)
		}
		got, want := w.tree(dir), w.shared(f.LocalDir)
		delete(want, rulesFileName)
		if !sameTree(got, want) {
			w.t.Fatalf("%s: the backup of %s has\n%s\nwant\n%s", m.id, f.FolderID, brief(got), brief(want))
		}
	}
}

func TestEverythingTogether(t *testing.T) {
	seeds, rounds := 6, 10
	if testing.Short() {
		seeds, rounds = 2, 6
	}
	first := uint64(1)
	if s := os.Getenv("HOLLOW_TEST_SEEDS"); s != "" { // "<first> <count> <rounds>"
		if _, err := fmt.Sscan(s, &first, &seeds, &rounds); err != nil {
			t.Fatal(err)
		}
	}
	for seed := first; seed < first+uint64(seeds); seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			r := rand.New(rand.NewPCG(seed, 5))
			w := newTogether(t, r, 2+r.IntN(2))
			defer func() {
				if t.Failed() {
					t.Logf("history:\n  %s", strings.Join(w.log, "\n  "))
				}
			}()
			w.settle() // directories that are there when a folder is joined keep their permissions
			for range rounds {
				// All of them at once, with everything that can go wrong.
				for range 1 + r.IntN(4) {
					if r.IntN(3) == 0 {
						w.everywhere()
					}
					m := w.machines[r.IntN(len(w.machines))]
					for range r.IntN(8) {
						w.change(m)
					}
					steps, requests := -1, -1
					switch r.IntN(4) {
					case 0:
						steps = r.IntN(40)
					case 1:
						requests = r.IntN(12)
					}
					w.pass(m, steps, requests)
				}
				w.settle()
				w.checkNothingLost()
				w.checkNoTwins()

				// One user alone: the others get exactly what he has.
				m := w.machines[r.IntN(len(w.machines))]
				w.fixed = true
				for range 1 + r.IntN(6) {
					w.change(m)
				}
				w.fixed = false
				want := make(map[string]map[string]string)
				for _, name := range togetherSynced {
					want[name] = w.shared(m.dir(name))
				}
				w.log.add("%s was alone", m.id)
				w.checkBackups(m)
				w.settle()
				for _, name := range togetherSynced {
					if strings.Contains(brief(want[name]), "(case-conflict-") {
						continue // a name that this machine has made up; the file gets its own when it is free
					}
					if got := w.shared(m.dir(name)); !sameTree(got, want[name]) {
						t.Fatalf("%s: only %s has changed anything, and %s is now\n%s\nwant\n%s\n%s", name, m.id, name, brief(got), brief(want[name]), w.books(name))
					}
				}
				w.checkNothingLost()
			}
		})
	}
}
