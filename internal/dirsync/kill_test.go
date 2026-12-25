package dirsync

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"maps"
	"math/rand/v2"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/store"
	hsync "github.com/wspl/hollow/internal/sync"
)

// TestDaemonProcess is not a test: TestKilledDaemonsLoseNothing runs it in processes of their own.
func TestDaemonProcess(t *testing.T) {
	dir := os.Getenv("HOLLOW_TEST_DAEMON_DIR")
	if dir == "" {
		t.Skip("only runs as a child process")
	}
	cloud, err := store.NewLocalDir(os.Getenv("HOLLOW_TEST_DAEMON_CLOUD"), 0)
	if err != nil {
		t.Fatal(err)
	}
	cfg := DefaultConfig(os.Getenv("HOLLOW_TEST_DAEMON_DATA"), [32]byte{1})
	cfg.DeviceID = os.Getenv("HOLLOW_TEST_DAEMON_ID")
	cfg.ScanInterval = 60 * time.Millisecond
	cfg.Quiescence = 20 * time.Millisecond
	m, err := NewManager(cfg, cloud, bidi(dir))
	if err != nil {
		t.Fatal(err)
	}
	log.SetFlags(log.Ltime | log.Lmicroseconds)
	log.Print("started")
	t.Fatal(m.Run(context.Background(), SyncOptions{}, func(rep *SyncReport) {
		f := rep.Folders[0]
		log.Printf("pass: pulled %d, pushed %d, here +%d ~%d -%d mv%d, applied +%d -%d mv%d, conflicts %d, deferred %v", rep.PulledOps, rep.PushedOps,
			f.LocalCreated, f.LocalModified, f.LocalDeleted, f.LocalMoved, f.RemoteApplied, f.RemoteDeleted, f.RemoteMoved, f.Conflicts, f.DeferredLocked)
	}))
}

type killedDaemon struct {
	id, dir, data, cloud string
	cmd                  *exec.Cmd
	log                  bytes.Buffer
}

func (d *killedDaemon) start(t *testing.T) {
	t.Helper()
	d.cmd = exec.Command(os.Args[0], "-test.run=^TestDaemonProcess$")
	d.cmd.Env = append(os.Environ(), "HOLLOW_TEST_DAEMON_DIR="+d.dir, "HOLLOW_TEST_DAEMON_DATA="+d.data,
		"HOLLOW_TEST_DAEMON_CLOUD="+d.cloud, "HOLLOW_TEST_DAEMON_ID="+d.id)
	d.cmd.Stdout, d.cmd.Stderr = &d.log, &d.log
	if err := d.cmd.Start(); err != nil {
		t.Fatal(err)
	}
}

func (d *killedDaemon) kill() {
	_ = d.cmd.Process.Kill()
	_ = d.cmd.Wait()
}

// fileModes marks files with a special mode, after their content.
var fileModes = map[os.FileMode]string{0o755: " (executable)", 0o444: " (read-only)"}

// dirMark stands for a directory where files have their content.
func dirMark(mode os.FileMode) string {
	if mode == 0o755 || runtime.GOOS == "windows" {
		return ""
	}
	return fmt.Sprintf("directory %o", mode)
}

func isDirMark(content string) bool { return content == "" || strings.HasPrefix(content, "directory ") }

// lock makes the read-only directories of the model read-only, or writable for a moment. A user who
// changes something in them does the same.
func (m *treeModel) lock(on bool) {
	for p, c := range m.files {
		if c == dirMark(0o555) && c != "" {
			mode := os.FileMode(0o755)
			if on {
				mode = 0o555
			}
			_ = os.Chmod(m.abs(p), mode)
		}
	}
}

// treeModel is what a device's own part of the folder must look like: files with content, and
// directories with "".
type treeModel struct {
	r     *rand.Rand
	root  string // absolute path of the synced folder
	own   string // the directory in it that only this device changes
	files map[string]string
	n     int
	log   *history
}

// history is what happened in a run, for when it fails.
type history []string

func (h *history) add(format string, args ...any) {
	*h = append(*h, time.Now().Format("15:04:05.000000 ")+"* "+fmt.Sprintf(format, args...))
}

// retryBusy makes a change to the synced folder. Windows refuses it while somebody has the file
// open; programs then try again for a while.
func (h *history) retryBusy(change func() error) error {
	err := change()
	for deadline := time.Now().Add(10 * time.Second); isLockedFileErr(err) && time.Now().Before(deadline); err = change() {
		h.add("busy: %v", err)
		time.Sleep(20 * time.Millisecond)
	}
	return err
}

func (m *treeModel) pick(dirs bool) string {
	var c []string
	for p, content := range m.files {
		if isDirMark(content) == dirs {
			c = append(c, p)
		}
	}
	if len(c) == 0 {
		return ""
	}
	slices.Sort(c)
	return c[m.r.IntN(len(c))]
}

func (m *treeModel) abs(rel string) string { return filepath.Join(m.root, filepath.FromSlash(rel)) }

// step makes one random change on disk and in the model.
func (m *treeModel) step(t *testing.T) {
	t.Helper()
	must := func(change func() error) {
		if err := m.log.retryBusy(change); err != nil {
			got, _ := readTree(m.root)
			for p := range got {
				if !strings.HasPrefix(p, m.own) {
					delete(got, p)
				}
			}
			t.Fatalf("%v\n%s", err, treeDiff(got, m.files))
		}
	}
	m.lock(false)
	defer m.lock(true)
	dir := m.pick(true)
	if dir == "" {
		dir = m.own
		must(func() error { return os.MkdirAll(m.abs(dir), 0o755) })
		m.files[dir] = ""
	}
	m.n++
	remap := func(p, to string) {
		for q, c := range maps.Clone(m.files) {
			if q == p || strings.HasPrefix(q, p+"/") {
				delete(m.files, q)
				m.files[to+q[len(p):]] = c
			}
		}
	}
	// Names come back often, for files and directories alike.
	newPath := func(kind string) string {
		if p := fmt.Sprintf("%s/n%d", dir, m.r.IntN(3)); m.r.IntN(3) == 0 {
			if _, taken := m.files[p]; !taken {
				return p
			}
		}
		return fmt.Sprintf("%s/%s%d", dir, kind, m.n)
	}
	switch k := m.r.IntN(25); {
	case k >= 23: // change a directory's mode
		if runtime.GOOS == "windows" || m.r.IntN(2) == 0 {
			return
		}
		mode := []os.FileMode{0o755, 0o555, 0o700, 0o775}[m.r.IntN(4)]
		m.log.add("chmod %o %s", mode, dir)
		must(func() error { return os.Chmod(m.abs(dir), mode) })
		m.files[dir] = dirMark(mode)
	case k == 22: // change a file's mode
		p := m.pick(false)
		if p == "" || runtime.GOOS == "windows" {
			return
		}
		c := m.files[p]
		for _, mark := range fileModes {
			c = strings.TrimSuffix(c, mark)
		}
		mode := []os.FileMode{0o644, 0o755, 0o444}[m.r.IntN(3)]
		m.log.add("chmod %o %s", mode, p)
		must(func() error { return os.Chmod(m.abs(p), mode) })
		m.files[p] = c + fileModes[mode]
	case k >= 20: // two things trade places
		p, q := m.pick(k == 20), m.pick(m.r.IntN(2) == 0)
		if p == "" || q == "" || p == m.own || q == m.own || p == q || strings.HasPrefix(p, q+"/") || strings.HasPrefix(q, p+"/") {
			return
		}
		m.log.add("swap %s and %s", p, q)
		tmp := m.own + "/swap.swp"
		for _, mv := range [][2]string{{p, tmp}, {q, p}, {tmp, q}} {
			must(func() error { return os.Rename(m.abs(mv[0]), m.abs(mv[1])) })
			remap(mv[0], mv[1])
		}
	case k < 3: // new directory
		p := newPath("d")
		m.log.add("mkdir %s", p)
		must(func() error { return os.Mkdir(m.abs(p), 0o755) })
		m.files[p] = ""
	case k < 11: // new file, put in place like most editors do
		p := newPath("f")
		c := noise(m.n, 1+m.r.IntN(40_000))
		m.log.add("create %s", p)
		must(func() error { return os.WriteFile(m.abs(p)+".swp", []byte(c), 0o644) })
		must(func() error { return os.Rename(m.abs(p)+".swp", m.abs(p)) })
		m.files[p] = c
	case k < 13: // edit
		if p := m.pick(false); p != "" {
			c := noise(m.n, 1+m.r.IntN(40_000))
			m.log.add("edit %s", p)
			must(func() error { return os.WriteFile(m.abs(p)+".swp", []byte(c), 0o644) })
			must(func() error { return os.Rename(m.abs(p)+".swp", m.abs(p)) })
			m.files[p] = c
		}
	case k < 18: // rename or move, files and whole directories
		p := m.pick(k%2 == 0)
		if p == "" || p == m.own || dir == p || strings.HasPrefix(dir, p+"/") {
			return
		}
		to := newPath("m")
		m.log.add("move %s -> %s", p, to)
		must(func() error { return os.Rename(m.abs(p), m.abs(to)) })
		remap(p, to)
	default: // delete
		p := m.pick(m.r.IntN(3) == 0)
		if p == "" || p == m.own {
			return
		}
		m.log.add("delete %s", p)
		must(func() error { return os.RemoveAll(m.abs(p)) })
		for q := range maps.Clone(m.files) {
			if q == p || strings.HasPrefix(q, p+"/") {
				delete(m.files, q)
			}
		}
	}
}

func readTree(root string) (map[string]string, error) {
	out := make(map[string]string)
	err := filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil || p == root {
			return err
		}
		rel, _ := filepath.Rel(root, p)
		rel = filepath.ToSlash(rel)
		switch {
		case path.Base(rel) == FolderMarkerName:
			return nil
		case d.IsDir():
			if rel == stagingDirName {
				return filepath.SkipDir
			}
			fi, err := d.Info()
			if err == nil {
				out[rel] = dirMark(fi.Mode().Perm())
			}
			return err
		}
		b, err := os.ReadFile(p)
		out[rel] = string(b)
		if fi, serr := os.Stat(p); serr == nil && runtime.GOOS != "windows" {
			out[rel] += fileModes[fi.Mode().Perm()]
		}
		return err
	})
	return out, err
}

func treeDiff(got, want map[string]string) string {
	var sb strings.Builder
	for _, p := range slices.Sorted(maps.Keys(want)) {
		if g, ok := got[p]; !ok {
			fmt.Fprintf(&sb, "  missing %s\n", p)
		} else if g != want[p] {
			fmt.Fprintf(&sb, "  differs %s (%d bytes, want %d)\n", p, len(g), len(want[p]))
		}
	}
	for _, p := range slices.Sorted(maps.Keys(got)) {
		if _, ok := want[p]; !ok {
			fmt.Fprintf(&sb, "  extra   %s\n", p)
		}
	}
	return sb.String()
}

// foreignOps finds changes that a device published to things only the other device's user touches.
// They mean that it took the work of an interrupted pass for that of its own user, and may undo
// something newer even if this run happened to end well. all describes every change.
func foreignOps(t *testing.T, cloud string) (out, all []string) {
	t.Helper()
	l, err := store.NewLocalDir(cloud, 0)
	if err != nil {
		t.Fatal(err)
	}
	objs, err := l.ListObjects(context.Background(), "journals/")
	if err != nil {
		t.Fatal(err)
	}
	var ops []hsync.Op
	for _, o := range objs {
		raw, err := l.GetRange(context.Background(), o.RemoteID, 0, -1)
		if err != nil {
			t.Fatal(err)
		}
		batch, err := hsync.DecodeJournalBatch([32]byte{1}, raw)
		if err != nil {
			t.Fatal(err)
		}
		ops = append(ops, batch.Ops...)
	}
	slices.SortFunc(ops, func(a, b hsync.Op) int { return a.HLC.Compare(b.HLC) })
	owner := make(map[string]string)
	name := make(map[string]string)
	parent := make(map[string]string)
	full := func(id string) string {
		var parts []string
		for ; name[id] != ""; id = parent[id] {
			parts = append([]string{name[id]}, parts...)
		}
		return strings.Join(parts, "/")
	}
	for _, op := range ops {
		if op.ObjID == "" {
			continue
		}
		if owner[op.ObjID] == "" {
			owner[op.ObjID] = op.ID.Device
		}
		what := string(op.Type)
		if op.ParentObjID == hsync.TrashObjID {
			what = "delete"
		} else if op.ParentObjID != "" {
			before := full(op.ObjID)
			name[op.ObjID], parent[op.ObjID] = op.Name, op.ParentObjID
			what += " " + before + " -> " + full(op.ObjID)
		}
		all = append(all, fmt.Sprintf("%s = %s published %.4s %s", time.UnixMilli(op.HLC.PhysMS).Format("15:04:05.000000"), op.ID.Device, op.ObjID[max(0, len(op.ObjID)-4):], strings.TrimSpace(what+" "+full(op.ObjID))))
		if owner[op.ObjID] != op.ID.Device && parent[op.ObjID] != hsync.RootObjID {
			out = append(out, fmt.Sprintf("%s ! %s changed %s of %s: %s", time.UnixMilli(op.HLC.PhysMS).Format("15:04:05.000000"),
				op.ID.Device, full(op.ObjID), owner[op.ObjID], what))
		}
		// Something created at a path that belongs to the other device.
		if p := full(op.ObjID); owner[op.ObjID] == op.ID.Device && strings.HasPrefix(p, "s/from-") && !strings.HasPrefix(p, "s/from-"+op.ID.Device) {
			out = append(out, fmt.Sprintf("%s ! %s created %s", time.UnixMilli(op.HLC.PhysMS).Format("15:04:05.000000"), op.ID.Device, p))
		}
	}
	return out, all
}

// Two devices change their own halves of a folder while both daemons are killed at random moments
// and the folder itself goes away now and then. Whatever a crash interrupts, both must end up with
// exactly what the two users did.
func TestKilledDaemonsLoseNothing(t *testing.T) {
	seeds, rounds := 2, 25
	if testing.Short() {
		seeds, rounds = 1, 12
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
			r := rand.New(rand.NewPCG(seed, 7))
			cloud := t.TempDir()
			var ds [2]*killedDaemon
			var ms [2]*treeModel
			var events history
			for i, id := range []string{"a", "b"} {
				dir := filepath.Join(openAfter(t, t.TempDir()), id)
				if err := os.Mkdir(dir, 0o755); err != nil {
					t.Fatal(err)
				}
				ds[i] = &killedDaemon{id: id, dir: dir, data: t.TempDir(), cloud: cloud}
				ms[i] = &treeModel{r: r, root: dir, own: "from-" + id, files: make(map[string]string), n: i * 1_000_000, log: &events}
				ds[i].start(t)
			}
			t.Cleanup(func() {
				for _, d := range ds {
					d.kill()
				}
				foreign, all := foreignOps(t, cloud)
				if len(foreign) > 0 {
					events = append(events, foreign...)
					t.Errorf("changes nobody made:\n  %s", strings.Join(foreign[:min(8, len(foreign))], "\n  "))
				}
				if t.Failed() {
					events = append(events, all...)
					for _, d := range ds {
						for line := range strings.Lines(d.log.String()) {
							events = append(events, strings.TrimSpace(strings.Replace(line, " ", " "+d.id+" ", 1)))
						}
					}
					slices.Sort(events)
					p := filepath.Join(os.TempDir(), fmt.Sprintf("hollow-kill-test-%d.log", seed))
					_ = os.WriteFile(p, []byte(strings.Join(events, "\n")), 0o644)
					t.Logf("history: %s", p)
				}
			})
			for _, d := range ds { // a folder that vanishes before it was ever synced is a new one
				eventually(t, "a first pass of "+d.id, func() bool { return folderJoined(d.data, "s") })
			}
			for range rounds {
				for range r.IntN(12) {
					ms[r.IntN(2)].step(t)
				}
				time.Sleep(time.Duration(r.IntN(200)) * time.Millisecond)
				d := ds[r.IntN(2)]
				if r.IntN(4) == 0 { // unplugged and plugged in again
					away := d.dir + ".away"
					events.add("%s unplugged", d.id)
					if err := os.Rename(d.dir, away); err != nil {
						continue // Windows keeps a watched directory in place
					}
					if r.IntN(2) == 0 {
						_ = os.Mkdir(d.dir, 0o755)
					}
					time.Sleep(time.Duration(r.IntN(300)) * time.Millisecond)
					if r.IntN(2) == 0 {
						events.add("%s killed", d.id)
						d.kill()
						d.start(t)
						time.Sleep(time.Duration(r.IntN(200)) * time.Millisecond)
					}
					if left, err := readTree(d.dir); err == nil && len(left) > 0 {
						t.Fatalf("%s: wrote below the mount point: %v", d.id, slices.Sorted(maps.Keys(left)))
					}
					_ = os.Remove(d.dir)
					if err := events.retryBusy(func() error { return os.Rename(away, d.dir) }); err != nil {
						t.Fatal(err)
					}
					events.add("%s plugged in", d.id)
				} else {
					events.add("%s killed", d.id)
					d.kill()
					if r.IntN(2) == 0 {
						ms[r.IntN(2)].step(t)
					}
					d.start(t)
				}
			}

			want := maps.Clone(ms[0].files)
			maps.Copy(want, ms[1].files)
			var diffs [2]string
			for deadline := time.Now().Add(60 * time.Second); ; time.Sleep(100 * time.Millisecond) {
				for i, d := range ds {
					got, err := readTree(d.dir)
					diffs[i] = treeDiff(got, want)
					if err != nil {
						diffs[i] = err.Error()
					}
				}
				if diffs[0] == "" && diffs[1] == "" {
					for _, d := range ds {
						if left, _ := os.ReadDir(filepath.Join(d.dir, stagingDirName)); len(left) > 0 {
							diffs[0] += fmt.Sprintf("  %s: %d leftovers in the staging directory, such as %s\n", d.id, len(left), left[0].Name())
						}
					}
				}
				if diffs[0] == "" && diffs[1] == "" {
					return
				}
				if time.Now().After(deadline) {
					break
				}
			}
			for i, d := range ds {
				t.Errorf("%s:\n%s", d.id, diffs[i])
			}
		})
	}
}
