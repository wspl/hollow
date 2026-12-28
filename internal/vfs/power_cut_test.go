package vfs

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math/rand"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/durable"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/store"
)

// powerLab runs a drive and cuts its power at every step: after a cut, the metadata is as it was when it
// was last flushed, everything that was deleted is gone, and staged files that were not flushed are
// empty, cut off, or complete.
type powerLab struct {
	t    *testing.T
	ctx  context.Context
	root string
	key  [32]byte
	rng  *rand.Rand
	fs   *FS
	m    *meta.Store

	mu      sync.Mutex
	metaNo  int               // of the last flushed copy of the metadata
	flushed map[string][]byte // files, by their path below root when they were flushed
	files   map[string]*promise
	folders map[string]map[string][]byte // offloaded folders, by their original place
	created map[string]bool              // files that were there before the drive
	step    string
	cuts    int
	err     error // of the first cut that lost something
}

// promise is what may be found at a path after a power cut.
type promise struct {
	safe  []byte   // what has to be there, unless one of the others is
	other [][]byte // what has been written since
	lazy  bool     // the last of it has not been flushed
	gone  bool     // it may be missing
	moved string   // it may be there instead
}

func newPowerLab(t *testing.T, seed int64) *powerLab {
	l := &powerLab{
		t: t, ctx: context.Background(), root: realTempDir(t), rng: rand.New(rand.NewSource(seed)),
		flushed: make(map[string][]byte), files: make(map[string]*promise), folders: make(map[string]map[string][]byte), created: make(map[string]bool),
	}
	l.key[0] = 0x77
	durable.OnSyncForTest(func(p string) {
		if rel, err := filepath.Rel(l.root, p); err == nil && filepath.IsLocal(rel) && rel != "meta.db-wal" {
			data, _ := os.ReadFile(p)
			l.cut("before a file is flushed")
			l.mu.Lock()
			l.flushed[rel] = data
			l.mu.Unlock()
		}
	})
	t.Cleanup(func() { durable.OnSyncForTest(nil) })
	inner, err := store.NewLocalDir(filepath.Join(l.root, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	backend := &nthFaultBackend{inner: inner, onOp: func(op string, _ int64) error {
		l.cut("before " + op)
		return nil
	}}
	m, _, f := openCrashFS(t, l.root, l.key, backend)
	l.m, l.fs = m, f
	if err := l.metaFlushed(); err != nil {
		t.Fatal(err)
	}
	m.OnFlushForTest(func() error {
		l.cut("before the metadata is flushed")
		return l.metaFlushed()
	})
	t.Cleanup(func() { f.Stop(); _ = m.Close() })
	return l
}

// realTempDir is not a link, as it is on macOS: offload resolves links.
func realTempDir(t *testing.T) string {
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return dir
}

func (l *powerLab) metaFlushed() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	db, err := sql.Open("sqlite", "file:"+filepath.Join(l.root, "meta.db")+"?_pragma=busy_timeout(10000)")
	if err != nil {
		return err
	}
	defer db.Close()
	l.metaNo++
	_, err = db.Exec(`VACUUM INTO ?`, filepath.Join(l.root, fmt.Sprintf("flushed-%d.db", l.metaNo)))
	return err
}

// cut copies what a power cut would leave behind now, starts a drive with it, and checks it.
func (l *powerLab) cut(when string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err != nil {
		return
	}
	for rel := range l.flushed {
		if _, err := os.Stat(filepath.Join(l.root, rel)); err != nil && strings.HasPrefix(filepath.Base(rel), "ino_") {
			delete(l.flushed, rel) // if it comes back, that is another file
		}
	}
	l.cuts++
	if err := l.cutLocked(); err != nil { // not Fatal: this may be the goroutine of an upload
		l.err = fmt.Errorf("[cut %d, %s, %s] %w", l.cuts, l.step, when, err)
	}
}

func (l *powerLab) cutLocked() error {
	root := realTempDir(l.t)
	for _, sub := range []string{"cloud", "staging", "home"} {
		if err := l.copyTree(filepath.Join(l.root, sub), root); err != nil {
			return err
		}
	}
	raw, err := os.ReadFile(filepath.Join(l.root, fmt.Sprintf("flushed-%d.db", l.metaNo)))
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(root, "meta.db"), raw, 0o600); err != nil {
		return err
	}
	staged, _ := filepath.Glob(filepath.Join(root, "staging", "ino_*"))
	for _, p := range staged {
		rel, _ := filepath.Rel(root, p)
		now, _ := os.ReadFile(p)
		left := now
		if old, ok := l.flushed[rel]; !bytes.Equal(old, now) {
			choices := [][]byte{now, old}
			if !ok {
				choices = [][]byte{now, nil, now[:len(now)/2]}
			}
			left = choices[l.rng.Intn(len(choices))]
		}
		if err := os.WriteFile(p, left, 0o600); err != nil {
			return err
		}
	}
	// Restored files. They are flushed before their folder gets its name.
	for folder, files := range l.folders {
		if l.created[folder] || isLink(folder) {
			continue
		}
		for rel, data := range files {
			safe := false
			for p, old := range l.flushed {
				p, _ := strings.CutPrefix(filepath.Join(l.root, p), filepath.Join(filepath.Dir(folder), ".hollow-restore-"))
				_, p, _ = strings.Cut(p, string(filepath.Separator))
				safe = safe || p == filepath.FromSlash(rel) && bytes.Equal(old, data)
			}
			if !safe && len(data) > 0 {
				if err := os.WriteFile(filepath.Join(strings.Replace(folder, l.root, root, 1), rel), nil, 0o644); err != nil {
					return err
				}
			}
		}
	}
	// Offloaded folders are known by absolute paths.
	intents, _ := filepath.Glob(filepath.Join(root, "staging", "*"+importIntentSuffix))
	for _, p := range intents {
		raw, _ := os.ReadFile(p)
		quoted := func(s string) []byte { q, _ := json.Marshal(s); return q[1 : len(q)-1] }
		if err := os.WriteFile(p, bytes.ReplaceAll(raw, quoted(l.root), quoted(root)), 0o600); err != nil {
			return err
		}
	}
	db, err := sql.Open("sqlite", filepath.Join(root, "meta.db"))
	if err != nil {
		return err
	}
	_, err = db.Exec(`UPDATE offloads SET orig_path = replace(orig_path, ?, ?)`, l.root, root)
	if cerr := db.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	return l.check(root)
}

// copyTree copies dir, which is below l.root, to the same place below root.
func (l *powerLab) copyTree(dir, root string) error {
	// Uploads go on. On Windows, what is being deleted right now cannot be opened.
	patiently := func(open func() error) error {
		err := open()
		for try := 0; runtime.GOOS == "windows" && err != nil && !errors.Is(err, fs.ErrNotExist) && try < 200; try++ {
			time.Sleep(10 * time.Millisecond)
			err = open()
		}
		return err
	}
	return filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			if err = patiently(func() error { _, err := os.ReadDir(p); return err }); err == nil {
				return l.copyTree(p, root)
			}
		}
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		to := strings.Replace(p, l.root, root, 1)
		if target, err := os.Readlink(p); err == nil {
			return createDirLink(to, strings.Replace(target, l.root, root, 1))
		}
		if d.IsDir() {
			return os.MkdirAll(to, 0o755)
		}
		var data []byte
		err = patiently(func() (err error) { data, err = os.ReadFile(p); return err })
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		return os.WriteFile(to, data, 0o644)
	})
}

func (l *powerLab) check(root string) error {
	inner, err := store.NewLocalDir(filepath.Join(root, "cloud"), 0)
	if err != nil {
		return err
	}
	m, _, f := openCrashFS(l.t, root, l.key, inner)
	defer func() { f.Stop(); _ = m.Close() }()
	if err := l.checkFiles(root, f); err != nil {
		return err
	}

	// The drive goes on, and its vault can be recovered on a new machine.
	extra := fmt.Appendf(nil, "written after cut %d", l.cuts)
	if err := writeAll(f, "/after.txt", extra, false); err != nil {
		return err
	}
	if err := f.FlushAll(l.ctx); err != nil {
		return fmt.Errorf("upload: %w", err)
	}
	if _, err := f.SnapshotMetaIncremental(l.ctx); err != nil {
		return fmt.Errorf("metadata snapshot: %w", err)
	}
	if err := l.checkFiles(root, f); err != nil {
		return fmt.Errorf("after more uploads: %w", err)
	}
	fresh := l.t.TempDir()
	if _, _, err := RecoverMetaDB(l.ctx, l.key, inner, filepath.Join(fresh, "meta.db"), ""); err != nil {
		return fmt.Errorf("recover the metadata: %w", err)
	}
	m2, _, f2 := openCrashFS(l.t, fresh, l.key, inner)
	defer func() { f2.Stop(); _ = m2.Close() }()
	if got, err := readPath(f2, "/after.txt"); err != nil || !bytes.Equal(got, extra) {
		return fmt.Errorf("a recovered drive lacks the last file: %q, %w", got, err)
	}
	if err := l.checkFiles("", f2); err != nil {
		return fmt.Errorf("on a new machine: %w", err)
	}
	return nil
}

func readPath(f *FS, p string) ([]byte, error) {
	n, err := f.LookupPath(p)
	if err != nil {
		return nil, err
	}
	got, err := readAllVFS(context.Background(), f, n.Ino, n.Size, 64<<10)
	if err == nil && int64(len(got)) != n.Size {
		err = fmt.Errorf("got %d of %d bytes", len(got), n.Size)
	}
	return got, err
}

func (l *powerLab) checkFiles(root string, f *FS) error {
	for p, want := range l.files {
		got, err := readPath(f, p)
		if errors.Is(err, meta.ErrNotFound) && want.moved != "" {
			got, err = readPath(f, want.moved)
		}
		if errors.Is(err, meta.ErrNotFound) {
			if want.safe != nil && !want.gone {
				return fmt.Errorf("%s is gone", p)
			}
			continue
		}
		if err != nil {
			return fmt.Errorf("%s: %w", p, err)
		}
		if want.safe == nil { // nothing has been promised yet
			continue
		}
		if !bytes.Equal(got, want.safe) && !slices.ContainsFunc(want.other, func(o []byte) bool { return bytes.Equal(o, got) }) {
			return fmt.Errorf("%s has %d bytes that nobody has written", p, len(got))
		}
	}
	for folder, files := range l.folders {
		if root == "" {
			continue // its offload may not have been in the last metadata snapshot
		}
		dir := strings.Replace(folder, l.root, root, 1)
		read := func(rel string) ([]byte, error) { return os.ReadFile(filepath.Join(dir, rel)) }
		if isLink(dir) {
			read = func(rel string) ([]byte, error) {
				return readPath(f, path.Join("/offloads", filepath.Base(folder), rel))
			}
		}
		for rel, want := range files {
			if got, err := read(rel); err != nil || !bytes.Equal(got, want) {
				return fmt.Errorf("%s in %s (link: %v): %d of %d bytes, %w", rel, filepath.Base(folder), isLink(dir), len(got), len(want), err)
			}
		}
	}
	return nil
}

func writeAll(f *FS, p string, data []byte, sync bool) error {
	parent, err := f.LookupDirIno(path.Dir(p))
	if err != nil {
		return err
	}
	n, err := f.Lookup(parent, path.Base(p))
	if errors.Is(err, meta.ErrNotFound) {
		n, err = f.CreateFile(parent, path.Base(p), 0o644)
	}
	if err != nil {
		return err
	}
	wh, err := f.OpenWrite(context.Background(), n.Ino)
	if err != nil {
		return err
	}
	_, err = wh.WriteAt(data, 0)
	if err == nil && sync {
		err = wh.Sync()
	}
	return errors.Join(err, wh.Close())
}

func (l *powerLab) promised(p string) *promise {
	if l.files[p] == nil {
		l.files[p] = &promise{gone: true}
	}
	return l.files[p]
}

// do runs an operation. Until it has returned, a power cut may leave the state before or after it.
func (l *powerLab) do(step string, before, after func(), op func() error) {
	l.t.Helper()
	l.mu.Lock()
	l.step = step
	if before != nil {
		before()
	}
	l.mu.Unlock()
	err := op()
	l.mu.Lock()
	if err == nil && after != nil {
		after()
	}
	l.mu.Unlock()
	if err != nil {
		l.t.Fatalf("%s: %v", step, err)
	}
	l.cut("after it")
	if l.err != nil {
		l.t.Fatal(l.err)
	}
}

func (l *powerLab) write(p string, data []byte, sync bool) {
	l.t.Helper()
	l.do(fmt.Sprintf("write %s (fsync %v)", p, sync), func() {
		w := l.promised(p)
		w.other, w.lazy = append(w.other, data), true
	}, func() {
		if sync {
			l.files[p] = &promise{safe: data}
		}
	}, func() error { return writeAll(l.fs, p, data, sync) })
}

// writeThen writes a file without fsync, and makes it durable another way afterwards.
func (l *powerLab) writeThen(p string, data []byte, how string, flush func() error) {
	l.t.Helper()
	l.write(p, data, false)
	l.do(how+" "+p, nil, func() { l.files[p] = &promise{safe: data} }, flush)
}

// save writes a new file and renames it over the old one, as most editors do.
func (l *powerLab) save(p string, data []byte, sync bool) {
	l.t.Helper()
	tmp := p + ".new"
	l.do(fmt.Sprintf("save %s (fsync %v)", p, sync), func() {
		w := l.promised(p)
		w.other, w.lazy = append(w.other, data), false
	}, nil, func() error {
		if err := writeAll(l.fs, tmp, data, sync); err != nil {
			return err
		}
		l.cut("before the rename")
		parent, err := l.fs.LookupDirIno(path.Dir(p))
		if err != nil {
			return err
		}
		return l.fs.Rename(parent, path.Base(tmp), parent, path.Base(p))
	})
	if sync {
		l.sync()
	}
}

func (l *powerLab) sync() {
	l.t.Helper()
	l.do("fsync of the folder", nil, l.settle, l.fs.Sync)
}

// settle runs when all names and all that has been uploaded are durable.
func (l *powerLab) settle() {
	for p, w := range l.files {
		switch n := len(w.other); {
		case w.moved != "":
			l.files[w.moved] = &promise{safe: w.safe}
			delete(l.files, p)
		case n > 0 && !w.lazy:
			l.files[p] = &promise{safe: w.other[n-1]}
		}
	}
}

func (l *powerLab) upload() {
	l.t.Helper()
	l.do("upload", nil, func() {
		for _, w := range l.files {
			w.lazy = false
		}
	}, func() error { return l.fs.FlushAll(l.ctx) })
}

func (l *powerLab) remove(p string) {
	l.t.Helper()
	l.do("remove "+p, func() { l.promised(p).gone = true }, nil, func() error {
		parent, err := l.fs.LookupDirIno(path.Dir(p))
		if err != nil {
			return err
		}
		if err := l.fs.Unlink(parent, path.Base(p)); err != nil {
			return err
		}
		l.fs.finishUnstaging()
		return nil
	})
}

func (l *powerLab) move(from, to string) {
	l.t.Helper()
	l.do("move "+from, func() { l.files[from].moved = to }, nil, func() error {
		parent, err := l.fs.LookupDirIno(path.Dir(from))
		if err != nil {
			return err
		}
		return l.fs.Rename(parent, path.Base(from), parent, path.Base(to))
	})
	l.sync()
}

func (l *powerLab) offload(name string, files map[string][]byte) string {
	l.t.Helper()
	dir := filepath.Join(l.root, "home", name)
	for rel, data := range files {
		_ = os.MkdirAll(filepath.Dir(filepath.Join(dir, rel)), 0o755)
		if err := os.WriteFile(filepath.Join(dir, rel), data, 0o644); err != nil {
			l.t.Fatal(err)
		}
	}
	l.do("offload "+name, func() { l.folders[dir], l.created[dir] = files, true }, func() { l.created[dir] = false }, func() error {
		_, err := l.fs.OffloadLocalDirWithOptions(OffloadOptions{SrcDir: dir, MountPoint: filepath.Join(l.root, "mnt"), Policy: PolicyUpload})
		return err
	})
	return dir
}

func (l *powerLab) restore(dir string) {
	l.t.Helper()
	l.do("restore "+filepath.Base(dir), nil, nil, func() error {
		_, _, err := l.fs.RestoreLocalDir(l.ctx, dir)
		return err
	})
}

func (l *powerLab) data(n int) []byte {
	b, err := crypto.RandomBytes(n)
	if err != nil {
		l.t.Fatal(err)
	}
	return b
}

func TestPowerCutAtEveryStep(t *testing.T) {
	seeds := 3
	if testing.Short() {
		seeds = 1
	}
	for seed := range seeds {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			l := newPowerLab(t, int64(seed))
			snapshot := func() {
				l.do("metadata snapshot", nil, nil, func() error { _, err := l.fs.SnapshotMetaIncremental(l.ctx); return err })
			}
			l.write("/kept.bin", l.data(40<<10), true)
			l.write("/lazy.bin", l.data(30<<10), false)
			l.write("/log.txt", l.data(50<<10), true)
			l.writeThen("/late.bin", l.data(60<<10), "open and fsync", func() error {
				n, err := l.fs.LookupPath("/late.bin")
				if err != nil {
					return err
				}
				return l.fs.SyncFile(n.Ino)
			})
			l.fs.FlushSoon()
			l.writeThen("/soon.bin", l.data(20<<10), "a second after writing", func() error { l.fs.soon.flush(l.fs); return nil })
			l.fs.soon.stop(l.fs)
			l.save("/doc.txt", l.data(9<<10), true)
			l.upload()
			l.sync()
			snapshot()

			l.write("/log.txt", l.data(50<<10), false) // in place, of a file that is only in the cloud
			l.save("/doc.txt", l.data(12<<10), false)
			l.write("/big.bin", l.data(700<<10), true)
			l.save("/doc.txt", l.data(11<<10), true) // over one that has not been uploaded
			l.move("/big.bin", "/movies.bin")
			l.upload()
			snapshot()

			l.save("/doc.txt", l.data(8<<10), false)
			l.remove("/kept.bin")
			l.upload()
			l.do("gc", nil, nil, func() error {
				_, err := l.fs.RunGC(l.ctx, GCOptions{MinLiveRatio: 0.95, MinPackSize: 512 << 10, AllowRepack: true, Permanent: true})
				return err
			})
			l.do("full metadata snapshot", nil, nil, func() error { _, _, _, _, err := l.fs.SnapshotMeta(l.ctx); return err })

			l.save("/doc.txt", l.data(7<<10), true)
			l.write("/movies.bin", l.data(700<<10), true)
			l.upload()
			l.do("gc without a snapshot", nil, nil, func() error {
				_, err := l.fs.RunGC(l.ctx, GCOptions{MinLiveRatio: 0.95, AllowRepack: true, Permanent: true, SkipSnapshot: true})
				return err
			})
			t.Logf("%d power cuts", l.cuts)
		})
	}
}

func TestPowerCutDuringOffload(t *testing.T) {
	l := newPowerLab(t, 1)
	files := map[string][]byte{"a.txt": l.data(100), "sub/b.bin": l.data(90 << 10), "sub/deep/c.bin": l.data(300 << 10), "empty": {}}
	dir := l.offload("project", files)
	l.upload()
	l.restore(dir)
	l.sync()
	l.upload()
	t.Logf("%d power cuts", l.cuts)
}

func TestTimeSetWhileWriting(t *testing.T) {
	f := newPowerLab(t, 1).fs
	n, err := f.CreateFile(1, "copy", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	wh, err := f.OpenWrite(context.Background(), n.Ino)
	if err != nil {
		t.Fatal(err)
	}
	want := int64(1_000_000_000_000_000_005)
	if _, err := wh.WriteAt([]byte("hello"), 0); err != nil {
		t.Fatal(err)
	}
	if err := f.SetAttr(n.Ino, nil, &want); err != nil { // cp -p, tar, rsync
		t.Fatal(err)
	}
	check := func(when string) {
		t.Helper()
		if got, err := f.GetAttr(n.Ino); err != nil || got.MtimeNS != want || got.Size != 5 {
			t.Fatalf("%s: %+v, %v", when, got, err)
		}
	}
	check("open")
	if err := wh.Close(); err != nil {
		t.Fatal(err)
	}
	check("closed")
	if wh, err = f.OpenWrite(context.Background(), n.Ino); err != nil {
		t.Fatal(err)
	}
	if _, err := wh.WriteAt([]byte("again"), 0); err != nil {
		t.Fatal(err)
	}
	if err := wh.Close(); err != nil {
		t.Fatal(err)
	}
	if got, _ := f.GetAttr(n.Ino); got.MtimeNS == want {
		t.Fatal("writing left the time as it was")
	}
}

func TestFlushSoonFollowsEveryChange(t *testing.T) {
	l := newPowerLab(t, 1)
	f := l.fs
	f.FlushSoon()
	flushed := func(what string, change func() error) {
		t.Helper()
		l.mu.Lock()
		before := l.metaNo
		l.mu.Unlock()
		if err := change(); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		deadline := time.Now().Add(10 * time.Second)
		for {
			l.mu.Lock()
			now := l.metaNo
			l.mu.Unlock()
			if now > before {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s was not flushed", what)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	var wh *WriteHandle
	flushed("a file that stays open", func() error {
		n, err := f.CreateFile(1, "a", 0o644)
		if err != nil {
			return err
		}
		if wh, err = f.OpenWrite(context.Background(), n.Ino); err == nil {
			_, err = wh.WriteAt([]byte("content"), 0)
		}
		return err
	})
	if got, _ := f.meta.LookupPath("/a"); got == nil || got.Size != 7 {
		t.Fatalf("flushed without its size: %+v", got)
	}
	flushed("another write", func() error { _, err := wh.WriteAt([]byte("content"), 7); return err })
	flushed("a rename", func() error { return f.Rename(1, "a", 1, "b") })
	flushed("a folder", func() error { _, err := f.Mkdir(1, "d", 0o755); return err })
	_ = wh.Close()
	flushed("a deletion", func() error { return f.Unlink(1, "b") })
	if l.err != nil {
		t.Fatal(l.err)
	}
	// Nothing changes, nothing is flushed.
	time.Sleep(flushSoonDelay + 200*time.Millisecond)
	l.mu.Lock()
	before := l.metaNo
	l.mu.Unlock()
	time.Sleep(flushSoonDelay + 500*time.Millisecond)
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.metaNo != before {
		t.Fatal("flushes while nothing happens")
	}
}
