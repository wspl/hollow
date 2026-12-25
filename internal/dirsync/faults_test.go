package dirsync

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/store"
	hsync "github.com/wspl/hollow/internal/sync"
)

// faultyCloud is a localdir vault that can go offline, count requests, and interfere with reads.
type faultyCloud struct {
	*store.LocalDir
	down     atomic.Bool
	puts     atomic.Int64
	polls    atomic.Int64
	lists    atomic.Int64
	packGets atomic.Int64
	onGet    atomic.Pointer[func(remoteID string, off, n int64) error]
	onPut    atomic.Pointer[func(n int64) error]
	onPoll   atomic.Pointer[func()]
}

var errOffline = errors.New("simulated outage")

func newFaultyCloud(t *testing.T) *faultyCloud {
	t.Helper()
	l, err := store.NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	return &faultyCloud{LocalDir: l}
}

func (f *faultyCloud) PutPack(ctx context.Context, id string, b []byte) (string, error) {
	if f.down.Load() {
		return "", errOffline
	}
	f.puts.Add(1)
	if fn := f.onPut.Load(); fn != nil {
		if err := (*fn)(int64(len(b))); err != nil {
			return "", err
		}
	}
	return f.LocalDir.PutPack(ctx, id, b)
}

func (f *faultyCloud) beforePut(fn func(n int64) error) {
	if fn == nil {
		f.onPut.Store(nil)
	} else {
		f.onPut.Store(&fn)
	}
}

func (f *faultyCloud) PutObject(ctx context.Context, p string, b []byte) (string, error) {
	if f.down.Load() {
		return "", errOffline
	}
	f.puts.Add(1)
	return f.LocalDir.PutObject(ctx, p, b)
}

func (f *faultyCloud) GetRange(ctx context.Context, id string, off, n int64) ([]byte, error) {
	if f.down.Load() {
		return nil, errOffline
	}
	if strings.HasPrefix(id, "packs") {
		f.packGets.Add(1)
		if fn := f.onGet.Load(); fn != nil {
			if err := (*fn)(id, off, n); err != nil {
				return nil, err
			}
		}
	}
	return f.LocalDir.GetRange(ctx, id, off, n)
}

func (f *faultyCloud) ListObjects(ctx context.Context, p string) ([]store.SnapshotInfo, error) {
	if f.down.Load() {
		return nil, errOffline
	}
	f.lists.Add(1)
	return f.LocalDir.ListObjects(ctx, p)
}

func (f *faultyCloud) PollSyncChanges(ctx context.Context, tok string) (string, []store.SnapshotInfo, bool, error) {
	if f.down.Load() {
		return "", nil, false, errOffline
	}
	f.polls.Add(1)
	if fn := f.onPoll.Load(); fn != nil {
		(*fn)()
	}
	return f.LocalDir.PollSyncChanges(ctx, tok)
}

func (f *faultyCloud) beforeGet(fn func(remoteID string, off, n int64) error) {
	if fn == nil {
		f.onGet.Store(nil)
	} else {
		f.onGet.Store(&fn)
	}
}

func (f *faultyCloud) beforePoll(fn func()) {
	if fn == nil {
		f.onPoll.Store(nil)
	} else {
		f.onPoll.Store(&fn)
	}
}

func bidi(dir string) []FolderConfig {
	return []FolderConfig{{ID: "s", LocalDir: dir, RemotePrefix: "/s", Mode: ModeBidirectional}}
}

func write(t *testing.T, dir, rel, content string) {
	t.Helper()
	p := filepath.Join(dir, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// openAfter makes the directories below dir writable when the test is over, so that they can be deleted.
func openAfter(t *testing.T, dir string) string {
	t.Cleanup(func() {
		_ = filepath.WalkDir(dir, func(p string, d os.DirEntry, _ error) error {
			if d != nil && d.IsDir() {
				_ = os.Chmod(p, 0o755)
			}
			return nil
		})
	})
	return dir
}

// noise returns n reproducible bytes that do not compress.
func noise(seed, n int) string {
	b := make([]byte, n)
	r := rand.New(rand.NewPCG(uint64(seed), 1))
	for i := range b {
		b[i] = byte(r.Uint32())
	}
	return string(b)
}

func syncOK(t *testing.T, ms ...*Manager) {
	t.Helper()
	for _, m := range ms {
		rep, err := m.SyncOnce(context.Background(), SyncOptions{})
		if err != nil {
			t.Fatalf("%s: %v", m.DeviceID(), err)
		}
		for _, f := range rep.Folders {
			if f.Error != "" {
				t.Fatalf("%s: %s is paused: %s", m.DeviceID(), f.FolderID, f.Error)
			}
		}
	}
}

func assertNoConflicts(t *testing.T, dirs ...string) {
	t.Helper()
	for _, d := range dirs {
		for p := range treeSnapshot(t, d) {
			if strings.Contains(p, "conflict") {
				t.Fatalf("unexpected conflict copy %s in %v", p, treeSnapshot(t, d))
			}
		}
	}
}

// Each pass without a connection used to record every new file once more. After an hour offline,
// one new file came back with thousands of conflict copies.
func TestOfflinePassesRecordChangesOnce(t *testing.T) {
	cloud := newFaultyCloud(t)
	a, b := t.TempDir(), t.TempDir()
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
	write(t, a, "seed", "seed")
	write(t, a, "edited", "v1")
	write(t, a, "gone", "x")
	write(t, a, "dir/old", "moved")
	syncOK(t, ma, mb)

	cloud.down.Store(true)
	for i := range 5 {
		switch i {
		case 0:
			write(t, a, "new.txt", "hello")
			write(t, a, "sub/deep/new.bin", strings.Repeat("0123456789", 50_000))
		case 1:
			write(t, a, "edited", "v2, longer")
		case 2:
			if err := os.Remove(filepath.Join(a, "gone")); err != nil {
				t.Fatal(err)
			}
		case 3:
			if err := os.Rename(filepath.Join(a, "dir"), filepath.Join(a, "dir2")); err != nil {
				t.Fatal(err)
			}
			write(t, a, "new.txt", "hello again")
		}
		if _, err := ma.SyncOnce(context.Background(), SyncOptions{}); !errors.Is(err, errOffline) {
			t.Fatalf("pass %d: err=%v", i, err)
		}
	}
	cloud.down.Store(false)
	syncOK(t, ma, mb, ma)
	assertTreesEqual(t, "a", a, "b", b)
	assertNoConflicts(t, a, b)
	if got := mustReadFile(t, filepath.Join(b, "new.txt")); got != "hello again" {
		t.Fatalf("new.txt = %q", got)
	}
	if _, err := os.Stat(filepath.Join(b, "gone")); !os.IsNotExist(err) {
		t.Fatal("offline deletion did not arrive")
	}
}

// The connection comes and goes at arbitrary requests while files change.
func TestFlakyCloudConverges(t *testing.T) {
	cloud := newFaultyCloud(t)
	a, b := t.TempDir(), t.TempDir()
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
	var n atomic.Int64
	cloud.beforeGet(func(string, int64, int64) error {
		if n.Add(1)%3 == 0 {
			return errOffline
		}
		return nil
	})
	ctx := context.Background()
	for i := range 30 {
		write(t, a, fmt.Sprintf("a/%d", i), strings.Repeat(fmt.Sprint(i), 40_000))
		write(t, b, fmt.Sprintf("b/%d", i), strings.Repeat(fmt.Sprint(i), 30_000))
		cloud.down.Store(i%4 == 1)
		_, _ = ma.SyncOnce(ctx, SyncOptions{})
		cloud.down.Store(i%5 == 2)
		_, _ = mb.SyncOnce(ctx, SyncOptions{})
	}
	cloud.down.Store(false)
	cloud.beforeGet(nil)
	syncOK(t, ma, mb, ma, mb)
	assertTreesEqual(t, "a", a, "b", b)
	assertNoConflicts(t, a, b)
}

// The process dies while files are being put in place, at every possible batch boundary: some are
// on disk, and the database does not know about them. They used to come back as new files, each
// next to a conflict copy of itself, on every device.
func TestCrashWhilePlacingFilesLeavesNoConflicts(t *testing.T) {
	cloud := newFaultyCloud(t)
	a, b := t.TempDir(), t.TempDir()
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
	cfg := DefaultConfig(t.TempDir(), [32]byte{1})
	cfg.DeviceID = "b"
	open := func() *Manager {
		t.Helper()
		m, err := NewManager(cfg, cloud, bidi(b))
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	write(t, a, "edited", "v1")
	write(t, a, "kept", "k")
	mb := open()
	syncOK(t, ma, mb)
	if err := mb.Close(); err != nil {
		t.Fatal(err)
	}
	for i := range 20 {
		write(t, a, fmt.Sprintf("n/%d", i), strings.Repeat(string(rune('a'+i)), 1000))
	}
	write(t, a, "edited", "v2 from a")
	if err := os.Symlink("kept", filepath.Join(a, "link")); err != nil {
		t.Skip("no symlinks here")
	}
	syncOK(t, ma)

	db := filepath.Join(cfg.DataDir, "dirsync")
	before := t.TempDir()
	if err := os.CopyFS(before, os.DirFS(db)); err != nil { // the worst a power cut can leave
		t.Fatal(err)
	}
	write(t, b, "local", "created on b, published right before the crash")
	mb = open()
	syncOK(t, mb)
	if err := mb.Close(); err != nil {
		t.Fatal(err)
	}
	// Half of the files made it to disk, none into the database.
	for i := 10; i < 20; i++ {
		if err := os.Remove(filepath.Join(b, "n", fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.RemoveAll(db); err != nil {
		t.Fatal(err)
	}
	if err := os.CopyFS(db, os.DirFS(before)); err != nil {
		t.Fatal(err)
	}
	mb = open()
	defer mb.Close()
	write(t, b, "local2", "gets the next sequence number")
	syncOK(t, mb, ma, mb)
	assertTreesEqual(t, "a", a, "b", b)
	assertNoConflicts(t, a, b)
	if got := treeSnapshot(t, a); got["local"] == "" || got["local2"] == "" {
		t.Fatalf("a lacks what b published around the crash: %v", got)
	}
	if n := len(ma.Engine().Project().Conflicts); n != 0 {
		t.Fatalf("%d conflicts in the vault", n)
	}
}

// Files that arrived before a download failed stay, complete, and are not downloaded again.
func TestFailedDownloadKeepsWhatIsComplete(t *testing.T) {
	cloud := newFaultyCloud(t)
	a, b := t.TempDir(), t.TempDir()
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
	mb.cfg.MaxDownloads = 1
	want := map[string]string{}
	for i := range 40 {
		c := noise(i, 16_000)
		want[fmt.Sprintf("f%02d", i)] = c
		write(t, a, fmt.Sprintf("f%02d", i), c)
		if i%10 == 9 {
			syncOK(t, ma) // one pack each
		}
	}
	var bytes atomic.Int64
	var calls atomic.Int64
	cloud.beforeGet(func(_ string, _, n int64) error {
		if calls.Add(1) > 2 {
			return errOffline
		}
		bytes.Add(n)
		return nil
	})
	if _, err := mb.SyncOnce(context.Background(), SyncOptions{}); !errors.Is(err, errOffline) {
		t.Fatalf("err=%v", err)
	}
	placed := 0
	for name, c := range want {
		got, err := os.ReadFile(filepath.Join(b, name))
		if os.IsNotExist(err) {
			continue
		}
		if err != nil || string(got) != c {
			t.Fatalf("%s is incomplete: %d of %d bytes, err=%v", name, len(got), len(c), err)
		}
		placed++
	}
	if placed == 0 || placed == len(want) {
		t.Fatalf("%d of %d files placed; the failure should have hit in between", placed, len(want))
	}
	cloud.beforeGet(func(_ string, _, n int64) error { bytes.Add(n); return nil })
	syncOK(t, mb)
	assertTreesEqual(t, "a", a, "b", b)
	var total int64
	for _, p := range ma.Engine().KnownPacks() {
		total += p.Size
	}
	if got := bytes.Load(); got > total {
		t.Fatalf("downloaded %d bytes for %d bytes of packs", got, total)
	}
	if left, _ := os.ReadDir(filepath.Join(b, stagingDirName)); len(left) != 0 {
		t.Fatalf("%d temporary files left behind", len(left))
	}
}

// A process that is killed in the middle of a long upload or download has kept what it had done.
func TestKilledTransfersContinue(t *testing.T) {
	t.Run("in a large file", func(t *testing.T) { testKilledTransfers(t, 25) })
	t.Run("in small files", func(t *testing.T) { testKilledTransfers(t, 80) })
}

func testKilledTransfers(t *testing.T, percent int64) {
	defer func(d time.Duration) { uploadCommitInterval = d }(uploadCommitInterval)
	uploadCommitInterval = 0
	cloud := newFaultyCloud(t)
	const files, size, large = 60, 64_000, 4_000_000 // packs of 256 KiB, so 4 files each
	const all = files*size + large
	src := t.TempDir()
	for i := range files {
		write(t, src, fmt.Sprintf("d%d/f%d", i%7, i), noise(i, size))
	}
	write(t, src, "a large one", noise(1000, large)) // the first to be transferred
	var moved atomic.Int64
	for _, upload := range []bool{true, false} {
		dir := src
		if !upload {
			dir = t.TempDir()
		}
		cfg := DefaultConfig(t.TempDir(), [32]byte{1})
		cfg.DeviceID = map[bool]string{true: "a", false: "b"}[upload]
		cfg.TargetPackSize = 256 << 10
		cfg.ChunkSize = 64 << 10
		cfg.placeBatchBytes = 512 << 10
		open := func() *Manager {
			m, err := NewManager(cfg, cloud, bidi(dir))
			if err != nil {
				t.Fatal(err)
			}
			return m
		}
		// The state at the moment of death is what is on disk then. What the process does later on fails
		// and is thrown away.
		dead := filepath.Join(t.TempDir(), "dirsync")
		var once sync.Once
		step := func(n int64) error {
			if moved.Load() > all*percent/100 {
				once.Do(func() {
					copyLiveState(t, dead, filepath.Join(cfg.DataDir, "dirsync"))
				})
				return errOffline
			}
			moved.Add(n)
			time.Sleep(10 * time.Millisecond)
			return nil
		}
		moved.Store(0)
		if upload {
			cloud.beforePut(step)
		} else {
			cloud.beforeGet(func(_ string, _, n int64) error { return step(n) })
		}
		m := open()
		if _, err := m.SyncOnce(context.Background(), SyncOptions{}); !errors.Is(err, errOffline) {
			t.Fatalf("err=%v", err)
		}
		_ = m.Close()
		cfg.DataDir = filepath.Dir(dead)
		if !upload {
			write(t, dir, stagingDirName+"/put_0123456789ab", "half a file")
			write(t, dir, stagingDirName+"/"+tmpFilePrefix+moveLogTaking, "half a log")
		}
		first := moved.Load()
		cloud.beforePut(func(n int64) error { moved.Add(n); return nil })
		cloud.beforeGet(func(_ string, _, n int64) error { moved.Add(n); return nil })
		m = open()
		syncOK(t, m)
		_ = m.Close()
		cloud.beforePut(nil)
		cloud.beforeGet(nil)
		again := moved.Load() - all
		t.Logf("upload=%v: %d KiB before dying, %d KiB in all, %d KiB of them twice", upload, first>>10, moved.Load()>>10, again>>10)
		if again > all/8 {
			t.Errorf("upload=%v: transferred %d of %d bytes twice", upload, again, all)
		}
		assertTreesEqual(t, "source", src, "copy", dir)
		assertNoConflicts(t, dir)
		if _, err := os.Stat(filepath.Join(dir, stagingDirName)); !os.IsNotExist(err) {
			t.Errorf("leftovers in the staging directory: %v", err)
		}
	}
}

// An edit whose download failed is known to the engine but not on disk. Deleting the old version
// says nothing about the edit, whether or not the process has been restarted since.
func TestDeletionSparesEditsThatNeverArrived(t *testing.T) {
	for _, restart := range []bool{false, true} {
		for _, target := range []string{"d/doc", "d"} {
			t.Run(fmt.Sprintf("restart=%v,delete=%s", restart, strings.ReplaceAll(target, "/", "-")), func(t *testing.T) {
				cloud := newFaultyCloud(t)
				a, b := t.TempDir(), t.TempDir()
				cfg := DefaultConfig(t.TempDir(), [32]byte{1})
				cfg.DeviceID = "a"
				open := func() *Manager {
					m, err := NewManager(cfg, cloud, bidi(a))
					if err != nil {
						t.Fatal(err)
					}
					return m
				}
				ma := open()
				defer func() { _ = ma.Close() }()
				mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
				write(t, a, "d/doc", "v1")
				write(t, a, "d/junk", "deleted for good")
				write(t, a, "junk/x", "deleted for good")
				syncOK(t, ma, mb, ma)

				write(t, b, "d/doc", "v2, important")
				write(t, b, "d/new", "added")
				syncOK(t, mb)
				cloud.beforeGet(func(string, int64, int64) error { return errOffline })
				if _, err := ma.SyncOnce(context.Background(), SyncOptions{}); !errors.Is(err, errOffline) {
					t.Fatalf("err=%v", err)
				}
				cloud.beforeGet(nil)
				if restart {
					_ = ma.Close()
					ma = open()
				}
				for _, rel := range []string{target, "d/junk", "junk"} {
					if err := os.RemoveAll(filepath.Join(a, filepath.FromSlash(rel))); err != nil {
						t.Fatal(err)
					}
				}
				syncOK(t, ma, mb, ma)
				assertTreesEqual(t, "a", a, "b", b)
				assertNoConflicts(t, a, b)
				for rel, want := range map[string]string{"d/doc": "v2, important", "d/new": "added"} {
					if got := mustReadFile(t, filepath.Join(a, filepath.FromSlash(rel))); got != want {
						t.Errorf("%s: %q", rel, got)
					}
				}
				for _, rel := range []string{"d/junk", "junk"} {
					if _, err := os.Stat(filepath.Join(b, filepath.FromSlash(rel))); !os.IsNotExist(err) {
						t.Errorf("the deletion of %s was undone", rel)
					}
				}
			})
		}
	}
}

// The losing version of a conflict must be safe on disk before the winning one replaces the file.
func TestConflictCopyIsPlacedBeforePrimary(t *testing.T) {
	for _, failConflict := range []bool{true, false} {
		t.Run(fmt.Sprintf("failConflict=%v", failConflict), func(t *testing.T) {
			cloud := newFaultyCloud(t)
			a, b := t.TempDir(), t.TempDir()
			ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
			mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
			write(t, a, "doc", "base")
			syncOK(t, ma, mb)
			write(t, a, "doc", "written on a")
			write(t, b, "doc", "written on b, later")
			syncOK(t, ma) // publishes a's version
			cloud.down.Store(true)
			_, _ = mb.SyncOnce(context.Background(), SyncOptions{})
			cloud.down.Store(false)

			// B wins and keeps its file; A's version has to appear as a copy next to it. On A it is
			// the other way round: the copy of its own version comes first, then the replacement.
			syncOK(t, mb)
			var phase atomic.Int64
			cloud.beforeGet(func(string, int64, int64) error {
				if failConflict || phase.Add(1) > 1 {
					return errOffline
				}
				return nil
			})
			_, err := ma.SyncOnce(context.Background(), SyncOptions{})
			doc := mustReadFile(t, filepath.Join(a, "doc"))
			var copyText string
			for p := range treeSnapshot(t, a) {
				if strings.Contains(p, "conflict") {
					copyText = mustReadFile(t, filepath.Join(a, p))
				}
			}
			if doc != "written on a" && copyText != "written on a" {
				t.Fatalf("a's own version is nowhere on its disk (err=%v): doc=%q copy=%q", err, doc, copyText)
			}
			cloud.beforeGet(nil)
			syncOK(t, ma, mb, ma)
			assertTreesEqual(t, "a", a, "b", b)
			if n := len(treeSnapshot(t, a)); n != 2 {
				t.Fatalf("want the file and one conflict copy, got %v", treeSnapshot(t, a))
			}
		})
	}
}

// Someone edits, creates, or deletes files while their new versions are being downloaded.
func TestLocalChangesDuringDownloadSurvive(t *testing.T) {
	cloud := newFaultyCloud(t)
	a, b := t.TempDir(), t.TempDir()
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
	for i := range 6 {
		write(t, a, fmt.Sprintf("f%d", i), fmt.Sprintf("old %d", i))
	}
	syncOK(t, ma, mb)
	for i := range 6 {
		write(t, a, fmt.Sprintf("f%d", i), fmt.Sprintf("new from a %d", i))
	}
	write(t, a, "fresh", "fresh from a")
	syncOK(t, ma)

	var once atomic.Bool
	cloud.beforeGet(func(string, int64, int64) error {
		if once.CompareAndSwap(false, true) {
			write(t, b, "f1", "edited on b meanwhile")
			write(t, b, "fresh", "created on b meanwhile")
		}
		return nil
	})
	if _, err := mb.SyncOnce(context.Background(), SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	cloud.beforeGet(nil)
	syncOK(t, ma, mb, ma, mb)
	assertTreesEqual(t, "a", a, "b", b)
	all := map[string]bool{}
	for p := range treeSnapshot(t, b) {
		all[mustReadFile(t, filepath.Join(b, p))] = true
	}
	for _, want := range []string{
		"edited on b meanwhile", "new from a 1", "created on b meanwhile", "fresh from a",
		"new from a 0", "new from a 2", "new from a 5",
	} {
		if !all[want] {
			t.Errorf("lost %q; have %v", want, all)
		}
	}
}

// A pass that runs in the middle of "rm -rf" must not bring back what is already gone.
func TestPassDuringRecursiveDeleteDoesNotUndoIt(t *testing.T) {
	cloud := newFaultyCloud(t)
	a, b := t.TempDir(), t.TempDir()
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
	for i := range 30 {
		write(t, a, fmt.Sprintf("tree/%d/%d", i%5, i), fmt.Sprint(i))
	}
	write(t, a, "other", "v1")
	syncOK(t, ma, mb)

	// The deletion finishes after B's scan, while B downloads an unrelated file.
	write(t, a, "other", "v2 from a")
	syncOK(t, ma)
	cloud.beforePoll(func() { _ = os.RemoveAll(filepath.Join(b, "tree")) })
	syncOK(t, mb)
	cloud.beforePoll(nil)
	if _, err := os.Stat(filepath.Join(b, "tree")); !os.IsNotExist(err) {
		t.Fatalf("the pass brought the deleted directory back: %v", treeSnapshot(t, b))
	}
	syncOK(t, mb, ma, mb)
	assertTreesEqual(t, "a", a, "b", b)
	if got := treeSnapshot(t, a); len(got) != 1 {
		t.Fatalf("want only the unrelated file, got %v", got)
	}
}

// Many files cost few requests, and those overlap.
func TestPullMergesRangesAndDownloadsInParallel(t *testing.T) {
	cloud := newFaultyCloud(t)
	a, b := t.TempDir(), t.TempDir()
	ma := newTestPeer(t, cloud, [32]byte{1}, "a", nil, bidi(a))
	mb := newTestPeer(t, cloud, [32]byte{1}, "b", nil, bidi(b))
	ma.cfg.TargetPackSize = 1 << 20
	for i := range 3000 {
		write(t, a, fmt.Sprintf("d%d/f%d", i%50, i), noise(i, 2_000))
	}
	syncOK(t, ma)
	packs := int64(len(ma.Engine().KnownPacks()))
	if packs < 4 {
		t.Fatalf("only %d packs; the test needs several", packs)
	}
	var running, peak atomic.Int64
	cloud.beforeGet(func(string, int64, int64) error {
		n := running.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
		running.Add(-1)
		return nil
	})
	syncOK(t, mb)
	assertTreesEqual(t, "a", a, "b", b)
	if got := cloud.packGets.Load(); got > packs {
		t.Fatalf("%d range requests for %d packs", got, packs)
	}
	if peak.Load() < 2 {
		t.Fatal("the downloads ran one after the other")
	}
	// A second identical folder needs no download at all.
	gets := cloud.packGets.Load()
	for i := range 100 {
		write(t, a, fmt.Sprintf("copy/f%d", i), noise(i, 2_000))
	}
	syncOK(t, ma, mb)
	assertTreesEqual(t, "a", a, "b", b)
	if got := cloud.packGets.Load() - gets; got != 0 {
		t.Fatalf("%d downloads for content that is already here", got)
	}
}

func TestBatchAndSpanLimits(t *testing.T) {
	for _, r := range [][2]int{{0, 0}, {1, 1}, {placeBatchFiles, 1}, {placeBatchFiles + 1, 2}, {3 * placeBatchFiles, 3}} {
		if got := batchPuts(r[0], 0, func(int) int64 { return 1 }); len(got) != r[1] {
			t.Errorf("%d small files: %d batches, want %d", r[0], len(got), r[1])
		}
	}
	got := batchPuts(4, 0, func(i int) int64 { return []int64{placeBatchBytes * 3, 1, 1, placeBatchBytes}[i] })
	if fmt.Sprint(got) != "[[0 1] [1 4]]" {
		t.Errorf("batches around large files: %v", got)
	}

	rec := func(pack string, off, n int64) hsync.BlobRecord {
		return hsync.BlobRecord{Hash: fmt.Sprint(pack, off), RemoteID: pack, PackOffset: off, EncLen: n}
	}
	spans := mergeSpans([]hsync.BlobRecord{
		rec("p", 100, 10), rec("p", 0, 100), // adjacent, out of order
		rec("p", 110+fetchMaxGap, 5),                         // small gap: joined
		rec("p", 115+2*fetchMaxGap+1, 5),                     // gap too large
		rec("q", 0, 10),                                      // another pack
		rec("r", 0, fetchMaxSpan), rec("r", fetchMaxSpan, 1), // span too large
	})
	var shape []string
	for _, s := range spans {
		shape = append(shape, fmt.Sprintf("%s:%d+%d/%d", s.remoteID, s.start, s.end-s.start, len(s.blobs)))
	}
	want := fmt.Sprintf("[p:0+%d/3 p:%d+5/1 q:0+10/1 r:0+%d/1 r:%d+1/1]", 115+fetchMaxGap, 116+2*fetchMaxGap, fetchMaxSpan, fetchMaxSpan)
	if fmt.Sprint(shape) != want {
		t.Errorf("spans\n got %v\nwant %s", shape, want)
	}

	var whole []hsync.BlobRecord // a pack is a little larger than its target size
	for off := int64(0); off < 32<<20+50_000; off += 1 << 20 {
		whole = append(whole, rec("s", off, 1<<20))
	}
	if spans = mergeSpans(whole); len(spans) != 2 || min(len(spans[0].blobs), len(spans[1].blobs)) < 15 {
		t.Errorf("a pack of %d MiB is read in %d parts", len(whole), len(spans))
	}
}

// copyLiveState copies the state directory of a running Manager. The files left out carry locks,
// which keep Windows from reading them, and are made anew at every start.
func copyLiveState(t *testing.T, dst, src string) {
	t.Helper()
	err := filepath.WalkDir(src, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, p)
		if err != nil {
			return err
		}
		if d.IsDir() {
			return os.MkdirAll(filepath.Join(dst, rel), 0o700)
		}
		if strings.HasSuffix(p, ".lock") || strings.HasSuffix(p, "-shm") {
			return nil
		}
		raw, err := os.ReadFile(p)
		if os.IsNotExist(err) && strings.HasSuffix(p, ".tmp") {
			return nil // renamed since the directory was read; the cache does without it
		}
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(dst, rel), raw, 0o600)
	})
	if err != nil {
		t.Error(err)
	}
}
