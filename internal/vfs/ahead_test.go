package vfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
)

// breakingCloud fails downloads that broken says so about.
type breakingCloud struct {
	*farCloud
	mu     sync.Mutex
	broken func(size int64) bool
}

func (c *breakingCloud) GetRange(ctx context.Context, id string, off, n int64) ([]byte, error) {
	c.mu.Lock()
	fail := c.broken != nil && c.broken(n)
	c.mu.Unlock()
	if fail {
		c.gets.Add(1)
		return nil, errors.New("broken")
	}
	return c.farCloud.GetRange(ctx, id, off, n)
}

type scattered struct {
	*FS
	cloud *breakingCloud
	small [][]byte // /dir/0, /dir/1, ...
	large []byte   // /other/0
}

// treePath is where a file is in /tree, which has the same files again: in directories that are in one pack
// each.
func treePath(i int) string {
	p := i / scatteredPerPack
	return fmt.Sprintf("/tree/%d/%d/%d/%d", p/6, p%6, i%scatteredPerPack/5, i)
}

const (
	scatteredPacks   = 24
	scatteredPerPack = 10
	scatteredFiller  = 600 << 10 // more than aheadMaxGap
)

// scatteredVault is the metadata and the cloud of a vault with a directory whose small files are in many
// packs, a few in each. Most of a pack is about something else.
var scatteredVault = sync.OnceValues(func() (vault fstest.MapFS, contents [][]byte) {
	dir, err := os.MkdirTemp("", "")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)
	must := func(err error) {
		if err != nil {
			panic(err)
		}
	}
	m, err := meta.Open(filepath.Join(dir, "meta.db"))
	must(err)
	c, err := cache.New(filepath.Join(dir, "staging"), filepath.Join(dir, "cache"), 1<<20)
	must(err)
	b, err := store.NewLocalDir(filepath.Join(dir, "cloud"), 0)
	must(err)
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence = 0
	f := New(DefaultConfig(), pcfg, [32]byte{7}, m, c, b)
	d, err := f.Mkdir(1, "dir", 0o755)
	must(err)
	other, err := f.Mkdir(1, "other", 0o755)
	must(err)
	r := rand.NewChaCha8([32]byte{1})
	add := func(parent int64, name, size int) {
		data := make([]byte, size)
		_, _ = r.Read(data)
		n, err := f.CreateFile(parent, fmt.Sprint(name), 0o644)
		must(err)
		_, err = f.WriteAt(context.Background(), n.Ino, data, 0)
		must(err)
		if parent == d.Ino || name == 0 {
			contents = append(contents, data)
		}
	}
	for p := range scatteredPacks {
		add(other.Ino, p, scatteredFiller)
		for i := range scatteredPerPack {
			add(d.Ino, p*scatteredPerPack+i, 3000+50*i)
		}
		must(f.FlushAll(context.Background()))
	}
	for i, data := range contents[1:] { // each blob is in the cloud once
		dir, err := f.MkdirAll(path.Dir(treePath(i)), 0o755)
		must(err)
		n, err := f.CreateFile(dir.Ino, fmt.Sprint(i), 0o644)
		must(err)
		_, err = f.WriteAt(context.Background(), n.Ino, data, 0)
		must(err)
	}
	must(f.FlushAll(context.Background()))
	f.Stop()
	must(m.Close())

	vault = make(fstest.MapFS)
	must(filepath.WalkDir(dir, func(p string, e os.DirEntry, err error) error {
		rel, _ := filepath.Rel(dir, p)
		if rel = filepath.ToSlash(rel); err != nil || e.IsDir() || rel != "meta.db" && !strings.HasPrefix(rel, "cloud/") {
			return err
		}
		data, err := os.ReadFile(p)
		vault[rel] = &fstest.MapFile{Data: data, Mode: 0o644}
		return err
	}))
	return vault, contents
})

func newScattered(t *testing.T, cacheSize int64) *scattered {
	t.Helper()
	vault, contents := scatteredVault()
	dir := t.TempDir()
	if err := os.CopyFS(dir, vault); err != nil {
		t.Fatal(err)
	}
	m, err := meta.Open(filepath.Join(dir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	c, err := cache.New(filepath.Join(dir, "staging"), filepath.Join(dir, "cache"), cacheSize)
	if err != nil {
		t.Fatal(err)
	}
	b, err := store.NewLocalDir(filepath.Join(dir, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	s := &scattered{cloud: &breakingCloud{farCloud: newFarCloud(b, 40*time.Millisecond, 100e6, 1e9)}, large: contents[0], small: contents[1:]}
	s.FS = New(DefaultConfig(), pack.DefaultConfig(), [32]byte{7}, m, c, s.cloud)
	t.Cleanup(s.Stop)
	s.cold(t)
	return s
}

// cold forgets everything but the distance of the cloud.
func (s *scattered) cold(t *testing.T) {
	t.Helper()
	if _, _, err := s.Evict("/"); err != nil {
		t.Fatal(err)
	}
	if err := s.cache.ClearCleanCache(); err != nil {
		t.Fatal(err)
	}
	s.ResetColdReadState()
	s.rttEWMANS.Store(int64(40 * time.Millisecond))
	s.cloud.gets.Store(0)
	s.cloud.bytes.Store(0)
}

func (s *scattered) read(t *testing.T, i int) {
	t.Helper()
	s.readPath(t, fmt.Sprintf("/dir/%d", i), i)
}

func (s *scattered) readPath(t *testing.T, name string, i int) {
	t.Helper()
	n, err := s.LookupPath(name)
	if err != nil {
		t.Error(err)
		return
	}
	buf := make([]byte, n.Size)
	if _, err := s.ReadAt(t.Context(), n.Ino, buf, 0); err != nil || !bytes.Equal(buf, s.small[i]) {
		t.Errorf("%s: wrong content, %v", name, err)
	}
}

// idle waits until nothing is fetched ahead anymore.
func (s *scattered) idle(t *testing.T) {
	t.Helper()
	for end := time.Now().Add(20 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		s.ahead.mu.Lock()
		n, size := s.ahead.requests, s.ahead.bytes
		s.ahead.mu.Unlock()
		if n == 0 && size == 0 {
			return
		}
		if time.Now().After(end) {
			t.Fatalf("%d requests with %d bytes are still on their way", n, size)
		}
	}
}

// dropRAM leaves only what is on the disk.
func (s *scattered) dropRAM() {
	n := s.cache.RAMCap()
	s.cache.SetRAMCap(0)
	s.cache.SetRAMCap(n)
}

func TestScatteredFilesComeTogether(t *testing.T) {
	s := newScattered(t, 1<<30)
	order := rand.New(rand.NewPCG(1, 2)).Perm(len(s.small))
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := w; i < len(order); i += 8 {
				s.read(t, order[i])
			}
		}()
	}
	wg.Wait()
	s.idle(t)
	gets, size := s.cloud.gets.Load(), s.cloud.bytes.Load()
	t.Logf("%d files with %d requests and %d KiB", len(order), gets, size>>10)
	if gets > int64(len(order)/4) {
		t.Errorf("%d requests for %d files", gets, len(order))
	}
	if size > scatteredPacks*scatteredFiller/2 { // until there is a plan, some packs come as a whole
		t.Errorf("%d bytes for files of 4 KB", size)
	}
	s.ahead.mu.Lock()
	defer s.ahead.mu.Unlock()
	if n := s.ahead.plans.Load(); n != 0 {
		t.Errorf("there are still %d plans", n)
	}
}

// Readers that go through the files in order do not wait for one pack after the other.
func TestFilesInOrderComeTogether(t *testing.T) {
	s := newScattered(t, 1<<30)
	var next atomic.Int64
	var wg sync.WaitGroup
	begin := time.Now()
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := int(next.Add(1)) - 1; i < len(s.small); i = int(next.Add(1)) - 1 {
				s.read(t, i)
			}
		}()
	}
	wg.Wait()
	gets := s.cloud.gets.Load()
	t.Logf("%d files with %d requests in %s, at most %d at once", len(s.small), gets, time.Since(begin), s.cloud.widest)
	if gets > 3*scatteredPacks {
		t.Errorf("%d requests for %d packs", gets, scatteredPacks)
	}
	if s.cloud.widest < scatteredPacks/4 {
		t.Errorf("only %d requests at once", s.cloud.widest)
	}
}

// checkBound checks that not more was fetched ahead than the reads have earned. Two misses in what one request
// brings are enough for that one.
func (s *scattered) checkBound(t *testing.T, reads int64) {
	t.Helper()
	ahead, hits := s.Metrics.AheadFetches.Load(), s.Metrics.PrefetchHits.Load()
	misses := reads - hits
	t.Logf("%d requests ahead after %d reads, of which %d did not have to wait; %d in all", ahead, reads, hits, s.cloud.gets.Load())
	if most := misses + misses/2 + aheadHitPays*hits; ahead == 0 || ahead > most || most >= scatteredPacks {
		t.Errorf("they have earned %d", most)
	}
}

// In a tree of small directories, each directory is in one pack.
func TestTreesComeTogether(t *testing.T) {
	for _, readers := range []int{1, 8} {
		s := newScattered(t, 1<<30)
		var next atomic.Int64
		var wg sync.WaitGroup
		begin := time.Now()
		for range readers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := int(next.Add(1)) - 1; i < len(s.small); i = int(next.Add(1)) - 1 {
					s.readPath(t, treePath(i), i)
				}
			}()
		}
		wg.Wait()
		gets := s.cloud.gets.Load()
		t.Logf("%d readers: %d files with %d requests in %s, at most %d at once", readers, len(s.small), gets, time.Since(begin), s.cloud.widest)
		if gets > 3*scatteredPacks {
			t.Errorf("%d requests for %d packs", gets, scatteredPacks)
		}
		if s.cloud.widest < scatteredPacks/6 {
			t.Errorf("only %d requests at once", s.cloud.widest)
		}
	}
}

// Somebody who reads one file here and there gets no trees.
func TestFewFilesOfATree(t *testing.T) {
	s := newScattered(t, 1<<30)
	const reads = 6 // so that they have not earned everything that there is
	for i := range reads {
		at := i * 41 % len(s.small)
		s.readPath(t, treePath(at), at)
		s.idle(t)
	}
	s.checkBound(t, reads)
}

// What nobody reads costs no more time of a connection than the reads that had to wait.
func TestFetchingAheadIsBounded(t *testing.T) {
	s := newScattered(t, 1<<30)
	const reads = 6 // so that they have not earned everything that there is
	for i := range reads { // one in each pack
		s.read(t, i*scatteredPerPack)
		s.idle(t)
	}
	s.checkBound(t, reads)
}

// Files that are together already need no plan.
func TestNoPlanForOnePack(t *testing.T) {
	s := newScattered(t, 1<<30)
	for i := range scatteredPerPack {
		s.read(t, i)
	}
	if n := s.Metrics.AheadFetches.Load(); n != 0 {
		t.Errorf("%d requests ahead for files of one pack", n)
	}
}

func TestFetchingAheadLeavesTheCacheAlone(t *testing.T) {
	const size = 3 << 20
	s := newScattered(t, size)
	hot := func() (string, []byte) {
		n, err := s.LookupPath("/other/0")
		if err != nil {
			t.Fatal(err)
		}
		exts, err := s.meta.GetExtents(n.Ino)
		if err != nil || len(exts) != 1 {
			t.Fatal(len(exts), err)
		}
		buf := make([]byte, n.Size)
		if _, err := s.ReadAt(t.Context(), n.Ino, buf, 0); err != nil {
			t.Fatal(err)
		}
		return exts[0].Blob.Hash, buf
	}
	hash, data := hot()
	if !bytes.Equal(data, s.large) {
		t.Fatal("wrong content")
	}
	for range 3 {
		s.dropRAM()
		hot()
	}
	if !s.cache.OnDisk(hash) {
		t.Fatal("a file that is read again and again is not on the disk")
	}
	for i := range len(s.small) / 2 {
		s.read(t, i*2)
	}
	s.idle(t)
	if !s.cache.OnDisk(hash) {
		t.Error("it was evicted for files that were fetched ahead")
	}
	if n := s.cache.CacheBytes(); n > size+s.cache.RAMCap() {
		t.Errorf("%d bytes are in a cache for %d", n, size)
	}
}

func TestFetchingAheadFails(t *testing.T) {
	s := newScattered(t, 1<<30)
	s.cloud.broken = func(size int64) bool { return size > 8<<10 } // more than one file
	order := rand.New(rand.NewPCG(3, 4)).Perm(len(s.small))[:60]
	for _, i := range order {
		s.read(t, i)
	}
	s.idle(t)
	if n := s.ahead.plans.Load(); n != 0 || s.Metrics.AheadFetches.Load() != 0 {
		t.Errorf("there are still %d plans", n)
	}
	t.Logf("%d requests for 60 files", s.cloud.gets.Load())
	s.cloud.mu.Lock()
	s.cloud.broken = nil
	s.cloud.mu.Unlock()
	for i := range s.small {
		s.read(t, i)
	}
}

func TestStopWhileFetchingAhead(t *testing.T) {
	s := newScattered(t, 1<<30)
	s.cloud.rtt = time.Minute
	s.rttEWMANS.Store(int64(40 * time.Millisecond))
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	for i := range 12 {
		n, err := s.LookupPath(fmt.Sprintf("/dir/%d", i*scatteredPerPack))
		if err != nil {
			t.Fatal(err)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = s.ReadAt(ctx, n.Ino, make([]byte, n.Size), 0)
		}()
	}
	for end := time.Now().Add(10 * time.Second); s.ahead.plans.Load() == 0 && time.Now().Before(end); {
		time.Sleep(time.Millisecond)
	}
	cancel()
	wg.Wait()
	begin := time.Now()
	s.Stop()
	if d := time.Since(begin); d > 5*time.Second {
		t.Errorf("stopping took %s", d)
	}
	s.idle(t)
}

func TestFetch(t *testing.T) {
	s := newScattered(t, 1<<30)
	res, err := s.Fetch(t.Context(), []string{"/dir/1", "dir/25", "/dir/1", "/dir/none", "/none/1"})
	if err != nil {
		t.Fatal(err)
	}
	want := int64(len(s.small[1]) + len(s.small[25]))
	if res.Files != 3 || res.Bytes != want || res.Fetched != want || res.LeftOut != 0 || res.Missing != 2 || strings.Join(res.Examples, " ") != "/dir/none /none/1" {
		t.Errorf("%+v", res)
	}
	if n := s.cloud.gets.Load(); n != 2 {
		t.Errorf("%d requests for two files", n)
	}
	s.read(t, 1)
	s.read(t, 25)
	if n := s.cloud.gets.Load(); n != 2 {
		t.Errorf("%d requests: they are read from the cloud again", n)
	}

	if res, err = s.Fetch(t.Context(), []string{"/dir"}); err != nil || res.Files != len(s.small) || res.Fetched != res.Bytes-want {
		t.Errorf("%+v, %v", res, err)
	}
	if n := s.cloud.gets.Load(); n > 2+scatteredPacks {
		t.Errorf("%d requests for a directory in %d packs", n, scatteredPacks)
	}
	n := s.cloud.gets.Load()
	s.dropRAM()
	for i := range s.small {
		s.read(t, i)
	}
	if res, err = s.Fetch(t.Context(), []string{"/dir"}); err != nil || res.Fetched != 0 || res.LeftOut != 0 {
		t.Errorf("%+v, %v", res, err)
	}
	if m := s.cloud.gets.Load(); m != n {
		t.Errorf("%d more requests for what is there", m-n)
	}

	s.cold(t)
	s.cloud.broken = func(int64) bool { return true }
	if res, err = s.Fetch(t.Context(), []string{"/"}); err == nil || res.Fetched != 0 {
		t.Errorf("%+v, %v while the cloud is broken", res, err)
	}
	if n := s.cloud.gets.Load(); n > 2*fetchRequests {
		t.Errorf("it goes on after an error: %d requests", n)
	}
	s.cloud.broken = nil
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err = s.Fetch(ctx, []string{"/"}); !errors.Is(err, context.Canceled) {
		t.Errorf("%v after it was canceled", err)
	}
}

func TestFetchMoreThanFits(t *testing.T) {
	const size = 5 * scatteredFiller
	s := newScattered(t, size)
	res, err := s.Fetch(t.Context(), []string{"/dir", "/other"})
	if err != nil {
		t.Fatal(err)
	}
	if res.Fetched > size || res.Fetched < size/2 || res.Fetched+res.LeftOut != res.Bytes {
		t.Errorf("%+v with a cache of %d", res, size)
	}
	n := s.cloud.gets.Load()
	for i := range s.small {
		s.read(t, i)
	}
	if m := s.cloud.gets.Load(); m != n {
		t.Errorf("what was asked for first is not there: %d more requests", m-n)
	}
	// What is asked for now matters more than what was before.
	if res, err = s.Fetch(t.Context(), []string{"/other/20", "/other/21"}); err != nil || res.LeftOut != 0 || res.Fetched != res.Bytes {
		t.Errorf("%+v, %v", res, err)
	}
}

func TestPinDownloadsTogether(t *testing.T) {
	s := newScattered(t, 1<<30)
	if n, err := s.Pin(t.Context(), "/dir", true, true); err != nil || n != len(s.small)+1 {
		t.Fatal(n, err)
	}
	if n := s.cloud.gets.Load(); n > scatteredPacks {
		t.Errorf("%d requests for a directory in %d packs", n, scatteredPacks)
	}
	if s.cloud.widest < 4 {
		t.Errorf("only %d of them at once", s.cloud.widest)
	}
	if n, err := s.LookupPath("/dir/7"); err != nil || n.State != meta.StateCachedClean {
		t.Errorf("%+v, %v", n, err)
	}
	s.cloud.broken = func(int64) bool { return true }
	s.dropRAM()
	for i := range s.small {
		s.read(t, i)
	}
}

func TestLargeRangesInParts(t *testing.T) {
	s := newScattered(t, 1<<30)
	const size = minPartSize*5 + 123
	whole := make([]byte, size)
	_, _ = rand.NewChaCha8([32]byte{2}).Read(whole)
	id, err := s.cloud.PutPack(t.Context(), "large", whole)
	if err != nil {
		t.Fatal(err)
	}
	get := func(off, n int64) ([]byte, int64, error) {
		s.speedEWMA.Store(500e3) // so slow that a part has the least size
		s.cloud.gets.Store(0)
		got, err := s.getRange(t.Context(), id, off, n)
		return got, s.cloud.gets.Load(), err
	}
	if got, n, err := get(7, size-7); err != nil || !bytes.Equal(got, whole[7:]) || n != 5 {
		t.Errorf("%d bytes with %d requests, %v", len(got), n, err)
	}
	if got, n, err := get(5, 2*minPartSize-1); err != nil || !bytes.Equal(got, whole[5:2*minPartSize+4]) || n != 1 {
		t.Errorf("%d bytes with %d requests, %v", len(got), n, err)
	}
	calls := 0
	s.cloud.broken = func(int64) bool { calls++; return calls == 3 }
	if _, _, err := get(0, size); err == nil || !strings.Contains(err.Error(), "broken") {
		t.Errorf("%v although a part is missing", err)
	}
}
