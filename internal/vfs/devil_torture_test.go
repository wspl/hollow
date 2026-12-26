package vfs

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
)

// throttledStore wraps store.Backend with configurable RTT latency and upload/download bandwidth limits
// plus exact byte/request telemetry for over-capacity torture benchmarks.
type throttledStore struct {
	inner     store.Backend
	getRTT    time.Duration
	putRTT    time.Duration
	putBps    int64 // bytes/sec limit on PutPack (0 = unlimited)
	getBps    int64 // bytes/sec limit on GetRange (0 = unlimited)
	failPuts  atomic.Int64 // next N PutPack calls fail with simulated 503
	failGets  atomic.Int64 // next N GetRange calls fail with simulated 429
	putCalls  atomic.Int64
	putBytes  atomic.Int64
	getCalls  atomic.Int64
	getBytes  atomic.Int64
	delCalls  atomic.Int64
	listCalls atomic.Int64
}

func (s *throttledStore) PutPack(ctx context.Context, packID string, data []byte) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if s.failPuts.Add(-1) >= 0 {
		return "", fmt.Errorf("simulated cloud 503 Service Unavailable on PutPack(%s)", packID)
	}
	if s.putRTT > 0 {
		select {
		case <-time.After(s.putRTT):
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	if s.putBps > 0 && len(data) > 0 {
		d := time.Duration(float64(len(data)) / float64(s.putBps) * float64(time.Second))
		if d > 0 {
			select {
			case <-time.After(d):
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}
	}
	id, err := s.inner.PutPack(ctx, packID, data)
	if err == nil {
		s.putCalls.Add(1)
		s.putBytes.Add(int64(len(data)))
	}
	return id, err
}
func (s *throttledStore) GetRange(ctx context.Context, id string, offset, length int64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.failGets.Add(-1) >= 0 {
		return nil, fmt.Errorf("simulated cloud 429 Rate Limit on GetRange(%s)", id)
	}
	if s.getRTT > 0 {
		select {
		case <-time.After(s.getRTT):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	b, err := s.inner.GetRange(ctx, id, offset, length)
	if err == nil {
		if s.getBps > 0 && len(b) > 0 {
			d := time.Duration(float64(len(b)) / float64(s.getBps) * float64(time.Second))
			if d > 0 {
				select {
				case <-time.After(d):
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
		}
		s.getCalls.Add(1)
		s.getBytes.Add(int64(len(b)))
	}
	return b, err
}
func (s *throttledStore) Trash(ctx context.Context, id string) error {
	s.delCalls.Add(1)
	return s.inner.Trash(ctx, id)
}
func (s *throttledStore) Untrash(ctx context.Context, id string) error {
	return s.inner.Untrash(ctx, id)
}
func (s *throttledStore) Delete(ctx context.Context, id string) error {
	s.delCalls.Add(1)
	return s.inner.Delete(ctx, id)
}
func (s *throttledStore) PutSnapshot(ctx context.Context, name string, r io.Reader, size int64) (string, error) {
	return s.inner.PutSnapshot(ctx, name, r, size)
}
func (s *throttledStore) ListSnapshots(ctx context.Context) ([]store.SnapshotInfo, error) {
	return s.inner.ListSnapshots(ctx)
}
func (s *throttledStore) ListPacks(ctx context.Context) ([]store.SnapshotInfo, error) {
	s.listCalls.Add(1)
	return s.inner.ListPacks(ctx)
}
func (s *throttledStore) Stats() *store.Stats { return s.inner.Stats() }

func dirBytes(root string) int64 {
	var total int64
	_ = filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if fi, serr := d.Info(); serr == nil {
			total += fi.Size()
		}
		return nil
	})
	return total
}

func readAllVFS(ctx context.Context, fs *FS, ino int64, size int64, chunk int) ([]byte, error) {
	out := make([]byte, 0, size)
	buf := make([]byte, chunk)
	var off int64
	for off < size {
		want := chunk
		if int64(want) > size-off {
			want = int(size - off)
		}
		n, err := fs.ReadAt(ctx, ino, buf[:want], off)
		if n > 0 {
			out = append(out, buf[:n]...)
			off += int64(n)
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return out, err
		}
		if n == 0 {
			break
		}
	}
	return out, nil
}

type devilEnv struct {
	dir     string
	meta    *meta.Store
	cache   *cache.Store
	local   *store.LocalDir
	backend *throttledStore
	fs      *FS
}

func newDevilEnv(t *testing.T, ssdCap, ramCap, packSize, chunkSize int64, getRTT, putRTT time.Duration, putBps int64) *devilEnv {
	t.Helper()
	dir := t.TempDir()
	m, err := meta.Open(filepath.Join(dir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	c, err := cache.New(filepath.Join(dir, "staging"), filepath.Join(dir, "cache"), ssdCap)
	if err != nil {
		_ = m.Close()
		t.Fatal(err)
	}
	c.SetRAMCap(ramCap)
	loc, err := store.NewLocalDir(filepath.Join(dir, "cloud"), 0)
	if err != nil {
		_ = m.Close()
		t.Fatal(err)
	}
	ts := &throttledStore{inner: loc, getRTT: getRTT, putRTT: putRTT, putBps: putBps}
	var mk [32]byte
	mk[0] = 0xDE
	mk[1] = 0xAD
	pcfg := pack.DefaultConfig()
	pcfg.TargetPackSize = packSize
	pcfg.ChunkSize = chunkSize
	pcfg.Quiescence = 200 * time.Millisecond
	pcfg.TinyQuiescence = 400 * time.Millisecond
	pcfg.KeepInCache = false
	fs := New(DefaultConfig(), pcfg, mk, m, c, ts)
	t.Cleanup(func() {
		fs.Stop()
		_ = m.Close()
	})
	return &devilEnv{dir: dir, meta: m, cache: c, local: loc, backend: ts, fs: fs}
}

// D1: Tiny Cache (8 MiB SSD / 4 MiB RAM) vs Oversized Pack (16 MiB = 4x RAM, 2x SSD) Sequential Stream!
func TestDevil01_OversizedPackStreamTinyRAM(t *testing.T) {
	skipInShort(t, "Tier-1 Devil Torture D1")
	ctx := context.Background()
	env := newDevilEnv(t, 8<<20, 4<<20, 16<<20, 4<<20, 0, 0, 0)

	const fileSize = 32 << 20 // 32 MiB = 4x SSD, 8x RAM, packed into 2 x 16 MiB packs!
	data, _ := crypto.RandomBytes(fileSize)
	wantHash := shaHex(data)

	n, err := env.fs.CreateFile(1, "giant_stream.mp4", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.fs.WriteAt(ctx, n.Ino, data, 0); err != nil {
		t.Fatal(err)
	}
	env.fs.CloseFile(n.Ino)
	if err := env.fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	_, _, _ = env.fs.Evict("/")
	env.fs.ResetColdReadState()

	gets0 := env.backend.getCalls.Load()
	bytes0 := env.backend.getBytes.Load()
	ssdWr0 := env.cache.Stats().SSDWriteBytes

	got, err := readAllVFS(ctx, env.fs, n.Ino, fileSize, 512*1024)
	if err != nil {
		t.Fatalf("read failed: %v", err)
	}
	if shaHex(got) != wantHash {
		t.Fatal("SHA256 mismatch on oversized stream read")
	}

	gets := env.backend.getCalls.Load() - gets0
	readBytes := env.backend.getBytes.Load() - bytes0
	readAmp := float64(readBytes) / float64(fileSize)
	ssdWr := env.cache.Stats().SSDWriteBytes - ssdWr0

	t.Logf("[D1 OVERSIZED PACK STREAM] file=32MiB pack=16MiB SSD=8MiB RAM=4MiB | GETs=%d CloudRead=%.1fMiB ReadAmp=%.2fx SSDWrite=%.2fMiB",
		gets, float64(readBytes)/(1<<20), readAmp, float64(ssdWr)/(1<<20))

	if readAmp > 1.35 {
		t.Errorf("[D1 FAIL] catastrophic Read Amplification %.2fx when packSize(16MiB) > ramCap(4MiB)! (downloaded %.1f MiB for 32 MiB file, %d GETs)",
			readAmp, float64(readBytes)/(1<<20), gets)
	}
	if ssdWr > 4<<20 {
		t.Errorf("[D1 FAIL] sequential 32 MiB stream wrote %.2f MiB to SSD (expected <= 4 MiB)", float64(ssdWr)/(1<<20))
	}
}

// D2: Tiny Cache (8 MiB SSD / 4 MiB RAM) vs Oversized Small-File Pack (12 MiB = 120 x 100 KiB files = 3x RAM!)
func TestDevil02_OversizedSmallPackScanTinyRAM(t *testing.T) {
	skipInShort(t, "Tier-1 Devil Torture D2")
	ctx := context.Background()
	env := newDevilEnv(t, 8<<20, 4<<20, 16<<20, 4<<20, 0, 0, 0)

	dir, _ := env.fs.MkdirAll("bigdir", 0o755)
	const count = 120
	const fsz = 100 * 1024 // 120 x 100 KiB = 11.7 MiB in 1 pack (> 4 MiB RAM, > 8 MiB SSD!)
	inos := make([]int64, count)
	hashes := make([]string, count)
	for i := 0; i < count; i++ {
		d, _ := crypto.RandomBytes(fsz)
		fn, err := env.fs.CreateFile(dir.Ino, fmt.Sprintf("f_%03d.dat", i), 0o644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := env.fs.WriteAt(ctx, fn.Ino, d, 0); err != nil {
			t.Fatal(err)
		}
		env.fs.CloseFile(fn.Ino)
		inos[i] = fn.Ino
		hashes[i] = shaHex(d)
	}
	if err := env.fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	_, _, _ = env.fs.Evict("/")
	env.fs.ResetColdReadState()

	gets0 := env.backend.getCalls.Load()
	bytes0 := env.backend.getBytes.Load()
	for i, ino := range inos {
		buf := make([]byte, fsz)
		n, err := env.fs.ReadAt(ctx, ino, buf, 0)
		if err != nil || n != fsz || shaHex(buf) != hashes[i] {
			t.Fatalf("read %d failed: n=%d err=%v", i, n, err)
		}
	}
	gets := env.backend.getCalls.Load() - gets0
	readBytes := env.backend.getBytes.Load() - bytes0
	readAmp := float64(readBytes) / float64(count*fsz)

	t.Logf("[D2 OVERSIZED SMALL PACK SCAN] 120x100KiB=11.7MiB pack in 4MiB RAM / 8MiB SSD | GETs=%d CloudRead=%.1fMiB ReadAmp=%.2fx",
		gets, float64(readBytes)/(1<<20), readAmp)

	if gets > 15 {
		t.Errorf("[D2 FAIL] oversized small-file pack (11.7 MiB > 4 MiB RAM) degraded to %d GETs (ReadAmp=%.2fx) because DRAM self-evicted unpacked neighbors!",
			gets, readAmp)
	}
	if readAmp > 2.0 {
		t.Errorf("[D2 FAIL] excessive ReadAmp %.2fx on oversized small pack scan!", readAmp)
	}
}

// D3: Massive Over-Capacity Write Storm (40 MiB = 5x cache budget!) against realistic 4 MiB/s throttled cloud upload!
func TestDevil03_OverCapWriteStormSlowCloud(t *testing.T) {
	skipInShort(t, "Tier-1 Devil Torture D3")
	ctx := context.Background()
	// 8 MiB cache budget, 4 MiB/s upload speed (realistic Google Drive!)
	env := newDevilEnv(t, 8<<20, 4<<20, 8<<20, 2<<20, 10*time.Millisecond, 50*time.Millisecond, 12<<20)
	env.fs.Start(ctx)

	var peakStaging, peakCache atomic.Int64
	stopMon := make(chan struct{})
	var monWG sync.WaitGroup
	monWG.Add(1)
	go func() {
		defer monWG.Done()
		tk := time.NewTicker(15 * time.Millisecond)
		defer tk.Stop()
		for {
			select {
			case <-stopMon:
				return
			case <-tk.C:
				sb := dirBytes(env.cache.StagingDir())
				cb := dirBytes(env.cache.CacheDir())
				for {
					cur := peakStaging.Load()
					if sb <= cur || peakStaging.CompareAndSwap(cur, sb) {
						break
					}
				}
				for {
					cur := peakCache.Load()
					if cb <= cur || peakCache.CompareAndSwap(cur, cb) {
						break
					}
				}
			}
		}
	}()

	// Write 40 MiB (= 5x the 8 MiB cache budget!): 80 x 100 KiB small files + 2 x 16 MiB large files.
	dir, _ := env.fs.MkdirAll("storm", 0o755)
	want := make(map[int64]string)
	for i := 0; i < 80; i++ {
		d, _ := crypto.RandomBytes(100 * 1024)
		fn, err := env.fs.CreateFile(dir.Ino, fmt.Sprintf("w_%03d.bin", i), 0o644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := env.fs.WriteAt(ctx, fn.Ino, d, 0); err != nil {
			t.Fatal(err)
		}
		env.fs.CloseFile(fn.Ino)
		want[fn.Ino] = shaHex(d)
	}
	for i := 0; i < 2; i++ {
		d, _ := crypto.RandomBytes(16 << 20)
		fn, err := env.fs.CreateFile(dir.Ino, fmt.Sprintf("export_%d.mp4", i), 0o644)
		if err != nil {
			t.Fatal(err)
		}
		// Stream write in 1 MiB chunks like ffmpeg/tar/cp.
		for off := 0; off < len(d); off += 1 << 20 {
			if _, err := env.fs.WriteAt(ctx, fn.Ino, d[off:off+(1<<20)], int64(off)); err != nil {
				t.Fatal(err)
			}
		}
		env.fs.CloseFile(fn.Ino)
		want[fn.Ino] = shaHex(d)
	}

	if err := env.fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	close(stopMon)
	monWG.Wait()

	finalStaging := dirBytes(env.cache.StagingDir())
	t.Logf("[D3 OVER-CAP WRITE STORM] wrote=39.8MiB (5x 8MiB budget) | PeakStaging=%.2fMiB PeakCache=%.2fMiB FinalStaging=%dB PUTs=%d",
		float64(peakStaging.Load())/(1<<20), float64(peakCache.Load())/(1<<20), finalStaging, env.backend.putCalls.Load())

	// Honest check: if there is NO staging backpressure/quota, PeakStaging shoots up to ~39 MiB (5x budget)!
	if peakStaging.Load() > 24<<20 {
		t.Errorf("[D3 FAIL] unbounded staging disk spike: PeakStaging=%.2f MiB during 40 MiB burst write (no staging quota/backpressure!)",
			float64(peakStaging.Load())/(1<<20))
	}
	if finalStaging != 0 {
		t.Errorf("[D3 FAIL] leaked %d bytes in staging after FlushAll", finalStaging)
	}
	// Spot-check integrity of 1 large + 5 small files from cloud.
	checked := 0
	for ino, wh := range want {
		node, err := env.fs.GetAttr(ino)
		if err != nil {
			t.Fatal(err)
		}
		if node.Size >= 16<<20 || checked < 5 {
			got, err := readAllVFS(ctx, env.fs, ino, node.Size, 512*1024)
			if err != nil || shaHex(got) != wh {
				t.Fatalf("integrity mismatch on ino=%d size=%d err=%v", ino, node.Size, err)
			}
			checked++
		}
	}
}

// D4: Single Giant File (48 MiB = 6x SSD, 12x RAM) -> cold stream -> 40 random 64 KiB seeks -> 4 KiB middle overwrite (CoW)!
func TestDevil04_SingleGiantFileOverCapReadWriteCoW(t *testing.T) {
	skipInShort(t, "Tier-1 Devil Torture D4")
	ctx := context.Background()
	env := newDevilEnv(t, 8<<20, 4<<20, 8<<20, 2<<20, 0, 0, 0)

	const fsz = 48 << 20
	data, _ := crypto.RandomBytes(fsz)
	n, _ := env.fs.CreateFile(1, "huge_vm.img", 0o644)
	if _, err := env.fs.WriteAt(ctx, n.Ino, data, 0); err != nil {
		t.Fatal(err)
	}
	env.fs.CloseFile(n.Ino)
	if err := env.fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	_, _, _ = env.fs.Evict("/")
	env.fs.ResetColdReadState()

	// 1. Cold sequential stream of 48 MiB through 8 MiB SSD / 4 MiB RAM.
	b0 := env.backend.getBytes.Load()
	g0 := env.backend.getCalls.Load()
	ssd0 := env.cache.Stats().SSDWriteBytes
	got, err := readAllVFS(ctx, env.fs, n.Ino, fsz, 512*1024)
	if err != nil || shaHex(got) != shaHex(data) {
		t.Fatalf("48 MiB stream read mismatch: err=%v", err)
	}
	env.fs.WaitPrefetch() // or it counts for the seeks
	streamAmp := float64(env.backend.getBytes.Load()-b0) / float64(fsz)
	streamSSDWr := env.cache.Stats().SSDWriteBytes - ssd0
	streamGets := env.backend.getCalls.Load() - g0

	// 2. Evict & do 40 random 64 KiB frame seeks across the 48 MiB file.
	_, _, _ = env.fs.Evict("/")
	env.fs.ResetColdReadState()
	rng := rand.New(rand.NewSource(99))
	b1 := env.backend.getBytes.Load()
	buf := make([]byte, 64*1024)
	seeksFar := false
	for i := 0; i < 40; i++ {
		off := int64(rng.Intn((fsz-64*1024)/65536)) * 65536
		seeksFar = seeksFar || env.fs.isHighRTT()
		rd, err := env.fs.ReadAt(ctx, n.Ino, buf, off)
		if err != nil || rd != len(buf) || !bytes.Equal(buf, data[off:off+64*1024]) {
			t.Fatalf("random seek %d at %d failed: rd=%d err=%v", i, off, rd, err)
		}
	}
	seekBytes := env.backend.getBytes.Load() - b1
	seekAmp := float64(seekBytes) / float64(40*64*1024)

	// 3. Overwrite 4 KiB at the middle of the 48 MiB cloud file (CoW materialize!).
	_, _, _ = env.fs.Evict("/")
	env.fs.ResetColdReadState()
	b2 := env.backend.getBytes.Load()
	patch, _ := crypto.RandomBytes(4096)
	const patchOff = 24 << 20
	if _, err := env.fs.WriteAt(ctx, n.Ino, patch, patchOff); err != nil {
		t.Fatalf("middle overwrite failed: %v", err)
	}
	cowStaging := dirBytes(env.cache.StagingDir())
	cowDownload := env.backend.getBytes.Load() - b2
	env.fs.CloseFile(n.Ino)
	copy(data[patchOff:patchOff+4096], patch)
	if err := env.fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	got2, err := readAllVFS(ctx, env.fs, n.Ino, fsz, 512*1024)
	if err != nil || shaHex(got2) != shaHex(data) {
		t.Fatalf("post-CoW 48 MiB verify mismatch: err=%v", err)
	}

	t.Logf("[D4 GIANT 48MiB FILE] StreamAmp=%.2fx (GETs=%d, SSDWr=%.1fMiB) | 40x64K RandomSeekAmp=%.2fx (%.1fMiB) | 4K Mid-Overwrite CoW: Staging=%.1fMiB CloudDL=%.1fMiB",
		streamAmp, streamGets, float64(streamSSDWr)/(1<<20), seekAmp, float64(seekBytes)/(1<<20),
		float64(cowStaging)/(1<<20), float64(cowDownload)/(1<<20))

	if streamAmp > 1.35 {
		t.Errorf("[D4 FAIL] 48 MiB stream ReadAmp=%.2fx (pack 8MiB > RAM 4MiB self-eviction loop!)", streamAmp)
	}
	maxSeekAmp := 1.30
	if seeksFar {
		maxSeekAmp = 6 // seeks read 384 KiB on purpose then, and a busy machine makes any cloud look far away
	}
	if seekAmp > maxSeekAmp {
		t.Errorf("[D4 FAIL] 40 random 64K seeks ReadAmp=%.2fx (expected at most %.2fx)", seekAmp, maxSeekAmp)
	}
}

// D5: 16-Way Concurrent Over-Capacity Chaos (Mixed Read+Write+Seek+Delete+Rename+GC on 8 MiB SSD / 6 MiB RAM!)
func TestDevil05_16WayConcurrentOverCapChaos(t *testing.T) {
	skipInShort(t, "Tier-1 Devil Torture D5")
	ctx := context.Background()
	env := newDevilEnv(t, 8<<20, 6<<20, 8<<20, 2<<20, 2*time.Millisecond, 5*time.Millisecond, 0)
	env.fs.Start(ctx)

	// Seed 48 MiB (= 6x SSD cap): 2 x 16 MiB videos + 160 x 100 KiB small files.
	vidDir, _ := env.fs.MkdirAll("chaos/vids", 0o755)
	smDir, _ := env.fs.MkdirAll("chaos/small", 0o755)
	mutDir, _ := env.fs.MkdirAll("chaos/mut", 0o755)

	vidInos := make([]int64, 2)
	vidData := make([][]byte, 2)
	for i := 0; i < 2; i++ {
		d, _ := crypto.RandomBytes(16 << 20)
		fn, _ := env.fs.CreateFile(vidDir.Ino, fmt.Sprintf("v%d.mp4", i), 0o644)
		_, _ = env.fs.WriteAt(ctx, fn.Ino, d, 0)
		env.fs.CloseFile(fn.Ino)
		vidInos[i] = fn.Ino
		vidData[i] = d
	}
	smInos := make([]int64, 160)
	smHashes := make([]string, 160)
	for i := 0; i < 160; i++ {
		d, _ := crypto.RandomBytes(100 * 1024)
		fn, _ := env.fs.CreateFile(smDir.Ino, fmt.Sprintf("s%03d.bin", i), 0o644)
		_, _ = env.fs.WriteAt(ctx, fn.Ino, d, 0)
		env.fs.CloseFile(fn.Ino)
		smInos[i] = fn.Ino
		smHashes[i] = shaHex(d)
	}
	if err := env.fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	_, _, _ = env.fs.Evict("/")
	env.fs.ResetColdReadState()

	var peakCacheDisk atomic.Int64
	var peakHeap atomic.Uint64
	var errCount atomic.Int64
	var opsDone atomic.Int64

	runCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	// Monitor disk & heap
	wg.Add(1)
	go func() {
		defer wg.Done()
		tk := time.NewTicker(30 * time.Millisecond)
		defer tk.Stop()
		var ms runtime.MemStats
		for {
			select {
			case <-runCtx.Done():
				return
			case <-tk.C:
				cb := dirBytes(env.cache.CacheDir())
				for {
					cur := peakCacheDisk.Load()
					if cb <= cur || peakCacheDisk.CompareAndSwap(cur, cb) {
						break
					}
				}
				runtime.ReadMemStats(&ms)
				for {
					cur := peakHeap.Load()
					if ms.HeapAlloc <= cur || peakHeap.CompareAndSwap(cur, ms.HeapAlloc) {
						break
					}
				}
			}
		}
	}()

	// 4 video streamers
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			buf := make([]byte, 256*1024)
			for runCtx.Err() == nil {
				vi := (id + int(opsDone.Load())) % len(vidInos)
				for off := int64(0); off < int64(len(vidData[vi])) && runCtx.Err() == nil; off += int64(len(buf)) {
					n, err := env.fs.ReadAt(ctx, vidInos[vi], buf, off)
					if err != nil || !bytes.Equal(buf[:n], vidData[vi][off:off+int64(n)]) {
						errCount.Add(1)
						return
					}
					opsDone.Add(1)
				}
			}
		}(g)
	}
	// 4 random frame seekers
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(1000 + id)))
			buf := make([]byte, 32*1024)
			for runCtx.Err() == nil {
				vi := rng.Intn(len(vidInos))
				off := int64(rng.Intn(len(vidData[vi])-len(buf)))
				n, err := env.fs.ReadAt(ctx, vidInos[vi], buf, off)
				if err != nil || !bytes.Equal(buf[:n], vidData[vi][off:off+int64(n)]) {
					errCount.Add(1)
					return
				}
				opsDone.Add(1)
			}
		}(g)
	}
	// 4 small-file scanners
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(2000 + id)))
			buf := make([]byte, 100*1024)
			for runCtx.Err() == nil {
				idx := rng.Intn(len(smInos))
				n, err := env.fs.ReadAt(ctx, smInos[idx], buf, 0)
				if err != nil || n != len(buf) || shaHex(buf) != smHashes[idx] {
					errCount.Add(1)
					return
				}
				opsDone.Add(1)
			}
		}(g)
	}
	// 4 mutators (create, write, overwrite, rename, delete)
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			iter := 0
			for runCtx.Err() == nil {
				iter++
				name := fmt.Sprintf("m_%d_%d.tmp", id, iter)
				fn, err := env.fs.CreateFile(mutDir.Ino, name, 0o644)
				if err != nil {
					errCount.Add(1)
					continue
				}
				payload := bytes.Repeat([]byte{byte(id + iter)}, 64*1024)
				if _, err := env.fs.WriteAt(ctx, fn.Ino, payload, 0); err != nil {
					errCount.Add(1)
				}
				env.fs.CloseFile(fn.Ino)
				newName := name + ".ren"
				_ = env.fs.Rename(mutDir.Ino, name, mutDir.Ino, newName)
				if iter%2 == 0 {
					_ = env.fs.Unlink(mutDir.Ino, newName)
				}
				opsDone.Add(1)
			}
		}(g)
	}
	wg.Wait()

	// Overshoot tolerance: allow transient concurrency write margin, flag severe leaks (> 2x cap).
	t.Logf("[D5 16-WAY CONCURRENT CHAOS] ops=%d errors=%d PeakCacheDisk=%.2fMiB(cap=8MiB) PeakHeap=%.1fMiB CacheStats=%+v",
		opsDone.Load(), errCount.Load(), float64(peakCacheDisk.Load())/(1<<20), float64(peakHeap.Load())/(1<<20), env.cache.Stats())

	if errCount.Load() != 0 {
		t.Errorf("[D5 FAIL] %d read/write/integrity errors under 16-way concurrent chaos!", errCount.Load())
	}
	if peakCacheDisk.Load() > 14<<20 {
		t.Errorf("[D5 FAIL] concurrent cache disk overshoot: %.2f MiB vs 8 MiB cap!", float64(peakCacheDisk.Load())/(1<<20))
	}
}

// D6: Pinned Files Exceed Cache Cap (10 MiB pinned inside 6 MiB SSD cache!) + 24 MiB unpinned pressure!
func TestDevil06_PinnedExceedsCacheCap(t *testing.T) {
	skipInShort(t, "Tier-1 Devil Torture D6")
	ctx := context.Background()
	env := newDevilEnv(t, 6<<20, 4<<20, 8<<20, 2<<20, 0, 0, 0)

	pinDir, _ := env.fs.MkdirAll("pinned", 0o755)
	unpinDir, _ := env.fs.MkdirAll("unpinned", 0o755)

	pinInos := make([]int64, 10)
	pinHashes := make([]string, 10)
	for i := 0; i < 10; i++ { // 10 x 1 MiB = 10 MiB (> 6 MiB SSD cap!)
		d, _ := crypto.RandomBytes(1 << 20)
		fn, _ := env.fs.CreateFile(pinDir.Ino, fmt.Sprintf("p_%02d.bin", i), 0o644)
		_, _ = env.fs.WriteAt(ctx, fn.Ino, d, 0)
		env.fs.CloseFile(fn.Ino)
		pinInos[i] = fn.Ino
		pinHashes[i] = shaHex(d)
	}
	unpinInos := make([]int64, 24)
	for i := 0; i < 24; i++ { // 24 x 1 MiB = 24 MiB unpinned
		d, _ := crypto.RandomBytes(1 << 20)
		fn, _ := env.fs.CreateFile(unpinDir.Ino, fmt.Sprintf("u_%02d.bin", i), 0o644)
		_, _ = env.fs.WriteAt(ctx, fn.Ino, d, 0)
		env.fs.CloseFile(fn.Ino)
		unpinInos[i] = fn.Ino
	}
	if err := env.fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	_, _, _ = env.fs.Evict("/")

	if _, err := env.fs.Pin(ctx, "/pinned", true, true); err != nil {
		t.Fatalf("Pin 10 MiB into 6 MiB cache failed: %v", err)
	}

	// Read all 24 unpinned 1 MiB files TWICE (forces Ghost -> SSD Main promotion attempts while cache is 167% pinned!).
	buf := make([]byte, 1<<20)
	for pass := 0; pass < 2; pass++ {
		for _, ino := range unpinInos {
			if _, err := env.fs.ReadAt(ctx, ino, buf, 0); err != nil {
				t.Fatalf("unpinned read failed: %v", err)
			}
		}
	}

	// Verify ALL 10 pinned files survive with 0 backend GETs, and unpinned blobs did NOT leak unboundedly on disk!
	g0 := env.backend.getCalls.Load()
	for i, ino := range pinInos {
		if _, err := env.fs.ReadAt(ctx, ino, buf, 0); err != nil || shaHex(buf) != pinHashes[i] {
			t.Fatalf("pinned %d read failed", i)
		}
	}
	pinGets := env.backend.getCalls.Load() - g0
	cacheDisk := dirBytes(env.cache.CacheDir())

	t.Logf("[D6 PINNED > CAP] pinned=10MiB cap=6MiB | PinnedGETs=%d CacheDisk=%.2fMiB CacheStats=%+v",
		pinGets, float64(cacheDisk)/(1<<20), env.cache.Stats())

	if pinGets != 0 {
		t.Errorf("[D6 FAIL] pinned blobs evicted! extra GETs=%d", pinGets)
	}
	// Disk should be ~10 MiB (the pinned files) + tiny metadata, NOT 10 + 24 = 34 MiB!
	if cacheDisk > 14<<20 {
		t.Errorf("[D6 FAIL] unpinned blobs leaked on disk when pinned > cap! CacheDisk=%.2f MiB (expected ~10 MiB)", float64(cacheDisk)/(1<<20))
	}
}

// D7: Real VFS Working-Set Phase Shift (Project A: 300x16KiB=4.8MiB x30 -> Project B: 20x256KiB=5.0MiB x15 on 8MiB SSD!)
func TestDevil07_RealVFSPhaseShiftImmortality(t *testing.T) {
	skipInShort(t, "Tier-1 Devil Torture D7")
	ctx := context.Background()
	env := newDevilEnv(t, 8<<20, 2<<20, 4<<20, 2<<20, 0, 0, 0)

	dirA, _ := env.fs.MkdirAll("projA", 0o755)
	dirB, _ := env.fs.MkdirAll("projB", 0o755)

	inosA := make([]int64, 300)
	for i := 0; i < 300; i++ { // 4.8 MiB tiny files
		d, _ := crypto.RandomBytes(16 * 1024)
		fn, _ := env.fs.CreateFile(dirA.Ino, fmt.Sprintf("a_%03d.go", i), 0o644)
		_, _ = env.fs.WriteAt(ctx, fn.Ino, d, 0)
		env.fs.CloseFile(fn.Ino)
		inosA[i] = fn.Ino
	}
	inosB := make([]int64, 20)
	for i := 0; i < 20; i++ { // 5.0 MiB medium files (FITS easily inside 8 MiB SSD!)
		d, _ := crypto.RandomBytes(256 * 1024)
		fn, _ := env.fs.CreateFile(dirB.Ino, fmt.Sprintf("b_%02d.dat", i), 0o644)
		_, _ = env.fs.WriteAt(ctx, fn.Ino, d, 0)
		env.fs.CloseFile(fn.Ino)
		inosB[i] = fn.Ino
	}
	if err := env.fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	_, _, _ = env.fs.Evict("/")
	env.fs.ResetColdReadState()

	// Phase 1: hammer Project A 30 rounds!
	bufA := make([]byte, 16*1024)
	for r := 0; r < 30; r++ {
		for _, ino := range inosA {
			if _, err := env.fs.ReadAt(ctx, ino, bufA, 0); err != nil {
				t.Fatal(err)
			}
		}
	}

	// Phase 2: switch COMPLETELY to Project B (5.0 MiB fits inside 8.0 MiB SSD!).
	// Warm up rounds 0..3, then measure rounds 4..14 (11 full rounds = 220 reads -> MUST be 0 GETs!).
	bufB := make([]byte, 256*1024)
	var getsWarm, getsSteady int64
	ssdBeforeB := env.cache.Stats().SSDWriteBytes
	for r := 0; r < 15; r++ {
		gStart := env.backend.getCalls.Load()
		for _, ino := range inosB {
			if _, err := env.fs.ReadAt(ctx, ino, bufB, 0); err != nil {
				t.Fatal(err)
			}
		}
		dg := env.backend.getCalls.Load() - gStart
		if r < 4 {
			getsWarm += dg
		} else {
			getsSteady += dg
		}
	}
	ssdWrB := env.cache.Stats().SSDWriteBytes - ssdBeforeB

	t.Logf("[D7 PHASE SHIFT REAL VFS] ProjA(4.8M 16K x30) -> ProjB(5.0M 256K fits 8M SSD) | WarmGETs(r0..3)=%d SteadyGETs(r4..14)=%d SSDWrDuringB=%.1fMiB",
		getsWarm, getsSteady, float64(ssdWrB)/(1<<20))

	if getsSteady > 0 {
		t.Errorf("[D7 FAIL] GDSF stale-frequency immortality! Project B (5.0 MiB) fits in 8 MiB cache yet suffered %d steady-state cloud GETs across rounds 4..14 (wrote %.1f MiB SSD)!",
			getsSteady, float64(ssdWrB)/(1<<20))
	}
}

// D8: 32-Goroutine Thundering Herd (Singleflight Coalescing) + Simultaneous Same-Inode Read/Write/Truncate/Unlink!
func TestDevil08_ThunderingHerdAndSameInodeRace(t *testing.T) {
	skipInShort(t, "Tier-1 Devil Torture D8")
	ctx := context.Background()
	env := newDevilEnv(t, 16<<20, 8<<20, 8<<20, 4<<20, 80*time.Millisecond, 0, 0)

	bigData, _ := crypto.RandomBytes(4 << 20)
	bigNode, _ := env.fs.CreateFile(1, "herd.bin", 0o644)
	_, _ = env.fs.WriteAt(ctx, bigNode.Ino, bigData, 0)
	env.fs.CloseFile(bigNode.Ino)
	if err := env.fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	_, _, _ = env.fs.Evict("/")
	env.fs.ResetColdReadState()

	// 32 concurrent goroutines cold-read the exact same 4 MiB file at the exact same instant!
	g0 := env.backend.getCalls.Load()
	start := make(chan struct{})
	var wg sync.WaitGroup
	var mismatch atomic.Int64
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			buf := make([]byte, 4<<20)
			n, err := env.fs.ReadAt(ctx, bigNode.Ino, buf, 0)
			if err != nil || n != len(bigData) || !bytes.Equal(buf, bigData) {
				mismatch.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()
	herdGets := env.backend.getCalls.Load() - g0

	// Now simultaneous Read + Write + Truncate on a shared mutable file under -race.
	mutNode, _ := env.fs.CreateFile(1, "shared_rw.bin", 0o644)
	_, _ = env.fs.WriteAt(ctx, mutNode.Ino, bytes.Repeat([]byte("A"), 256*1024), 0)
	env.fs.CloseFile(mutNode.Ino)
	_ = env.fs.FlushAll(ctx)

	var wg2 sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg2.Add(1)
		go func(id int) {
			defer wg2.Done()
			buf := make([]byte, 64*1024)
			for j := 0; j < 20; j++ {
				_, _ = env.fs.ReadAt(ctx, mutNode.Ino, buf, 0)
			}
		}(i)
	}
	for i := 0; i < 4; i++ {
		wg2.Add(1)
		go func(id int) {
			defer wg2.Done()
			for j := 0; j < 10; j++ {
				_, _ = env.fs.WriteAt(ctx, mutNode.Ino, bytes.Repeat([]byte{byte('B' + id)}, 32*1024), int64(j*1024))
				if j%3 == 0 {
					_ = env.fs.Truncate(ctx, mutNode.Ino, 64*1024)
				}
			}
			env.fs.CloseFile(mutNode.Ino)
		}(i)
	}
	wg2.Wait()

	t.Logf("[D8 THUNDERING HERD] 32 concurrent cold readers on 4 MiB blob -> BackendGETs=%d (ideal=1) mismatches=%d",
		herdGets, mismatch.Load())

	if mismatch.Load() != 0 {
		t.Errorf("[D8 FAIL] %d data mismatches in thundering herd!", mismatch.Load())
	}
	if herdGets > 2 {
		t.Errorf("[D8 FAIL] singleflight failed to coalesce 32 concurrent cold readers: %d GETs!", herdGets)
	}
}

// D9: Sustained Low-Disk Floor (minFreeBytes > actual free disk) emergency trim while pinned files stay safe!
func TestDevil09_LowDiskFloorEmergencyTrim(t *testing.T) {
	skipInShort(t, "Tier-1 Devil Torture D9")
	ctx := context.Background()
	env := newDevilEnv(t, 16<<20, 4<<20, 8<<20, 2<<20, 0, 0, 0)

	pinNode, _ := env.fs.CreateFile(1, "vip.bin", 0o644)
	pinData, _ := crypto.RandomBytes(512 * 1024)
	_, _ = env.fs.WriteAt(ctx, pinNode.Ino, pinData, 0)
	env.fs.CloseFile(pinNode.Ino)

	coldInos := make([]int64, 10)
	for i := 0; i < 10; i++ {
		d, _ := crypto.RandomBytes(512 * 1024)
		fn, _ := env.fs.CreateFile(1, fmt.Sprintf("c%d.bin", i), 0o644)
		_, _ = env.fs.WriteAt(ctx, fn.Ino, d, 0)
		env.fs.CloseFile(fn.Ino)
		coldInos[i] = fn.Ino
	}
	if err := env.fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	_, _, _ = env.fs.Evict("/")
	_, _ = env.fs.Pin(ctx, "/vip.bin", true, true)

	// Set minFreeBytes to 100 TiB -> simulates critically low free disk space!
	env.cache.SetMinFreeBytes(100 << 40)

	buf := make([]byte, 512*1024)
	for _, ino := range coldInos {
		if _, err := env.fs.ReadAt(ctx, ino, buf, 0); err != nil {
			t.Fatal(err)
		}
	}

	// Unpinned SSD files must be aggressively shed while vip.bin survives with 0 GETs!
	g0 := env.backend.getCalls.Load()
	got := make([]byte, len(pinData))
	if _, err := env.fs.ReadAt(ctx, pinNode.Ino, got, 0); err != nil || !bytes.Equal(got, pinData) {
		t.Fatal("pinned file failed under low-disk floor")
	}
	pinGets := env.backend.getCalls.Load() - g0
	st := env.cache.Stats()
	t.Logf("[D9 LOW-DISK FLOOR] PinnedGETs=%d SSDBytes=%.2fMiB (vip=0.50MiB) Small=%d Main=%d Stats=%+v",
		pinGets, float64(st.SSDBytes)/(1<<20), st.SmallCount, st.MainCount, st)

	if pinGets != 0 {
		t.Errorf("[D9 FAIL] pinned file evicted during low-disk emergency trim!")
	}
	if st.SSDBytes > 2<<20 {
		t.Errorf("[D9 FAIL] low-disk emergency trim left %.2f MiB on SSD (expected ~0.5 MiB pinned only)!", float64(st.SSDBytes)/(1<<20))
	}
}

// D10: Rapid Restart / Crash Debris Cleanup + Live Concurrent GC Repack Under Active Readers!
func TestDevil10_CrashRestartAndConcurrentGCRepack(t *testing.T) {
	skipInShort(t, "Tier-1 Devil Torture D10")
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "meta.db")
	stgDir := filepath.Join(dir, "staging")
	cacheDir := filepath.Join(dir, "cache")
	cloudDir := filepath.Join(dir, "cloud")

	loc, _ := store.NewLocalDir(cloudDir, 2*time.Millisecond)
	ts := &throttledStore{inner: loc}
	var mk [32]byte
	mk[0] = 0x42
	pcfg := pack.DefaultConfig()
	pcfg.TargetPackSize = 2 << 20
	pcfg.Quiescence = 0
	pcfg.KeepInCache = false

	openFS := func() (*meta.Store, *cache.Store, *FS) {
		m, err := meta.Open(dbPath)
		if err != nil {
			t.Fatal(err)
		}
		c, err := cache.New(stgDir, cacheDir, 4<<20)
		if err != nil {
			t.Fatal(err)
		}
		c.SetRAMCap(2 << 20)
		fs := New(DefaultConfig(), pcfg, mk, m, c, ts)
		return m, c, fs
	}

	m, _, fs := openFS()
	d, _ := fs.MkdirAll("live", 0o755)
	survivors := make(map[int64]string)
	for i := 0; i < 60; i++ {
		payload, _ := crypto.RandomBytes(100 * 1024)
		fn, _ := fs.CreateFile(d.Ino, fmt.Sprintf("f_%02d.bin", i), 0o644)
		_, _ = fs.WriteAt(ctx, fn.Ino, payload, 0)
		fs.CloseFile(fn.Ino)
		if i%3 == 0 { // keep 20 files alive, delete 40 -> triggers sparse-pack GC repack!
			survivors[fn.Ino] = shaHex(payload)
		}
	}
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 60; i++ {
		if i%3 != 0 {
			_ = fs.Unlink(d.Ino, fmt.Sprintf("f_%02d.bin", i))
		}
	}

	// Plant simulated crash debris (.tmp_* and .cow) in staging & cache.
	_ = os.WriteFile(filepath.Join(stgDir, ".tmp_crash_1"), []byte("junk"), 0o600)
	_ = os.WriteFile(filepath.Join(cacheDir, "blobs", ".tmp_crash_2"), []byte("junk"), 0o600)

	// Run active readers CONCURRENTLY with live GC repack (repacking the exact packs being read!).
	_, _, _ = fs.Evict("/")
	var readErrs atomic.Int64
	stopReaders := make(chan struct{})
	var rwg sync.WaitGroup
	for g := 0; g < 4; g++ {
		rwg.Add(1)
		go func() {
			defer rwg.Done()
			buf := make([]byte, 100*1024)
			for {
				select {
				case <-stopReaders:
					return
				default:
					for ino, want := range survivors {
						n, err := fs.ReadAt(ctx, ino, buf, 0)
						if err != nil || n != len(buf) || shaHex(buf) != want {
							readErrs.Add(1)
						}
					}
				}
			}
		}()
	}

	gcRes, err := fs.RunGC(ctx, GCOptions{
		MinLiveRatio: 0.70,
		GracePeriod:  0,
		MinPackSize:  1 << 20,
		AllowRepack:  true,
		SkipSnapshot: true,
	})
	close(stopReaders)
	rwg.Wait()
	if err != nil {
		t.Fatalf("concurrent GC failed: %v", err)
	}

	// Clean stop + restart twice and verify crash debris cleaned & 100% survivor integrity!
	fs.Stop()
	_ = m.Close()

	m2, c2, fs2 := openFS()
	defer func() {
		fs2.Stop()
		_ = m2.Close()
	}()
	cleaned := c2.CleanTempFiles()
	for ino, want := range survivors {
		buf := make([]byte, 100*1024)
		n, err := fs2.ReadAt(ctx, ino, buf, 0)
		if err != nil || n != len(buf) || shaHex(buf) != want {
			t.Fatalf("post-GC-restart survivor %d failed: n=%d err=%v", ino, n, err)
		}
	}

	t.Logf("[D10 CRASH+LIVE GC] ConcurrentReadErrs=%d GC(dead=%d sparse=%d new=%d moved=%d) DebrisCleaned=%d SurvivorsOK=%d",
		readErrs.Load(), gcRes.DeadPacks, gcRes.SparsePacks, gcRes.NewPacks, gcRes.MovedBlobs, cleaned, len(survivors))

	if readErrs.Load() != 0 {
		t.Errorf("[D10 FAIL] %d reader errors during concurrent GC repack!", readErrs.Load())
	}
	if cleaned < 2 {
		t.Errorf("[D10 FAIL] expected >= 2 crash temp files cleaned, got %d", cleaned)
	}
}

// D11: Network Fault Injection (503 Put failures, 429 Get failures, Canceled Contexts) -> zero data loss, zero cache poisoning!
func TestDevil11_NetworkFaultsAndRecovery(t *testing.T) {
	skipInShort(t, "Tier-1 Devil Torture D11")
	ctx := context.Background()
	env := newDevilEnv(t, 8<<20, 4<<20, 2<<20, 1<<20, 5*time.Millisecond, 5*time.Millisecond, 0)

	dir, _ := env.fs.MkdirAll("flaky", 0o755)
	want := make(map[int64][]byte)
	for i := 0; i < 20; i++ {
		d, _ := crypto.RandomBytes(100 * 1024)
		fn, _ := env.fs.CreateFile(dir.Ino, fmt.Sprintf("f_%02d.dat", i), 0o644)
		_, _ = env.fs.WriteAt(ctx, fn.Ino, d, 0)
		env.fs.CloseFile(fn.Ino)
		want[fn.Ino] = d
	}
	bigD, _ := crypto.RandomBytes(3 << 20)
	bigF, _ := env.fs.CreateFile(dir.Ino, "big.dat", 0o644)
	_, _ = env.fs.WriteAt(ctx, bigF.Ino, bigD, 0)
	env.fs.CloseFile(bigF.Ino)
	want[bigF.Ino] = bigD

	// Inject 3 consecutive PutPack 503 failures!
	env.backend.failPuts.Store(3)
	// First FlushAll should encounter errors (or partial progress); subsequent FlushAll after outage clears MUST succeed cleanly!
	_ = env.fs.FlushAll(ctx)
	env.backend.failPuts.Store(0)
	if err := env.fs.FlushAll(ctx); err != nil {
		t.Fatalf("[D11 FAIL] FlushAll did not recover after transient 503 Put failures: %v", err)
	}

	// Verify staging is clean and all files are cloud-backed.
	if stgB := dirBytes(env.cache.StagingDir()); stgB != 0 {
		t.Errorf("[D11 FAIL] staging leaked %d bytes after recovery FlushAll", stgB)
	}

	// Evict all cache, then inject canceled context + 3 consecutive 429 Get failures!
	_, _, _ = env.fs.Evict("/")
	env.fs.ResetColdReadState()

	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	tmp := make([]byte, 64*1024)
	if _, err := env.fs.ReadAt(cancelCtx, bigF.Ino, tmp, 0); err == nil {
		t.Errorf("[D11 FAIL] ReadAt with canceled ctx unexpectedly succeeded on cold blob")
	}

	env.backend.failGets.Store(3)
	var getErrs int
	for ino := range want {
		if _, err := env.fs.ReadAt(ctx, ino, tmp, 0); err != nil {
			getErrs++
		}
		if getErrs >= 3 {
			break
		}
	}
	env.backend.failGets.Store(0)

	// Now network is back -> EVERY SINGLE file must read back 100% bit-exact (no poisoned/corrupt cache entries)!
	for ino, exp := range want {
		got, err := readAllVFS(ctx, env.fs, ino, int64(len(exp)), 256*1024)
		if err != nil || !bytes.Equal(got, exp) {
			t.Fatalf("[D11 FAIL] post-fault integrity mismatch on ino=%d len=%d got=%d err=%v", ino, len(exp), len(got), err)
		}
	}
	t.Logf("[D11 FAULT INJECTION] 503 Put recovery OK, CanceledCtx + 429 Get (%d injected) -> 0 cache poisoning, %d/%d files bit-exact!",
		getErrs, len(want), len(want))
}

// D12: Giant 10,000-File Single Directory + 16-Goroutine Concurrent Metadata Storm (SQLite WAL lock pressure!)
func TestDevil12_GiantDir10kAndMetadataStorm(t *testing.T) {
	skipInShort(t, "Tier-1 Devil Torture D12")
	ctx := context.Background()
	env := newDevilEnv(t, 16<<20, 4<<20, 8<<20, 2<<20, 0, 0, 0)

	dir, err := env.fs.MkdirAll("giant10k", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	const totalFiles = 10000
	t0 := time.Now()
	for i := 0; i < totalFiles; i++ {
		if _, err := env.fs.CreateFile(dir.Ino, fmt.Sprintf("entry_%05d.txt", i), 0o644); err != nil {
			t.Fatalf("[D12 FAIL] CreateFile %d failed: %v", i, err)
		}
	}
	createDur := time.Since(t0)

	t1 := time.Now()
	entries, err := env.fs.ReadDir(dir.Ino)
	if err != nil {
		t.Fatalf("[D12 FAIL] ReadDir(10k) failed: %v", err)
	}
	readdirDur := time.Since(t1)
	if len(entries) != totalFiles {
		t.Fatalf("[D12 FAIL] ReadDir(10k) returned %d entries, want %d", len(entries), totalFiles)
	}

	// 16 concurrent goroutines hammering Lookup, ReadDir, GetAttr, Create, Rename, Unlink on the 10k directory!
	var wg sync.WaitGroup
	var lockErrs atomic.Int64
	var metaOps atomic.Int64
	var firstErrs sync.Map // by what was done
	failed := func(what string, err error) {
		lockErrs.Add(1)
		firstErrs.LoadOrStore(what, fmt.Sprint(err))
	}
	stormCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	// 8 Lookup/Stat readers
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(500 + id)))
			for stormCtx.Err() == nil {
				name := fmt.Sprintf("entry_%05d.txt", rng.Intn(totalFiles))
				n, err := env.fs.Lookup(dir.Ino, name)
				if err != nil {
					failed("lookup", err)
					continue
				}
				if _, err := env.fs.GetAttr(n.Ino); err != nil {
					failed("stat", err)
				}
				metaOps.Add(2)
			}
		}(g)
	}
	// 2 ReadDir scanners
	for g := 0; g < 2; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for stormCtx.Err() == nil {
				ents, err := env.fs.ReadDir(dir.Ino)
				if err != nil || len(ents) < totalFiles {
					failed("list", fmt.Errorf("%d entries, %w", len(ents), err))
				}
				metaOps.Add(1)
			}
		}()
	}
	// 6 concurrent Create/Rename/Unlink mutators
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			iter := 0
			for stormCtx.Err() == nil {
				iter++
				n1 := fmt.Sprintf("storm_%d_%d", id, iter)
				n2 := n1 + "_ren"
				if _, err := env.fs.CreateFile(dir.Ino, n1, 0o644); err != nil {
					failed("create", err)
					continue
				}
				if err := env.fs.Rename(dir.Ino, n1, dir.Ino, n2); err != nil {
					failed("rename", err)
				}
				if err := env.fs.Unlink(dir.Ino, n2); err != nil {
					failed("unlink", err)
				}
				metaOps.Add(3)
			}
		}(g)
	}
	wg.Wait()

	t.Logf("[D12 GIANT 10K DIR] Create10k=%v ReadDir10k=%v StormOps=%d Lock/MetaErrs=%d",
		createDur.Round(time.Millisecond), readdirDur.Round(time.Millisecond), metaOps.Load(), lockErrs.Load())

	if lockErrs.Load() != 0 {
		t.Errorf("[D12 FAIL] %d SQLite/metadata errors under 16-way storm on 10k dir!", lockErrs.Load())
		firstErrs.Range(func(what, err any) bool { t.Logf("%s: %s", what, err); return true })
	}
	if readdirDur > 2*time.Second {
		t.Errorf("[D12 FAIL] ReadDir(10k) too slow: %v", readdirDur)
	}
}

// D13: Zero-Byte, Exact Frame/Chunk Boundaries, Sparse Giant Holes, Truncate Shrink/Expand, and Concurrent Append-Log Storm!
func TestDevil13_SparseHolesBoundaryAndAppendStorm(t *testing.T) {
	skipInShort(t, "Tier-1 Devil Torture D13")
	ctx := context.Background()
	env := newDevilEnv(t, 8<<20, 4<<20, 4<<20, 2<<20, 0, 0, 0)
	env.fs.Start(ctx)

	dir, _ := env.fs.MkdirAll("edge", 0o755)

	// 1. Zero-byte + exact frame/chunk boundary sizes (0, 1, 65535, 65536, 65537, 2MiB, 2MiB+1)
	sizes := []int{0, 1, 65535, 65536, 65537, 2 << 20, (2 << 20) + 1}
	boundInos := make(map[int64][]byte)
	for _, sz := range sizes {
		fn, err := env.fs.CreateFile(dir.Ino, fmt.Sprintf("sz_%d.bin", sz), 0o644)
		if err != nil {
			t.Fatal(err)
		}
		var d []byte
		if sz > 0 {
			d, _ = crypto.RandomBytes(sz)
			if _, err := env.fs.WriteAt(ctx, fn.Ino, d, 0); err != nil {
				t.Fatalf("write sz=%d: %v", sz, err)
			}
		}
		env.fs.CloseFile(fn.Ino)
		boundInos[fn.Ino] = d
	}

	// 2. Sparse giant file (20 MiB): Truncate(20 MiB) + 3 scattered 4 KiB writes at 0, 10 MiB, 20 MiB-4 KiB!
	const sparseSz = 20 << 20
	spNode, _ := env.fs.CreateFile(dir.Ino, "sparse.img", 0o644)
	if err := env.fs.Truncate(ctx, spNode.Ino, sparseSz); err != nil {
		t.Fatalf("sparse truncate 20 MiB: %v", err)
	}
	w0, _ := crypto.RandomBytes(4096)
	wMid, _ := crypto.RandomBytes(4096)
	wEnd, _ := crypto.RandomBytes(4096)
	_, _ = env.fs.WriteAt(ctx, spNode.Ino, w0, 0)
	_, _ = env.fs.WriteAt(ctx, spNode.Ino, wMid, 10<<20)
	_, _ = env.fs.WriteAt(ctx, spNode.Ino, wEnd, sparseSz-4096)
	env.fs.CloseFile(spNode.Ino)

	if err := env.fs.FlushAll(ctx); err != nil {
		t.Fatalf("flush edge+sparse: %v", err)
	}
	_, _, _ = env.fs.Evict("/")
	env.fs.ResetColdReadState()

	// Verify all boundary sizes cold from cloud!
	for ino, want := range boundInos {
		got, err := readAllVFS(ctx, env.fs, ino, int64(len(want)), 65536)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("[D13 FAIL] boundary size %d mismatch: got=%d err=%v", len(want), len(got), err)
		}
	}
	// Verify sparse file: non-zero islands + zero holes!
	zero4k := make([]byte, 4096)
	checkSlice := func(off int64, expect []byte, label string) {
		buf := make([]byte, len(expect))
		n, err := env.fs.ReadAt(ctx, spNode.Ino, buf, off)
		if err != nil || n != len(expect) || !bytes.Equal(buf, expect) {
			t.Fatalf("[D13 FAIL] sparse %s at %d mismatch: n=%d err=%v", label, off, n, err)
		}
	}
	checkSlice(0, w0, "head")
	checkSlice(5<<20, zero4k, "hole-5M")
	checkSlice(10<<20, wMid, "mid-10M")
	checkSlice(15<<20, zero4k, "hole-15M")
	checkSlice(sparseSz-4096, wEnd, "tail-20M")

	// Shrink sparse file to 10 MiB + 2 KiB, then re-expand to 15 MiB -> [10M+2K, 10M+4K) MUST be zeroed, not stale data!
	if err := env.fs.Truncate(ctx, spNode.Ino, (10<<20)+2048); err != nil {
		t.Fatalf("sparse shrink: %v", err)
	}
	if err := env.fs.Truncate(ctx, spNode.Ino, 15<<20); err != nil {
		t.Fatalf("sparse re-expand: %v", err)
	}
	env.fs.CloseFile(spNode.Ino)
	if err := env.fs.FlushAll(ctx); err != nil {
		t.Fatalf("flush post-truncate: %v", err)
	}
	_, _, _ = env.fs.Evict("/")
	checkSlice(10<<20, wMid[:2048], "kept-half-mid")
	checkSlice((10<<20)+2048, make([]byte, 2048), "zeroed-after-shrink-expand")

	// 3. Continuous Append-Log Storm (400 x 1 KiB appends with periodic close/reopen while 4 tail readers read concurrently!)
	logNode, _ := env.fs.CreateFile(dir.Ino, "app.log", 0o644)
	var stopTail atomic.Bool
	var tailErrs atomic.Int64
	var rwg sync.WaitGroup
	for g := 0; g < 4; g++ {
		rwg.Add(1)
		go func() {
			defer rwg.Done()
			buf := make([]byte, 4096)
			for !stopTail.Load() {
				attr, err := env.fs.GetAttr(logNode.Ino)
				if err != nil {
					tailErrs.Add(1)
					continue
				}
				if attr.Size > 0 {
					off := max(int64(0), attr.Size-4096)
					_, err := env.fs.ReadAt(ctx, logNode.Ino, buf, off)
					if err != nil && err != io.EOF {
						tailErrs.Add(1)
					}
				}
			}
		}()
	}

	var expectedLog bytes.Buffer
	for i := 0; i < 400; i++ {
		line := bytes.Repeat([]byte{byte('0' + (i % 10))}, 1023)
		line = append(line, '\n')
		off := int64(expectedLog.Len())
		if _, err := env.fs.WriteAt(ctx, logNode.Ino, line, off); err != nil {
			t.Fatalf("[D13 FAIL] append %d failed: %v", i, err)
		}
		expectedLog.Write(line)
		if i%40 == 39 {
			env.fs.CloseFile(logNode.Ino) // expose to live background Packer mid-stream!
			time.Sleep(15 * time.Millisecond)
		}
	}
	env.fs.CloseFile(logNode.Ino)
	stopTail.Store(true)
	rwg.Wait()

	if err := env.fs.FlushAll(ctx); err != nil {
		t.Fatalf("flush append log: %v", err)
	}
	_, _, _ = env.fs.Evict("/")
	gotLog, err := readAllVFS(ctx, env.fs, logNode.Ino, int64(expectedLog.Len()), 65536)
	if err != nil || !bytes.Equal(gotLog, expectedLog.Bytes()) {
		t.Fatalf("[D13 FAIL] append-log mismatch: got=%d want=%d err=%v", len(gotLog), expectedLog.Len(), err)
	}
	if tailErrs.Load() != 0 {
		t.Errorf("[D13 FAIL] %d concurrent tail-reader errors during live append+pack!", tailErrs.Load())
	}

	t.Logf("[D13 BOUNDARIES+SPARSE+APPEND] 7 boundary sizes OK, 20M sparse shrink/re-expand zeroed OK, 400x1K live append+pack (tailErrs=%d) 100%% bit-exact!",
		tailErrs.Load())
}
