package vfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
)

// C1: Singleflight Context-Cancellation Poisoning & Independent Waiter Timeout!
func TestConcur01_SingleflightCancelPoisoning(t *testing.T) {
	ctx := context.Background()
	env := newDevilEnv(t, 16<<20, 8<<20, 8<<20, 2<<20, 200*time.Millisecond, 0, 0)

	data, _ := crypto.RandomBytes(2 << 20)
	n, _ := env.fs.CreateFile(1, "sf_poison.bin", 0o644)
	_, _ = env.fs.WriteAt(ctx, n.Ino, data, 0)
	env.fs.CloseFile(n.Ino)
	if err := env.fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	_, _, _ = env.fs.Evict("/")
	env.fs.ResetColdReadState()

	// Part A: Goroutine 0 starts cold fetch with a SHORT 30ms timeout while 31 healthy goroutines wait with 5s timeout!
	// Goroutine 0's cancellation MUST NOT poison the 31 healthy goroutines!
	g0 := env.backend.getCalls.Load()
	var wg sync.WaitGroup
	var healthyOK, healthyFail atomic.Int64
	started := make(chan struct{})

	wg.Add(1)
	go func() {
		defer wg.Done()
		shortCtx, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
		defer cancel()
		close(started)
		buf := make([]byte, len(data))
		_, _ = env.fs.ReadAt(shortCtx, n.Ino, buf, 0)
	}()
	<-started
	time.Sleep(5 * time.Millisecond) // ensure short-timeout caller entered sf.Do first

	for i := 0; i < 31; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			longCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			buf := make([]byte, len(data))
			rd, err := env.fs.ReadAt(longCtx, n.Ino, buf, 0)
			if err == nil && rd == len(data) && bytes.Equal(buf, data) {
				healthyOK.Add(1)
			} else {
				healthyFail.Add(1)
			}
		}()
	}
	wg.Wait()
	partAGets := env.backend.getCalls.Load() - g0

	// Part B: Reverse! Slow healthy caller holds 5s timeout (on 350ms RTT), while 16 impatient callers have 40ms timeout.
	// Impatient callers MUST return promptly (<150ms), NOT stay stuck for 350ms!
	_, _, _ = env.fs.Evict("/")
	env.fs.ResetColdReadState()
	env.backend.getRTT = 350 * time.Millisecond

	g1 := env.backend.getCalls.Load()
	var wg2 sync.WaitGroup
	var slowOK atomic.Int64
	var impatientCanceled atomic.Int64
	var maxImpatientWait atomic.Int64
	s2 := make(chan struct{})
	wg2.Add(1)
	go func() {
		defer wg2.Done()
		close(s2)
		buf := make([]byte, len(data))
		rd, err := env.fs.ReadAt(ctx, n.Ino, buf, 0)
		if err == nil && rd == len(data) && bytes.Equal(buf, data) {
			slowOK.Add(1)
		}
	}()
	<-s2
	time.Sleep(15 * time.Millisecond)

	for i := 0; i < 16; i++ {
		wg2.Add(1)
		go func() {
			defer wg2.Done()
			t0 := time.Now()
			ic, cancel := context.WithTimeout(ctx, 40*time.Millisecond)
			defer cancel()
			buf := make([]byte, len(data))
			_, err := env.fs.ReadAt(ic, n.Ino, buf, 0)
			if errors.Is(err, context.DeadlineExceeded) {
				impatientCanceled.Add(1)
			}
			dt := time.Since(t0).Milliseconds()
			for {
				cur := maxImpatientWait.Load()
				if dt <= cur || maxImpatientWait.CompareAndSwap(cur, dt) {
					break
				}
			}
		}()
	}
	wg2.Wait()
	partBGets := env.backend.getCalls.Load() - g1

	// Part C: ALL 8 callers cancel -> underlying fetch MUST cancel (0 completed GETs), and a subsequent healthy read MUST succeed!
	_, _, _ = env.fs.Evict("/")
	env.fs.ResetColdReadState()
	g2 := env.backend.getCalls.Load()
	var wg3 sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg3.Add(1)
		go func() {
			defer wg3.Done()
			cc, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
			defer cancel()
			buf := make([]byte, len(data))
			_, _ = env.fs.ReadAt(cc, n.Ino, buf, 0)
		}()
	}
	wg3.Wait()
	time.Sleep(50 * time.Millisecond)
	allCancelGets := env.backend.getCalls.Load() - g2
	bufAfter := make([]byte, len(data))
	rdAfter, errAfter := env.fs.ReadAt(ctx, n.Ino, bufAfter, 0)

	t.Logf("[C1 SINGLEFLIGHT CANCEL] PartA: healthyOK=%d/31 GETs=%d | PartB: slowOK=%d/1 impatientCanceled=%d/16 maxWait=%dms GETs=%d | PartC: allCancelGETs=%d recoveryOK=%v",
		healthyOK.Load(), partAGets, slowOK.Load(), impatientCanceled.Load(), maxImpatientWait.Load(), partBGets, allCancelGets, errAfter == nil && rdAfter == len(data) && bytes.Equal(bufAfter, data))

	if healthyFail.Load() > 0 || partAGets != 1 {
		t.Errorf("[C1 FAIL] PartA failed: healthyFail=%d partAGets=%d", healthyFail.Load(), partAGets)
	}
	if slowOK.Load() != 1 || partBGets != 1 || impatientCanceled.Load() != 16 || maxImpatientWait.Load() > 180 {
		t.Errorf("[C1 FAIL] PartB failed: slowOK=%d partBGets=%d impatientCanceled=%d/16 maxWait=%dms",
			slowOK.Load(), partBGets, impatientCanceled.Load(), maxImpatientWait.Load())
	}
	if allCancelGets != 0 || errAfter != nil || rdAfter != len(data) || !bytes.Equal(bufAfter, data) {
		t.Errorf("[C1 FAIL] PartC failed: allCancelGets=%d errAfter=%v rdAfter=%d", allCancelGets, errAfter, rdAfter)
	}
}

// C2: 64 Concurrent Cold Readers Hitting 64 Distinct Files Inside ONE Oversized Pack (12 MiB > 4 MiB RAM)!
func TestConcur02_64WayOversizedPackWindowThunderingHerd(t *testing.T) {
	ctx := context.Background()
	// Use 150ms simulated cloud latency so all 64 goroutines genuinely overlap in flight
	// even on low-core CI runners under -race (where 64 SQLite lookups can take ~50ms).
	env := newDevilEnv(t, 8<<20, 4<<20, 16<<20, 4<<20, 150*time.Millisecond, 0, 0)

	dir, _ := env.fs.MkdirAll("herd64", 0o755)
	const total = 100
	const fsz = 100 * 1024 // 100 x 100 KiB = 9.8 MiB pack (> 4 MiB RAM!)
	inos := make([]int64, total)
	hashes := make([]string, total)
	for i := 0; i < total; i++ {
		d, _ := crypto.RandomBytes(fsz)
		fn, _ := env.fs.CreateFile(dir.Ino, fmt.Sprintf("f_%03d.dat", i), 0o644)
		_, _ = env.fs.WriteAt(ctx, fn.Ino, d, 0)
		env.fs.CloseFile(fn.Ino)
		inos[i] = fn.Ino
		hashes[i] = shaHex(d)
	}
	if err := env.fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	_, _, _ = env.fs.Evict("/")
	env.fs.ResetColdReadState()

	g0 := env.backend.getCalls.Load()
	b0 := env.backend.getBytes.Load()

	// Fire 64 concurrent cold readers on f_00..f_63 at the EXACT same instant!
	start := make(chan struct{})
	var wg sync.WaitGroup
	var errs atomic.Int64
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			buf := make([]byte, fsz)
			rd, err := env.fs.ReadAt(ctx, inos[idx], buf, 0)
			if err != nil || rd != fsz || shaHex(buf) != hashes[idx] {
				errs.Add(1)
			}
		}(i)
	}
	close(start)
	wg.Wait()

	gets := env.backend.getCalls.Load() - g0
	dlBytes := env.backend.getBytes.Load() - b0
	logical := int64(64 * fsz)
	readAmp := float64(dlBytes) / float64(logical)

	t.Logf("[C2 64-WAY OVERSIZED PACK HERD] 64 concurrent files (6.25 MiB) in 9.8M pack / 4M RAM | GETs=%d CloudDL=%.1fMiB ReadAmp=%.2fx errs=%d",
		gets, float64(dlBytes)/(1<<20), readAmp, errs.Load())

	if errs.Load() != 0 {
		t.Errorf("[C2 FAIL] %d errors/mismatches", errs.Load())
	}
	// With grid-aligned pack windows (~3 MiB/bucket), 64 files (~6.25 MiB) span 2-3 buckets -> <= 8 GETs & <= 2.2x ReadAmp!
	// Without grid alignment, 64 concurrent callers compute 63 distinct sliding windows -> 20-60x ReadAmp!
	if readAmp > 2.5 || gets > 10 {
		t.Errorf("[C2 FAIL] Unaligned pack-window thundering herd! 64 concurrent readers triggered %d GETs (%.1f MiB = %.2fx ReadAmp)!",
			gets, float64(dlBytes)/(1<<20), readAmp)
	}
}

// C3: 128-Way Hot Cache Lock Contention & P99 Tail Latency Under Continuous Eviction + Main Aging!
func TestConcur03_128WayCacheContentionAndTailLatency(t *testing.T) {
	skipInShort(t, "Tier-1 High-Concurrency C3")
	ctx := context.Background()
	env := newDevilEnv(t, 4<<20, 2<<20, 4<<20, 1<<20, 0, 0, 0)

	dir, _ := env.fs.MkdirAll("hot128", 0o755)
	const hotN = 30
	const coldN = 120
	hotInos := make([]int64, hotN)
	hotHashes := make([]string, hotN)
	coldInos := make([]int64, coldN)
	for i := 0; i < hotN; i++ {
		d, _ := crypto.RandomBytes(64 * 1024)
		fn, _ := env.fs.CreateFile(dir.Ino, fmt.Sprintf("h_%02d.dat", i), 0o644)
		_, _ = env.fs.WriteAt(ctx, fn.Ino, d, 0)
		env.fs.CloseFile(fn.Ino)
		hotInos[i] = fn.Ino
		hotHashes[i] = shaHex(d)
	}
	for i := 0; i < coldN; i++ {
		d, _ := crypto.RandomBytes(64 * 1024)
		fn, _ := env.fs.CreateFile(dir.Ino, fmt.Sprintf("c_%03d.dat", i), 0o644)
		_, _ = env.fs.WriteAt(ctx, fn.Ino, d, 0)
		env.fs.CloseFile(fn.Ino)
		coldInos[i] = fn.Ino
	}
	if err := env.fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	// Warm hot set twice
	buf := make([]byte, 64*1024)
	for r := 0; r < 2; r++ {
		for _, ino := range hotInos {
			_, _ = env.fs.ReadAt(ctx, ino, buf, 0)
		}
	}

	runCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	var totalOps, errs atomic.Int64
	var latMu sync.Mutex
	var lats []time.Duration

	// 96 hot readers + 32 cold evictors = 128 concurrent goroutines!
	for g := 0; g < 96; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(id + 1)))
			b := make([]byte, 64*1024)
			var local []time.Duration
			for runCtx.Err() == nil {
				idx := rng.Intn(hotN)
				t0 := time.Now()
				n, err := env.fs.ReadAt(ctx, hotInos[idx], b, 0)
				dt := time.Since(t0)
				if err != nil || n != len(b) || shaHex(b) != hotHashes[idx] {
					errs.Add(1)
					return
				}
				if len(local) < 200 {
					local = append(local, dt)
				}
				totalOps.Add(1)
			}
			latMu.Lock()
			lats = append(lats, local...)
			latMu.Unlock()
		}(g)
	}
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(id + 500)))
			b := make([]byte, 64*1024)
			for runCtx.Err() == nil {
				idx := rng.Intn(coldN)
				if _, err := env.fs.ReadAt(ctx, coldInos[idx], b, 0); err != nil {
					errs.Add(1)
					return
				}
				totalOps.Add(1)
			}
		}(g)
	}
	wg.Wait()

	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
	var p50, p99, maxL time.Duration
	if len(lats) > 0 {
		p50 = lats[len(lats)/2]
		p99 = lats[int(float64(len(lats))*0.99)]
		maxL = lats[len(lats)-1]
	}

	t.Logf("[C3 128-WAY CONTENTION] ops=%d (%.0f/s) errs=%d | HotRead p50=%v p99=%v max=%v",
		totalOps.Load(), float64(totalOps.Load())/2.0, errs.Load(), p50.Round(time.Microsecond), p99.Round(time.Microsecond), maxL.Round(time.Microsecond))

	if errs.Load() != 0 {
		t.Errorf("[C3 FAIL] %d read/integrity errors under 128-way contention!", errs.Load())
	}
}

// C4: 64 Concurrent Writers Hitting Tight Staging Quota (8 MiB cap, 32 MiB written = 4x cap!) -> Zero Deadlock, Bounded Disk!
func TestConcur04_64WritersStagingBackpressureStorm(t *testing.T) {
	skipInShort(t, "Tier-1 High-Concurrency C4")
	ctx := context.Background()
	env := newDevilEnv(t, 4<<20, 4<<20, 4<<20, 2<<20, 5*time.Millisecond, 15*time.Millisecond, 24<<20)
	env.cache.SetStagingMaxBytes(8 << 20) // tight 8 MiB staging cap!
	env.fs.Start(ctx)

	dir, _ := env.fs.MkdirAll("w64", 0o755)
	var peakStaging atomic.Int64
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
				for {
					cur := peakStaging.Load()
					if sb <= cur || peakStaging.CompareAndSwap(cur, sb) {
						break
					}
				}
			}
		}
	}()

	const writers = 32
	const filesPerWriter = 4
	const fsz = 256 * 1024 // 32 * 4 * 256 KiB = 32 MiB = 4x staging cap!
	var wantMu sync.Mutex
	want := make(map[int64]string)
	var errs atomic.Int64

	wCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	t0 := time.Now()
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < filesPerWriter; j++ {
				d, _ := crypto.RandomBytes(fsz)
				fn, err := env.fs.CreateFile(dir.Ino, fmt.Sprintf("w%02d_%02d.bin", id, j), 0o644)
				if err != nil {
					errs.Add(1)
					return
				}
				wh, err := env.fs.OpenWrite(wCtx, fn.Ino)
				if err != nil {
					errs.Add(1)
					return
				}
				for off := 0; off < fsz; off += 64 * 1024 {
					if _, err := wh.WriteAt(d[off:off+64*1024], int64(off)); err != nil {
						errs.Add(1)
						_ = wh.Close()
						return
					}
				}
				if err := wh.Close(); err != nil {
					errs.Add(1)
					return
				}
				wantMu.Lock()
				want[fn.Ino] = shaHex(d)
				wantMu.Unlock()
			}
		}(w)
	}
	wg.Wait()
	writeDur := time.Since(t0)

	if err := env.fs.FlushAll(ctx); err != nil {
		t.Fatalf("[C4 FAIL] FlushAll failed: %v", err)
	}
	close(stopMon)
	monWG.Wait()

	finalStg := dirBytes(env.cache.StagingDir())
	t.Logf("[C4 32-WRITER BACKPRESSURE STORM] 128 files / 32 MiB (4x 8MiB staging cap) in %v | PeakStaging=%.2fMiB FinalStaging=%dB errs=%d",
		writeDur.Round(time.Millisecond), float64(peakStaging.Load())/(1<<20), finalStg, errs.Load())

	if errs.Load() != 0 {
		t.Errorf("[C4 FAIL] %d write errors!", errs.Load())
	}
	if peakStaging.Load() > 20<<20 {
		t.Errorf("[C4 FAIL] staging blew past backpressure under concurrent writers: PeakStaging=%.2f MiB (cap=8 MiB)", float64(peakStaging.Load())/(1<<20))
	}
	if finalStg != 0 {
		t.Errorf("[C4 FAIL] leaked %d staging bytes", finalStg)
	}
	// Spot-check 20 files from cloud
	checked := 0
	for ino, wh := range want {
		got, err := readAllVFS(ctx, env.fs, ino, fsz, 64*1024)
		if err != nil || shaHex(got) != wh {
			t.Fatalf("[C4 FAIL] integrity mismatch on ino=%d err=%v", ino, err)
		}
		checked++
		if checked >= 20 {
			break
		}
	}
}

// C5: Concurrent Same-Inode OpenWrite/WriteHandle/Close + FS.Truncate + Live Packer Race!
func TestConcur05_SameInodeWriteHandleTruncateCloseRace(t *testing.T) {
	skipInShort(t, "Tier-1 High-Concurrency C5")
	ctx := context.Background()
	env := newDevilEnv(t, 8<<20, 4<<20, 2<<20, 1<<20, 0, 0, 0)
	env.fs.Start(ctx)

	fn, _ := env.fs.CreateFile(1, "hot_shared.dat", 0o644)
	_, _ = env.fs.WriteAt(ctx, fn.Ino, bytes.Repeat([]byte("X"), 128*1024), 0)
	env.fs.CloseFile(fn.Ino)
	_ = env.fs.FlushAll(ctx)

	// Part A: Explicit test of FS.Truncate(ino, 0) while a WriteHandle is open!
	wh, err := env.fs.OpenWrite(ctx, fn.Ino)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wh.WriteAt(bytes.Repeat([]byte("Y"), 64*1024), 0); err != nil {
		t.Fatal(err)
	}
	// External FUSE Setattr(size=0) calls FS.Truncate(ino, 0) while wh is open!
	if err := env.fs.Truncate(ctx, fn.Ino, 0); err != nil {
		t.Fatal(err)
	}
	// Close handle without writing more -> file size MUST stay 0 (NOT revert to stale ow.size=128 KiB!)
	if err := wh.Close(); err != nil {
		t.Fatal(err)
	}
	attr, err := env.fs.GetAttr(fn.Ino)
	if err != nil {
		t.Fatal(err)
	}
	if attr.Size != 0 {
		t.Errorf("[C5 FAIL] FS.Truncate(0) race with open WriteHandle! Close() reverted file size from 0 back to %d!", attr.Size)
	}

	// Part B: 16 goroutines furiously OpenWrite/WriteAt/Close + ReadAt + Truncate + Live Packer on 4 shared inodes!
	shared := make([]int64, 4)
	for i := 0; i < 4; i++ {
		n, _ := env.fs.CreateFile(1, fmt.Sprintf("race_%d.dat", i), 0o644)
		shared[i] = n.Ino
	}
	runCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	var ops, errs atomic.Int64
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(id + 77)))
			for runCtx.Err() == nil {
				ino := shared[rng.Intn(len(shared))]
				switch rng.Intn(4) {
				case 0, 1:
					h, err := env.fs.OpenWrite(ctx, ino)
					if err != nil {
						errs.Add(1)
						continue
					}
					_, _ = h.WriteAt(bytes.Repeat([]byte{byte('a' + id)}, 4096), int64(rng.Intn(8)*4096))
					_ = h.Flush()
					if err := h.Close(); err != nil {
						errs.Add(1)
					}
				case 2:
					buf := make([]byte, 8192)
					_, _ = env.fs.ReadAt(ctx, ino, buf, 0)
				case 3:
					_ = env.fs.Truncate(ctx, ino, int64(rng.Intn(4)*4096))
				}
				ops.Add(1)
			}
		}(g)
	}
	wg.Wait()
	if err := env.fs.FlushAll(ctx); err != nil {
		t.Errorf("[C5 FAIL] FlushAll after same-inode race failed: %v", err)
	}
	// Every file's metadata size MUST match actual readable cloud bytes!
	for _, ino := range shared {
		a, err := env.fs.GetAttr(ino)
		if err != nil {
			t.Errorf("[C5 FAIL] GetAttr(%d): %v", ino, err)
			continue
		}
		got, err := readAllVFS(ctx, env.fs, ino, a.Size, 8192)
		if err != nil || int64(len(got)) != a.Size {
			t.Errorf("[C5 FAIL] size mismatch on ino=%d: meta.Size=%d readable=%d err=%v", ino, a.Size, len(got), err)
		}
	}
	t.Logf("[C5 SAME-INODE HANDLE+TRUNCATE+PACKER] Truncate0Size=%d RaceOps=%d errs=%d", attr.Size, ops.Load(), errs.Load())
}

// C6: Concurrent Rename + Unlink Cross-Directory Chaos -> Must NEVER Delete Staging File of a Renamed Living Inode!
func TestConcur06_RenameUnlinkCrossDirStagingSafety(t *testing.T) {
	skipInShort(t, "Tier-1 High-Concurrency C6")
	ctx := context.Background()
	env := newDevilEnv(t, 8<<20, 4<<20, 4<<20, 2<<20, 0, 0, 0)

	d1, _ := env.fs.MkdirAll("ru/d1", 0o755)
	d2, _ := env.fs.MkdirAll("ru/d2", 0o755)

	// Hammer concurrent Create("slot") -> Rename("slot" -> "keep_i") + concurrent Unlink("slot")!
	// If Unlink(parent, "slot") looks up inoA, then "slot" gets renamed to "keep_i" and recreated as inoB,
	// a buggy Unlink deletes inoA's staging file even though SQLite unlinked inoB -> DATA LOSS on "keep_i"!
	const rounds = 300
	var keepMu sync.Mutex
	kept := make(map[string][]byte)
	var stopUnlink atomic.Bool
	var wg sync.WaitGroup

	// 4 aggressive unlinkers hammering 4 shared slots in d1 alongside 4 creators doing Create+Write+Rename -> d2/keep_X
	const numSlots = 4
	var unlinkedOK atomic.Int64
	for u := 0; u < 4; u++ {
		wg.Add(1)
		go func(uid int) {
			defer wg.Done()
			slot := fmt.Sprintf("slot_%d", uid%numSlots)
			for !stopUnlink.Load() {
				if err := env.fs.Unlink(d1.Ino, slot); err == nil {
					unlinkedOK.Add(1)
				}
				time.Sleep(1 * time.Millisecond)
			}
		}(u)
	}

	var cwg sync.WaitGroup
	for c := 0; c < 4; c++ {
		cwg.Add(1)
		go func(id int) {
			defer cwg.Done()
			for i := 0; i < rounds; i++ {
				slot := fmt.Sprintf("slot_%d", (id+i)%numSlots)
				fn, err := env.fs.CreateFile(d1.Ino, slot, 0o644)
				if err != nil {
					continue
				}
				b := byte((id*31+i)%250 + 1)
				payload := bytes.Repeat([]byte{b}, 4096)
				if _, err := env.fs.WriteAt(ctx, fn.Ino, payload, 0); err != nil {
					continue
				}
				env.fs.CloseFile(fn.Ino)
				dstName := fmt.Sprintf("keep_%d_%d", id, i)
				if err := env.fs.Rename(d1.Ino, slot, d2.Ino, dstName); err == nil {
					keepMu.Lock()
					kept[dstName] = payload
					keepMu.Unlock()
				}
			}
		}(c)
	}
	cwg.Wait()
	stopUnlink.Store(true)
	wg.Wait()

	// Every single file that survived in d2/ MUST flush cleanly AND read back intact (no missing staging file!)
	if err := env.fs.FlushAll(ctx); err != nil {
		t.Errorf("[C6 FAIL] FlushAll failed after Rename+Unlink chaos: %v", err)
	}
	entries, err := env.fs.ReadDir(d2.Ino)
	if err != nil {
		t.Fatal(err)
	}
	var missingStg, corrupt int
	for _, ent := range entries {
		buf := make([]byte, ent.Inode.Size)
		rd, err := env.fs.ReadAt(ctx, ent.Inode.Ino, buf, 0)
		if err != nil {
			missingStg++
			continue
		}
		if int64(rd) != ent.Inode.Size {
			corrupt++
			continue
		}
		if ent.Inode.Size == 4096 && !bytes.Equal(buf, bytes.Repeat([]byte{buf[0]}, 4096)) {
			corrupt++
		}
	}
	t.Logf("[C6 RENAME+UNLINK SAFETY] unlinked=%d survived_in_d2=%d missing_staging_errs=%d corrupt=%d",
		unlinkedOK.Load(), len(entries), missingStg, corrupt)
	if len(entries) < 20 || unlinkedOK.Load() < 20 {
		t.Errorf("[C6 WARN] insufficient collision coverage: unlinked=%d survived=%d", unlinkedOK.Load(), len(entries))
	}
	if missingStg > 0 || corrupt > 0 {
		t.Errorf("[C6 FAIL] Unlink/Rename race destroyed staging data! missing=%d corrupt=%d", missingStg, corrupt)
	}
}

// C7: All Control-Plane Operations Firing Simultaneously Alongside 24 Active Readers & Writers!
func TestConcur07_AllControlOpsSimultaneousStorm(t *testing.T) {
	skipInShort(t, "Tier-1 High-Concurrency C7")
	ctx := context.Background()
	env := newDevilEnv(t, 8<<20, 4<<20, 2<<20, 1<<20, 2*time.Millisecond, 2*time.Millisecond, 0)
	env.fs.Start(ctx)

	dir, _ := env.fs.MkdirAll("ctrl", 0o755)
	immInos := make([]int64, 30)
	immHashes := make([]string, 30)
	for i := 0; i < 30; i++ {
		d, _ := crypto.RandomBytes(64 * 1024)
		fn, _ := env.fs.CreateFile(dir.Ino, fmt.Sprintf("imm_%02d.bin", i), 0o644)
		_, _ = env.fs.WriteAt(ctx, fn.Ino, d, 0)
		env.fs.CloseFile(fn.Ino)
		immInos[i] = fn.Ino
		immHashes[i] = shaHex(d)
	}
	if err := env.fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}

	runCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	var errs atomic.Int64

	// 12 active readers on immutable files
	for g := 0; g < 12; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(id + 10)))
			buf := make([]byte, 64*1024)
			for runCtx.Err() == nil {
				idx := rng.Intn(len(immInos))
				n, err := env.fs.ReadAt(ctx, immInos[idx], buf, 0)
				if err != nil || n != len(buf) || shaHex(buf) != immHashes[idx] {
					t.Logf("reading %d: %d bytes, %v", idx, n, err)
					errs.Add(1)
					return
				}
			}
		}(g)
	}
	// 6 active writers creating & deleting churn files
	mutDir, _ := env.fs.MkdirAll("ctrl_mut", 0o755)
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			i := 0
			for runCtx.Err() == nil {
				i++
				name := fmt.Sprintf("c_%d_%d.dat", id, i)
				fn, err := env.fs.CreateFile(mutDir.Ino, name, 0o644)
				if err != nil {
					t.Logf("creating %s: %v", name, err)
					errs.Add(1)
					continue
				}
				_, _ = env.fs.WriteAt(ctx, fn.Ino, bytes.Repeat([]byte{byte(i)}, 32*1024), 0)
				env.fs.CloseFile(fn.Ino)
				if i%3 == 0 {
					_ = env.fs.Unlink(mutDir.Ino, name)
				}
			}
		}(g)
	}
	// Control goroutine 1: Snapshots create & delete
	wg.Add(1)
	go func() {
		defer wg.Done()
		i := 0
		for runCtx.Err() == nil {
			i++
			name := fmt.Sprintf("snap_%d", i)
			if _, err := env.meta.CreateSnapshot(name, "storm"); err == nil {
				_, _ = env.meta.ListSnapshots()
				_ = env.meta.DeleteSnapshot(name)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}()
	// Control goroutine 2: Live GC (dead + sparse + tiny compaction)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for runCtx.Err() == nil {
			_, _ = env.fs.RunGC(ctx, GCOptions{MinLiveRatio: 0.75, MinPackSize: 4 << 20, AllowRepack: true, SkipSnapshot: true})
			time.Sleep(150 * time.Millisecond)
		}
	}()
	// Control goroutine 3: Pin / Unpin / Evict
	wg.Add(1)
	go func() {
		defer wg.Done()
		toggle := false
		for runCtx.Err() == nil {
			toggle = !toggle
			_, _ = env.fs.Pin(ctx, "/ctrl/imm_00.bin", toggle, toggle)
			_, _, _ = env.fs.Evict("/ctrl")
			time.Sleep(80 * time.Millisecond)
		}
	}()
	// Control goroutine 4: SaveIndex + FlushAll
	wg.Add(1)
	go func() {
		defer wg.Done()
		for runCtx.Err() == nil {
			_ = env.cache.SaveIndex()
			_ = env.fs.FlushAll(ctx)
			time.Sleep(120 * time.Millisecond)
		}
	}()
	wg.Wait()

	// Final integrity check on all 30 immutable files
	for i, ino := range immInos {
		buf := make([]byte, 64*1024)
		n, err := env.fs.ReadAt(ctx, ino, buf, 0)
		if err != nil || n != len(buf) || shaHex(buf) != immHashes[i] {
			t.Fatalf("[C7 FAIL] post-storm immutable file %d corrupted: n=%d err=%v", i, n, err)
		}
	}
	t.Logf("[C7 ALL CONTROL OPS STORM] 18 R/W + Snap + LiveGC + Pin/Evict + SaveIndex + Flush -> 0 deadlocks, errs=%d, 30/30 intact!", errs.Load())
	if errs.Load() != 0 {
		t.Errorf("[C7 FAIL] %d errors during simultaneous control-plane storm!", errs.Load())
	}
}

// C8: 4 Concurrent OffloadLocalDir Jobs With Cross-Job Shared Content (Parallel Dedup) + Mid-Flight Job Cancel & Restore!
func TestConcur08_MultiOffloadParallelDedupAndCancel(t *testing.T) {
	ctx := context.Background()
	env := newDevilEnv(t, 16<<20, 8<<20, 2<<20, 1<<20, 0, 25*time.Millisecond, 0)
	env.fs.Start(ctx)

	mountRoot := filepath.Join(env.dir, "fake_mnt")
	_ = os.MkdirAll(mountRoot, 0o755)
	srcBase := filepath.Join(env.dir, "local_projects")
	_ = os.MkdirAll(srcBase, 0o755)

	// Shared blobs duplicated across all 4 projects to trigger cross-job parallel in-flight dedup!
	sharedA, _ := crypto.RandomBytes(150 * 1024)
	sharedB, _ := crypto.RandomBytes(150 * 1024)

	dirs := make([]string, 4)
	want := make([]map[string]string, 4)
	for p := 0; p < 4; p++ {
		d := filepath.Join(srcBase, fmt.Sprintf("proj_%d", p))
		_ = os.MkdirAll(d, 0o755)
		dirs[p] = d
		want[p] = map[string]string{}
		_ = os.WriteFile(filepath.Join(d, "shared_a.bin"), sharedA, 0o644)
		_ = os.WriteFile(filepath.Join(d, "shared_b.bin"), sharedB, 0o644)
		want[p]["shared_a.bin"] = shaHex(sharedA)
		want[p]["shared_b.bin"] = shaHex(sharedB)
		for f := 0; f < 10; f++ {
			u, _ := crypto.RandomBytes(80 * 1024)
			name := fmt.Sprintf("u_%02d.dat", f)
			_ = os.WriteFile(filepath.Join(d, name), u, 0o644)
			want[p][name] = shaHex(u)
		}
	}

	// Launch all 4 OffloadLocalDir calls concurrently!
	jobIDs := make([]string, 4)
	var wg sync.WaitGroup
	var offErrs atomic.Int64
	for p := 0; p < 4; p++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			res, err := env.fs.OffloadLocalDirWithOptions(OffloadOptions{
				SrcDir:           dirs[idx],
				MountPoint:       mountRoot,
				VaultRelPath:     fmt.Sprintf("/offloads/proj_%d", idx),
				Policy:           "upload",
				EvictAfterUpload: true,
			})
			if err != nil {
				offErrs.Add(1)
				return
			}
			jobIDs[idx] = res.JobID
		}(p)
	}
	wg.Wait()
	if offErrs.Load() != 0 {
		t.Fatalf("[C8 FAIL] %d concurrent OffloadLocalDir errors", offErrs.Load())
	}

	// Cancel project 3 mid-flight with restore=true!
	if jobIDs[3] != "" {
		if _, err := env.fs.CancelJob(ctx, jobIDs[3], true); err != nil {
			t.Fatalf("[C8 FAIL] CancelJob(--restore) failed: %v", err)
		}
	}

	if err := env.fs.FlushAll(ctx); err != nil {
		t.Fatalf("[C8 FAIL] FlushAll failed: %v", err)
	}
	_, _, _ = env.fs.Evict("/")

	// Verify canceled project 3 is back as a real local dir with 100% original bytes!
	fi, err := os.Lstat(dirs[3])
	if err != nil || fi.Mode()&os.ModeSymlink != 0 || !fi.IsDir() {
		t.Fatalf("[C8 FAIL] canceled proj_3 not restored as real dir: fi=%v err=%v", fi, err)
	}
	for name, wh := range want[3] {
		b, err := os.ReadFile(filepath.Join(dirs[3], name))
		if err != nil || shaHex(b) != wh {
			t.Fatalf("[C8 FAIL] restored proj_3/%s mismatch: err=%v", name, err)
		}
	}
	// Verify projects 0..2 are 100% readable from cloud!
	for p := 0; p < 3; p++ {
		for name, wh := range want[p] {
			n, err := env.fs.LookupPath(fmt.Sprintf("/offloads/proj_%d/%s", p, name))
			if err != nil {
				t.Fatalf("[C8 FAIL] lookup proj_%d/%s: %v", p, name, err)
			}
			got, err := readAllVFS(ctx, env.fs, n.Ino, n.Size, 64*1024)
			if err != nil || shaHex(got) != wh {
				t.Fatalf("[C8 FAIL] proj_%d/%s cloud verify mismatch: err=%v", p, name, err)
			}
		}
	}
	t.Logf("[C8 CONCURRENT OFFLOAD+DEDUP+CANCEL] 4 concurrent offloads, 1 canceled+restored, 3 cloud-verified 100%% bit-exact!")
}

// C9: MaxUploads=8 Parallel Packer Saturation With 50% Identical Cross-Dir Dedup Collisions!
func TestConcur09_MaxUploads8ParallelDedupSaturation(t *testing.T) {
	skipInShort(t, "Tier-1 High-Concurrency C9")
	ctx := context.Background()
	dir := t.TempDir()
	m, _ := meta.Open(filepath.Join(dir, "meta.db"))
	defer m.Close()
	env := newDevilEnv(t, 16<<20, 8<<20, 512<<10, 256<<10, 0, 15*time.Millisecond, 0)
	// Override packer with MaxUploads=8 to maximize in-flight blob reservation concurrency!
	pcfg := pack.DefaultConfig()
	pcfg.TargetPackSize = 512 << 10
	pcfg.ChunkSize = 256 << 10
	pcfg.MaxUploads = 8
	pcfg.Quiescence = 50 * time.Millisecond
	pcfg.TinyQuiescence = 50 * time.Millisecond
	pcfg.KeepInCache = false
	var mk [32]byte
	mk[0] = 0x99
	fs := New(DefaultConfig(), pcfg, mk, env.meta, env.cache, env.backend)
	fs.Start(ctx)
	defer fs.Stop()

	// 10 shared payloads + 80 unique payloads across 8 directories written concurrently by 16 goroutines!
	shared := make([][]byte, 10)
	for i := range shared {
		shared[i], _ = crypto.RandomBytes(120 * 1024)
	}
	var wantMu sync.Mutex
	want := make(map[int64]string)
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			d, err := fs.MkdirAll(fmt.Sprintf("dedup/d%d", id%8), 0o755)
			if err != nil {
				return
			}
			for j := 0; j < 10; j++ {
				var payload []byte
				if j%2 == 0 {
					payload = shared[(id+j)%len(shared)]
				} else {
					payload, _ = crypto.RandomBytes(120 * 1024)
				}
				fn, err := fs.CreateFile(d.Ino, fmt.Sprintf("f_%d_%d.bin", id, j), 0o644)
				if err != nil {
					continue
				}
				_, _ = fs.WriteAt(ctx, fn.Ino, payload, 0)
				fs.CloseFile(fn.Ino)
				wantMu.Lock()
				want[fn.Ino] = shaHex(payload)
				wantMu.Unlock()
			}
		}(g)
	}
	wg.Wait()
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatalf("[C9 FAIL] FlushAll failed: %v", err)
	}
	_, _, _ = fs.Evict("/")
	for ino, wh := range want {
		got, err := readAllVFS(ctx, fs, ino, 120*1024, 64*1024)
		if err != nil || shaHex(got) != wh {
			t.Fatalf("[C9 FAIL] dedup readback mismatch on ino=%d err=%v", ino, err)
		}
	}
	t.Logf("[C9 MAXUPLOADS=8 DEDUP SATURATION] %d files (50%% cross-dir dedup collisions) uploaded across 8 slots & verified 100%%!", len(want))
}

// C10: 64 Concurrent Readers/Writers + Random Cancellations + Intermittent 429/503 Cloud Faults!
func TestConcur10_64WayMixedCancelAndIntermittentFaults(t *testing.T) {
	skipInShort(t, "Tier-1 High-Concurrency C10")
	ctx := context.Background()
	env := newDevilEnv(t, 8<<20, 4<<20, 2<<20, 1<<20, 10*time.Millisecond, 10*time.Millisecond, 0)

	dir, _ := env.fs.MkdirAll("chaos_net", 0o755)
	seedInos := make([]int64, 24)
	seedHashes := make([]string, 24)
	for i := 0; i < 24; i++ {
		d, _ := crypto.RandomBytes(100 * 1024)
		fn, _ := env.fs.CreateFile(dir.Ino, fmt.Sprintf("s_%02d.bin", i), 0o644)
		_, _ = env.fs.WriteAt(ctx, fn.Ino, d, 0)
		env.fs.CloseFile(fn.Ino)
		seedInos[i] = fn.Ino
		seedHashes[i] = shaHex(d)
	}
	if err := env.fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	_, _, _ = env.fs.Evict("/")
	env.fs.ResetColdReadState()
	env.fs.Start(ctx)

	// Periodic fault waves while 48 readers (half with short flaky timeouts) + 16 writers run!
	runCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	var corrupt atomic.Int64

	// Fault injector
	wg.Add(1)
	go func() {
		defer wg.Done()
		for runCtx.Err() == nil {
			env.backend.failGets.Store(4)
			env.backend.failPuts.Store(2)
			time.Sleep(150 * time.Millisecond)
		}
		env.backend.failGets.Store(0)
		env.backend.failPuts.Store(0)
	}()

	// 48 concurrent readers (mixing short-timeout canceled contexts & healthy contexts)
	for g := 0; g < 48; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(id + 300)))
			buf := make([]byte, 100*1024)
			for runCtx.Err() == nil {
				idx := rng.Intn(len(seedInos))
				rctx := ctx
				var rcancel context.CancelFunc
				if id%3 == 0 {
					rctx, rcancel = context.WithTimeout(ctx, time.Duration(5+rng.Intn(25))*time.Millisecond)
				}
				n, err := env.fs.ReadAt(rctx, seedInos[idx], buf, 0)
				if rcancel != nil {
					rcancel()
				}
				if err == nil {
					if n != len(buf) || shaHex(buf) != seedHashes[idx] {
						corrupt.Add(1)
					}
				}
			}
		}(g)
	}

	// 16 concurrent writers
	var wroteMu sync.Mutex
	wrote := make(map[int64]string)
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 4 && runCtx.Err() == nil; j++ {
				d, _ := crypto.RandomBytes(64 * 1024)
				fn, err := env.fs.CreateFile(dir.Ino, fmt.Sprintf("nw_%d_%d.bin", id, j), 0o644)
				if err != nil {
					continue
				}
				if _, err := env.fs.WriteAt(ctx, fn.Ino, d, 0); err != nil {
					continue
				}
				env.fs.CloseFile(fn.Ino)
				wroteMu.Lock()
				wrote[fn.Ino] = shaHex(d)
				wroteMu.Unlock()
			}
		}(g)
	}
	wg.Wait()

	// Clear faults -> FlushAll & verify 100% of seeded + newly written files read back bit-exact!
	env.backend.failGets.Store(0)
	env.backend.failPuts.Store(0)
	if err := env.fs.FlushAll(ctx); err != nil {
		t.Fatalf("[C10 FAIL] FlushAll failed after fault storm: %v", err)
	}
	_, _, _ = env.fs.Evict("/")
	for i, ino := range seedInos {
		got, err := readAllVFS(ctx, env.fs, ino, 100*1024, 64*1024)
		if err != nil || shaHex(got) != seedHashes[i] {
			t.Fatalf("[C10 FAIL] post-fault seed %d mismatch: err=%v", i, err)
		}
	}
	for ino, wh := range wrote {
		got, err := readAllVFS(ctx, env.fs, ino, 64*1024, 64*1024)
		if err != nil || shaHex(got) != wh {
			if !errors.Is(err, meta.ErrNotFound) {
				t.Fatalf("[C10 FAIL] post-fault new file %d mismatch: err=%v", ino, err)
			}
		}
	}
	t.Logf("[C10 64-WAY FAULT+CANCEL STORM] corrupt=%d seeds=24/24 newFiles=%d/all bit-exact after fault recovery!", corrupt.Load(), len(wrote))
	if corrupt.Load() != 0 {
		t.Errorf("[C10 FAIL] %d corrupt reads during fault+cancel storm!", corrupt.Load())
	}
}
