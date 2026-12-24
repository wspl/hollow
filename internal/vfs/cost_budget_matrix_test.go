package vfs

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
	hsync "github.com/wspl/hollow/internal/sync"
)

// countingSpyBackend wraps *store.LocalDir to count exact ListObjects / ListPacks / GetRange calls
// so cost-budget tests can enforce strict zero-network gates (0 GETs AND 0 ListObjects).
type countingSpyBackend struct {
	*store.LocalDir
	getRangeCalls atomic.Int64
	listObjCalls  atomic.Int64
	listPackCalls atomic.Int64
}

func newCountingSpyBackend(t *testing.T, latency time.Duration) *countingSpyBackend {
	t.Helper()
	be, err := store.NewLocalDir(filepath.Join(t.TempDir(), "cloud"), latency)
	if err != nil {
		t.Fatal(err)
	}
	return &countingSpyBackend{LocalDir: be}
}

func (s *countingSpyBackend) GetRange(ctx context.Context, remoteID string, offset, length int64) ([]byte, error) {
	s.getRangeCalls.Add(1)
	return s.LocalDir.GetRange(ctx, remoteID, offset, length)
}

func (s *countingSpyBackend) ListObjects(ctx context.Context, prefix string) ([]store.SnapshotInfo, error) {
	s.listObjCalls.Add(1)
	return s.LocalDir.ListObjects(ctx, prefix)
}

func (s *countingSpyBackend) ListPacks(ctx context.Context) ([]store.SnapshotInfo, error) {
	s.listPackCalls.Add(1)
	return s.LocalDir.ListPacks(ctx)
}

// Ensure *countingSpyBackend satisfies both store.Backend and store.SyncObjectStore.
var (
	_ store.Backend         = (*countingSpyBackend)(nil)
	_ store.SyncObjectStore = (*countingSpyBackend)(nil)
)

type matrixFixture struct {
	name            string
	ino             int64
	plain           []byte
	exts            []meta.ExtentWithBlob
	isMixedPack     bool
	isFramed        bool
	extentChunkSize int64
}

// buildReadMatrixFixtures creates three real-world cloud file layouts inside one vault:
//  1. FastCDC_14MiB_MixedPack: 112 x 128 KiB extents inside a 32 MiB mixed pack (target < 45% -> majority=false).
//  2. FastCDC_14MiB_MultiPack: 112 x 128 KiB extents split 56/56 across 2 mixed packs.
//  3. Framed_16MiB_OwnPack:    4 x 4 MiB FlagFramedRaw extents in 1 dedicated 16 MiB pack (native FUSE write).
func buildReadMatrixFixtures(t *testing.T, ctx context.Context, m *meta.Store, be store.Backend, mk [32]byte) []matrixFixture {
	t.Helper()
	now := time.Now().UnixNano()
	var fixtures []matrixFixture

	makeChunk := func(packID string, buf *bytes.Buffer, raw []byte, framed bool) meta.Blob {
		h := crypto.HashBytes(raw)
		hHex := crypto.HashHex(h)
		enc, flags, err := crypto.EncryptBlobWithMode(mk, h, raw, crypto.CompressionOff)
		if err != nil {
			t.Fatal(err)
		}
		if framed && flags != crypto.FlagFramedRaw {
			t.Fatalf("expected FlagFramedRaw, got %d", flags)
		}
		off := int64(buf.Len())
		buf.Write(enc)
		return meta.Blob{
			Hash:       hHex,
			PackID:     packID,
			PackOffset: off,
			EncLen:     int64(len(enc)),
			RawLen:     int64(len(raw)),
			Flags:      flags,
		}
	}

	// Layout 1: 14 MiB FastCDC (112 x 128 KiB) in a 32 MiB mixed pack (18 MiB unrelated filler).
	{
		const chunkSz = 128 * 1024
		const nTarget = 112
		const nFiller = 144
		var pbuf bytes.Buffer
		var allBlobs []meta.Blob
		var exts []meta.Extent
		plain := make([]byte, nTarget*chunkSz)
		for i := 0; i < nFiller; i++ {
			raw, _ := crypto.RandomBytes(chunkSz)
			allBlobs = append(allBlobs, makeChunk("p_mat_mixed1", &pbuf, raw, false))
		}
		for i := 0; i < nTarget; i++ {
			raw, _ := crypto.RandomBytes(chunkSz)
			copy(plain[i*chunkSz:], raw)
			b := makeChunk("p_mat_mixed1", &pbuf, raw, false)
			allBlobs = append(allBlobs, b)
			exts = append(exts, meta.Extent{FileOffset: int64(i * chunkSz), Length: chunkSz, BlobHash: b.Hash})
		}
		rid, err := be.PutPack(ctx, "p_mat_mixed1", pbuf.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		pk := meta.Pack{PackID: "p_mat_mixed1", RemoteID: rid, Size: int64(pbuf.Len()), BlobCount: len(allBlobs), CreatedNS: now}
		if _, _, err := m.BatchImportCloudNodes([]meta.Pack{pk}, allBlobs, []meta.ImportedNodeSpec{{
			ParentIno: 1, Name: "fastcdc_14m_mixed.bin", Kind: meta.KindFile, Mode: 0o644, Size: int64(len(plain)), MtimeNS: now, Extents: exts,
		}}, true); err != nil {
			t.Fatal(err)
		}
		n, err := m.Lookup(1, "fastcdc_14m_mixed.bin")
		if err != nil {
			t.Fatal(err)
		}
		ewb, err := m.GetExtents(n.Ino)
		if err != nil {
			t.Fatal(err)
		}
		fixtures = append(fixtures, matrixFixture{
			name: "FastCDC_14MiB_MixedPack", ino: n.Ino, plain: plain, exts: ewb,
			isMixedPack: true, isFramed: false, extentChunkSize: chunkSz,
		})
	}

	// Layout 2: 14 MiB FastCDC (112 x 128 KiB) split 56/56 across 2 mixed packs (10 MiB filler each).
	{
		const chunkSz = 128 * 1024
		const half = 56
		const filler = 80
		var packs []meta.Pack
		var allBlobs []meta.Blob
		var exts []meta.Extent
		plain := make([]byte, 2*half*chunkSz)
		for pIdx := 0; pIdx < 2; pIdx++ {
			pid := fmt.Sprintf("p_mat_split_%d", pIdx)
			var pbuf bytes.Buffer
			var pBlobs []meta.Blob
			for i := 0; i < filler; i++ {
				raw, _ := crypto.RandomBytes(chunkSz)
				pBlobs = append(pBlobs, makeChunk(pid, &pbuf, raw, false))
			}
			for i := 0; i < half; i++ {
				gIdx := pIdx*half + i
				raw, _ := crypto.RandomBytes(chunkSz)
				copy(plain[gIdx*chunkSz:], raw)
				b := makeChunk(pid, &pbuf, raw, false)
				pBlobs = append(pBlobs, b)
				exts = append(exts, meta.Extent{FileOffset: int64(gIdx * chunkSz), Length: chunkSz, BlobHash: b.Hash})
			}
			rid, err := be.PutPack(ctx, pid, pbuf.Bytes())
			if err != nil {
				t.Fatal(err)
			}
			packs = append(packs, meta.Pack{PackID: pid, RemoteID: rid, Size: int64(pbuf.Len()), BlobCount: len(pBlobs), CreatedNS: now})
			allBlobs = append(allBlobs, pBlobs...)
		}
		if _, _, err := m.BatchImportCloudNodes(packs, allBlobs, []meta.ImportedNodeSpec{{
			ParentIno: 1, Name: "fastcdc_14m_multipack.bin", Kind: meta.KindFile, Mode: 0o644, Size: int64(len(plain)), MtimeNS: now, Extents: exts,
		}}, true); err != nil {
			t.Fatal(err)
		}
		n, err := m.Lookup(1, "fastcdc_14m_multipack.bin")
		if err != nil {
			t.Fatal(err)
		}
		ewb, err := m.GetExtents(n.Ino)
		if err != nil {
			t.Fatal(err)
		}
		fixtures = append(fixtures, matrixFixture{
			name: "FastCDC_14MiB_MultiPack", ino: n.Ino, plain: plain, exts: ewb,
			isMixedPack: true, isFramed: false, extentChunkSize: chunkSz,
		})
	}

	// Layout 3: 16 MiB Framed (4 x 4 MiB FlagFramedRaw blobs) in 1 dedicated 16 MiB pack.
	{
		const chunkSz = 4 * 1024 * 1024
		const nBlobs = 4
		var pbuf bytes.Buffer
		var allBlobs []meta.Blob
		var exts []meta.Extent
		plain := make([]byte, nBlobs*chunkSz)
		for i := 0; i < nBlobs; i++ {
			raw, _ := crypto.RandomBytes(chunkSz)
			copy(plain[i*chunkSz:], raw)
			b := makeChunk("p_mat_framed16", &pbuf, raw, true)
			allBlobs = append(allBlobs, b)
			exts = append(exts, meta.Extent{FileOffset: int64(i * chunkSz), Length: chunkSz, BlobHash: b.Hash})
		}
		rid, err := be.PutPack(ctx, "p_mat_framed16", pbuf.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		pk := meta.Pack{PackID: "p_mat_framed16", RemoteID: rid, Size: int64(pbuf.Len()), BlobCount: len(allBlobs), CreatedNS: now}
		if _, _, err := m.BatchImportCloudNodes([]meta.Pack{pk}, allBlobs, []meta.ImportedNodeSpec{{
			ParentIno: 1, Name: "framed_16m_ownpack.bin", Kind: meta.KindFile, Mode: 0o644, Size: int64(len(plain)), MtimeNS: now, Extents: exts,
		}}, true); err != nil {
			t.Fatal(err)
		}
		n, err := m.Lookup(1, "framed_16m_ownpack.bin")
		if err != nil {
			t.Fatal(err)
		}
		ewb, err := m.GetExtents(n.Ino)
		if err != nil {
			t.Fatal(err)
		}
		fixtures = append(fixtures, matrixFixture{
			name: "Framed_16MiB_OwnPack", ino: n.Ino, plain: plain, exts: ewb,
			isMixedPack: false, isFramed: true, extentChunkSize: chunkSz,
		})
	}

	return fixtures
}

func clearFixtureFromCache(c *cache.Store, fx matrixFixture) {
	for _, ex := range fx.exts {
		c.EvictBlob(ex.Blob.Hash)
	}
}

func prewarmRange(t *testing.T, c *cache.Store, fx matrixFixture, startOff, endOff int64) {
	t.Helper()
	if fx.isFramed {
		// Pre-warm exact 64 KiB frames in [startOff, endOff) inside the corresponding 4 MiB blob.
		for _, ex := range fx.exts {
			lo := max(startOff, ex.FileOffset)
			hi := min(endOff, ex.FileOffset+ex.Length)
			if hi <= lo {
				continue
			}
			sf := uint64((lo - ex.FileOffset) / crypto.FramePlainSize)
			if err := c.PutFramesWithKind(ex.Blob.Hash, sf, fx.plain[lo:hi], cache.KindNormal); err != nil {
				t.Fatal(err)
			}
		}
		return
	}
	for _, ex := range fx.exts {
		if ex.FileOffset >= startOff && ex.FileOffset+ex.Length <= endOff {
			if err := c.PutBlobWithKind(ex.Blob.Hash, fx.plain[ex.FileOffset:ex.FileOffset+ex.Length], cache.KindNormal); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func streamReadAndVerify(t *testing.T, ctx context.Context, fs *FS, fx matrixFixture, startOff int64, bufSize int) int64 {
	t.Helper()
	buf := make([]byte, bufSize)
	var total int64
	for off := startOff; off < int64(len(fx.plain)); {
		want := min(int64(bufSize), int64(len(fx.plain))-off)
		n, err := fs.ReadAt(ctx, fx.ino, buf[:want], off)
		if err != nil && err != io.EOF {
			t.Fatalf("%s ReadAt(off=%d, len=%d): %v", fx.name, off, want, err)
		}
		if int64(n) != want || !bytes.Equal(buf[:n], fx.plain[off:off+int64(n)]) {
			t.Fatalf("%s bit-exact mismatch at off=%d (got %d/%d bytes)", fx.name, off, n, want)
		}
		off += int64(n)
		total += int64(n)
	}
	fs.WaitPrefetch()
	return total
}

// TestCostBudget_OrthogonalReadMatrix systematically audits the cross-product of:
//
//	{FastCDC mixed pack, FastCDC multi-pack, Framed 4 MiB own pack}
//	  x {AllCold 8 KiB, AllCold 32 KiB, Head-512K Cached 128 KiB,
//	     Mid-File 2 MiB Range-Seek 8 KiB, Middle Cached Islands, Header-Sniff + Reopen 8 KiB}
//
// enforcing hard quantitative budgets on cloud GET count, wire amplification, and whole-pack isolation.
func TestCostBudget_OrthogonalReadMatrix(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	m, err := meta.Open(filepath.Join(dir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	c, err := cache.New(filepath.Join(dir, "staging"), filepath.Join(dir, "cache"), 512<<20)
	if err != nil {
		t.Fatal(err)
	}
	c.SetRAMCap(128 << 20)
	// High-RTT backend (25ms > 20ms threshold) so high-RTT coalescing paths are exercised.
	be := newCountingSpyBackend(t, 25*time.Millisecond)
	var mk [32]byte
	mk[0] = 0x71

	fixtures := buildReadMatrixFixtures(t, ctx, m, be, mk)
	fs := New(DefaultConfig(), pack.DefaultConfig(), mk, m, c, be)
	fs.recordBackendRTT(120 * time.Millisecond)

	type scenario struct {
		name      string
		setup     func(fx matrixFixture)
		startOff  int64
		bufSize   int
		maxGets   int64
		maxAmp    float64
		probeHead bool
	}

	scenarios := []scenario{
		{
			name:     "Cold_8KiB_HTTPStream",
			startOff: 0,
			bufSize:  8 * 1024,
			maxGets:  9,
			maxAmp:   1.30,
		},
		{
			name:     "Cold_32KiB_CopyStream",
			startOff: 0,
			bufSize:  32 * 1024,
			maxGets:  9,
			maxAmp:   1.30,
		},
		{
			name: "Head512KCached_128KiB",
			setup: func(fx matrixFixture) {
				prewarmRange(t, c, fx, 0, 512*1024)
			},
			startOff: 512 * 1024,
			bufSize:  128 * 1024,
			maxGets:  8,
			maxAmp:   1.35,
		},
		{
			name: "MidFile2MiB_RangeSeek_8KiB",
			setup: func(fx matrixFixture) {
				prewarmRange(t, c, fx, 0, 2*1024*1024)
			},
			startOff: 2 * 1024 * 1024,
			bufSize:  8 * 1024,
			maxGets:  12,
			maxAmp:   1.45,
		},
		{
			name: "MiddleCachedIslands_128KiB",
			setup: func(fx matrixFixture) {
				if !fx.isFramed {
					// Pre-warm two 128 KiB islands inside the file so coalescing must bridge them cleanly.
					prewarmRange(t, c, fx, 10*128*1024, 11*128*1024)
					prewarmRange(t, c, fx, 50*128*1024, 51*128*1024)
				} else {
					prewarmRange(t, c, fx, 256*1024, 320*1024)
				}
			},
			startOff: 0,
			bufSize:  128 * 1024,
			maxGets:  8,
			maxAmp:   1.30,
		},
		{
			name:      "HeaderSniff64K_ThenReopen_8KiB",
			startOff:  0,
			bufSize:   8 * 1024,
			maxGets:   9,
			maxAmp:    1.30,
			probeHead: true,
		},
	}

	for _, fx := range fixtures {
		for _, sc := range scenarios {
			t.Run(fx.name+"/"+sc.name, func(t *testing.T) {
				clearFixtureFromCache(c, fx)
				fs.ResetColdReadState()
				fs.recordBackendRTT(120 * time.Millisecond)
				if sc.setup != nil {
					sc.setup(fx)
				}

				if sc.probeHead {
					g0 := be.getRangeCalls.Load()
					b0 := be.Stats().GetBytes.Load()
					head := make([]byte, 64*1024)
					if n, err := fs.ReadAt(ctx, fx.ino, head, 0); err != nil || n != len(head) || !bytes.Equal(head, fx.plain[:len(head)]) {
						t.Fatalf("header probe failed: n=%d err=%v", n, err)
					}
					probeGets := be.getRangeCalls.Load() - g0
					probeBytes := be.Stats().GetBytes.Load() - b0
					// Probing 64 KiB on a 14-16 MiB file must stay tight (<= 1 GET), never blasting a 32 MiB pack.
					if probeGets > 1 {
						t.Fatalf("header probe issued %d GETs (want <= 1)", probeGets)
					}
					if fx.isFramed && probeBytes > 512*1024 {
						t.Fatalf("framed header probe downloaded %.2f MiB (want <= 0.5 MiB)", float64(probeBytes)/(1<<20))
					}
				}

				g0 := be.getRangeCalls.Load()
				b0 := be.Stats().GetBytes.Load()
				wp0 := fs.Metrics.WholePackFetches.Load()

				readBytes := streamReadAndVerify(t, ctx, fs, fx, sc.startOff, sc.bufSize)

				gets := be.getRangeCalls.Load() - g0
				wireBytes := be.Stats().GetBytes.Load() - b0
				wp := fs.Metrics.WholePackFetches.Load() - wp0
				amp := float64(wireBytes) / float64(max(readBytes, 1))

				t.Logf("%s/%s: read=%.2fMiB GETs=%d wire=%.2fMiB amp=%.2fx wholePacks=%d",
					fx.name, sc.name, float64(readBytes)/(1<<20), gets, float64(wireBytes)/(1<<20), amp, wp)

				if gets > sc.maxGets {
					t.Errorf("GET budget exceeded: got %d > max %d", gets, sc.maxGets)
				}
				if amp > sc.maxAmp {
					t.Errorf("wire amplification budget exceeded: got %.2fx > max %.2fx (wire=%.2f MiB, read=%.2f MiB)",
						amp, sc.maxAmp, float64(wireBytes)/(1<<20), float64(readBytes)/(1<<20))
				}
				if fx.isMixedPack && wp != 0 {
					t.Errorf("mixed pack triggered %d whole-pack fetches (want 0)", wp)
				}
			})
		}
	}
}

// TestCostBudget_ConcurrentStaggeredReadersNoDuplicateGets simulates two HTTP clients streaming
// the exact same cold 14 MiB FastCDC mixed-pack asset with staggered starts and different buffer
// sizes, verifying fileRunInFlight coalesces them instead of doubling Google Drive traffic.
func TestCostBudget_ConcurrentStaggeredReadersNoDuplicateGets(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	m, err := meta.Open(filepath.Join(dir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	c, err := cache.New(filepath.Join(dir, "staging"), filepath.Join(dir, "cache"), 512<<20)
	if err != nil {
		t.Fatal(err)
	}
	c.SetRAMCap(128 << 20)
	be := newCountingSpyBackend(t, 30*time.Millisecond)
	var mk [32]byte
	mk[0] = 0x72

	fixtures := buildReadMatrixFixtures(t, ctx, m, be, mk)
	fx := fixtures[0] // FastCDC_14MiB_MixedPack
	fs := New(DefaultConfig(), pack.DefaultConfig(), mk, m, c, be)
	fs.recordBackendRTT(120 * time.Millisecond)

	clearFixtureFromCache(c, fx)
	fs.ResetColdReadState()
	fs.recordBackendRTT(120 * time.Millisecond)

	g0 := be.getRangeCalls.Load()
	b0 := be.Stats().GetBytes.Load()

	var wg sync.WaitGroup
	wg.Add(2)
	// Client A: 8 KiB HTTP streamer starting at offset 0.
	go func() {
		defer wg.Done()
		streamReadAndVerify(t, ctx, fs, fx, 0, 8*1024)
	}()
	// Client B: 64 KiB streamer starting 10ms later at offset 0 (staggered concurrent arrival).
	go func() {
		defer wg.Done()
		time.Sleep(10 * time.Millisecond)
		streamReadAndVerify(t, ctx, fs, fx, 0, 64*1024)
	}()
	wg.Wait()
	fs.WaitPrefetch()

	gets := be.getRangeCalls.Load() - g0
	wireBytes := be.Stats().GetBytes.Load() - b0
	amp := float64(wireBytes) / float64(len(fx.plain))
	t.Logf("2 concurrent staggered readers on 14 MiB FastCDC mixed pack: total GETs=%d wire=%.2f MiB (%.2fx of single file)",
		gets, float64(wireBytes)/(1<<20), amp)

	if gets > 10 {
		t.Fatalf("staggered concurrent readers caused duplicate GET storm: %d GETs (want <= 10)", gets)
	}
	if amp > 1.40 {
		t.Fatalf("staggered concurrent readers downloaded %.2fx file size (want <= 1.40x)", amp)
	}
}

// TestCostBudget_EndToEndVFSToSSDAdmissionClosedLoop verifies the real VFS -> S3-GDSF SSD cache
// closed loop (NOT synthetic PutKind unit tests!) across RAM eviction cycles:
//   - Case A: 14 MiB FastCDC mixed-pack asset on 512 MiB SSD -> admitted on 1st read -> 0 GETs after RAM flush.
//   - Case B: 16 MiB Framed own-pack asset on 512 MiB SSD -> 1st read DRAM+Ghost (0 SSD wear) ->
//     2nd read promotes via Ghost to SSD Main -> 3rd read after RAM flush hits SSD with 0 GETs!
//   - Case C: 16 MiB streaming file on tiny 32 MiB SSD -> strictly bypasses SSD (0 SSD bytes written).
func TestCostBudget_EndToEndVFSToSSDAdmissionClosedLoop(t *testing.T) {
	ctx := context.Background()
	var mk [32]byte
	mk[0] = 0x73

	// flushDRAM pushes unrelated KindSeqStream blocks through the DRAM ring so target blobs are
	// guaranteed evicted from RAM while SSD contents remain intact.
	flushDRAM := func(c *cache.Store, ramCap int64) {
		chunk := bytes.Repeat([]byte("D"), 1<<20)
		count := int(ramCap/(1<<20)) + 4
		for i := 0; i < count; i++ {
			_ = c.PutBlobWithKind(fmt.Sprintf("dram_flush_%04d", i), chunk, cache.KindSeqStream)
		}
	}

	t.Run("LargeSSD_512MiB_FastCDCAndFramedGhostPromotion", func(t *testing.T) {
		dir := t.TempDir()
		m, err := meta.Open(filepath.Join(dir, "meta.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()
		const ssdCap = 512 << 20
		const ramCap = 24 << 20
		c, err := cache.New(filepath.Join(dir, "staging"), filepath.Join(dir, "cache"), ssdCap)
		if err != nil {
			t.Fatal(err)
		}
		c.SetRAMCap(ramCap)
		be := newCountingSpyBackend(t, 0)

		fixtures := buildReadMatrixFixtures(t, ctx, m, be, mk)
		fs := New(DefaultConfig(), pack.DefaultConfig(), mk, m, c, be)

		// Case A: 14 MiB FastCDC mixed-pack asset (128 KiB chunks < 1 MiB -> direct SSD admission).
		fxFast := fixtures[0]
		streamReadAndVerify(t, ctx, fs, fxFast, 0, 128*1024)
		if ssd := c.Stats().SSDBytes; ssd < 12<<20 {
			t.Fatalf("Case A expected 14 MiB FastCDC asset in SSD (>= 12 MiB), got %.2f MiB", float64(ssd)/(1<<20))
		}
		flushDRAM(c, ramCap)
		g0 := be.getRangeCalls.Load()
		ssdHits0 := c.Stats().SSDHits
		streamReadAndVerify(t, ctx, fs, fxFast, 0, 128*1024)
		if gets := be.getRangeCalls.Load() - g0; gets != 0 {
			t.Fatalf("Case A 2nd read after RAM flush hit cloud (%d GETs, want 0 SSD hits)", gets)
		}
		if hits := c.Stats().SSDHits - ssdHits0; hits < 100 {
			t.Fatalf("Case A expected >= 100 SSD hits after RAM flush, got %d", hits)
		}
		t.Logf("Case A PASS: 14 MiB FastCDC -> 0 cloud GETs after RAM flush (%d SSD hits)", c.Stats().SSDHits-ssdHits0)

		// Case B: 16 MiB Framed own-pack asset (4 x 4 MiB blobs -> 1st touch DRAM+Ghost, 2nd touch SSD Main!).
		fxFramed := fixtures[2]
		ssdBeforeB := c.Stats().SSDBytes
		streamReadAndVerify(t, ctx, fs, fxFramed, 0, 128*1024)
		ssdAfterB1 := c.Stats().SSDBytes
		// First touch of 4 MiB blobs may store only tiny 64 KiB frames before sequential escalation;
		// the bulk 4 MiB blobs must land in Ghost without blasting 16 MiB to SSD on 1st touch.
		if ssdAfterB1-ssdBeforeB > 2<<20 {
			t.Fatalf("Case B 1st read wrote %.2f MiB to SSD (expected <= 2 MiB; 4 MiB blobs should enter Ghost first)",
				float64(ssdAfterB1-ssdBeforeB)/(1<<20))
		}
		// Flush RAM and also evict any cached small frames so 2nd read exercises Ghost promotion!
		flushDRAM(c, ramCap)
		fs.ResetColdReadState()
		gp0 := c.Stats().GhostPromotes
		streamReadAndVerify(t, ctx, fs, fxFramed, 0, 128*1024)
		ssdAfterB2 := c.Stats().SSDBytes
		gpDelta := c.Stats().GhostPromotes - gp0
		if gpDelta < 3 || ssdAfterB2-ssdBeforeB < 12<<20 {
			t.Fatalf("Case B 2nd read failed Ghost->SSD promotion: ghostPromotes=%d ssdDelta=%.2f MiB (want >=3 promotes, >=12 MiB)",
				gpDelta, float64(ssdAfterB2-ssdBeforeB)/(1<<20))
		}
		// Flush RAM AGAIN -> 3rd read MUST be served purely from SSD Main with 0 cloud GETs!
		flushDRAM(c, ramCap)
		fs.ResetColdReadState()
		g0 = be.getRangeCalls.Load()
		streamReadAndVerify(t, ctx, fs, fxFramed, 0, 128*1024)
		if gets := be.getRangeCalls.Load() - g0; gets != 0 {
			t.Fatalf("Case B 3rd read after Ghost->SSD promotion & RAM flush hit cloud (%d GETs, want 0!)", gets)
		}
		t.Logf("Case B PASS: 16 MiB Framed own-pack -> 1st read Ghost (0 bulk SSD wear), 2nd read promoted (%d Ghost hits, +%.1f MiB SSD), 3rd read 0 GETs!",
			gpDelta, float64(ssdAfterB2-ssdBeforeB)/(1<<20))
	})

	t.Run("TinySSD_32MiB_16MiBVideoStrictlyBypassesSSD", func(t *testing.T) {
		dir := t.TempDir()
		m, err := meta.Open(filepath.Join(dir, "meta.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()
		const ssdCap = 32 << 20
		const ramCap = 24 << 20
		c, err := cache.New(filepath.Join(dir, "staging"), filepath.Join(dir, "cache"), ssdCap)
		if err != nil {
			t.Fatal(err)
		}
		c.SetRAMCap(ramCap)
		be := newCountingSpyBackend(t, 0)

		fixtures := buildReadMatrixFixtures(t, ctx, m, be, mk)
		fs := New(DefaultConfig(), pack.DefaultConfig(), mk, m, c, be)

		// On 32 MiB SSD, fileRunCacheMaxBytes() == 4 MiB -> 14 MiB FastCDC & 16 MiB Framed MUST bypass SSD!
		fxFast := fixtures[0]
		streamReadAndVerify(t, ctx, fs, fxFast, 0, 128*1024)
		flushDRAM(c, ramCap)
		fs.ResetColdReadState()
		streamReadAndVerify(t, ctx, fs, fxFast, 0, 128*1024)
		if ssd := c.Stats().SSDBytes; ssd > 2<<20 {
			t.Fatalf("Case C expected 14 MiB stream on tiny 32 MiB SSD to bypass SSD (<= 2 MiB), got %.2f MiB", float64(ssd)/(1<<20))
		}
		if bypass := c.Stats().SeqBypasses; bypass < 100 {
			t.Fatalf("Case C expected >= 100 SeqBypasses, got %d", bypass)
		}
		t.Logf("Case C PASS: 14 MiB stream on 32 MiB SSD -> SSDBytes=%.2f MiB, SeqBypasses=%d",
			float64(c.Stats().SSDBytes)/(1<<20), c.Stats().SeqBypasses)
	})
}

// TestCostBudget_CoexistingMultiModeZeroNetworkGate verifies that when a Cloud Drive vault shares
// its cloud bucket with a large V2 Merkle-sharded Backup history (64 encrypted tree shards +
// multiple manifests), read-only status dry-runs and healthy Gear-1 Auto-GC execute with
// EXACTLY 0 cloud GETs AND 0 ListObjects calls, while real dead-pack GC lazily scans shards and
// still protects backup-pinned packs while reclaiming unpinned dead packs.
func TestCostBudget_CoexistingMultiModeZeroNetworkGate(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	m, err := meta.Open(filepath.Join(dir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	c, err := cache.New(filepath.Join(dir, "staging"), filepath.Join(dir, "cache"), 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	be := newCountingSpyBackend(t, 0)
	var mk [32]byte
	mk[0] = 0x74
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence = 0
	pcfg.TinyQuiescence = 0
	fs := New(DefaultConfig(), pcfg, mk, m, c, be)

	// Upload two independent files in separate packs: one backup-pinned, one unpinned.
	n1, err := fs.CreateFile(1, "pinned_by_backup.bin", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	d1 := bytes.Repeat([]byte("P"), 8192)
	if _, err := fs.WriteAt(ctx, n1.Ino, d1, 0); err != nil {
		t.Fatal(err)
	}
	fs.CloseFile(n1.Ino)
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}

	n2, err := fs.CreateFile(1, "unpinned_ephemeral.bin", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	d2 := bytes.Repeat([]byte("U"), 8192)
	if _, err := fs.WriteAt(ctx, n2.Ino, d2, 0); err != nil {
		t.Fatal(err)
	}
	fs.CloseFile(n2.Ino)
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}

	e1, err := m.GetExtents(n1.Ino)
	if err != nil || len(e1) != 1 {
		t.Fatalf("GetExtents(n1): %v", err)
	}
	b1 := e1[0].Blob

	// Publish a realistic V2 Merkle-sharded BackupSnapshot with 64 encrypted tree shards in the same bucket!
	syncStore, err := hsync.NewBackendObjectStore(be)
	if err != nil {
		t.Fatal(err)
	}
	const numShards = 64
	shardHashes := make([]string, numShards)
	for i := 0; i < numShards; i++ {
		shard := &hsync.BackupTreeShard{
			Version: 1,
			Entries: []hsync.BackupEntry{{
				RelPath: fmt.Sprintf("shard_%02d/item.bin", i),
				Kind:    meta.KindFile,
				Mode:    0o644,
				Size:    int64(len(d1)),
			}},
			Blobs: map[string]hsync.BlobRecord{},
		}
		if i == 37 {
			// Embed the pinned blob deep in shard #37.
			shard.Entries[0].Extents = []hsync.ExtentRef{{FileOffset: 0, Length: int64(len(d1)), BlobHash: b1.Hash}}
			shard.Blobs[b1.Hash] = hsync.BlobRecord{
				Hash: b1.Hash, PackID: b1.PackID, RemoteID: b1.RemoteID,
				PackOffset: b1.PackOffset, EncLen: b1.EncLen, RawLen: b1.RawLen, Flags: b1.Flags,
			}
		}
		sh, enc, err := hsync.EncodeBackupTreeShard(mk, shard)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := syncStore.PutObject(ctx, hsync.BackupTreeShardObjectPath(sh), enc); err != nil {
			t.Fatal(err)
		}
		shardHashes[i] = sh
	}
	rootSnap := &hsync.BackupSnapshot{
		Version:      2,
		ID:           "bsnap-v2-64shards",
		FolderID:     "srv-blobs",
		RemotePrefix: "/backups/srv-blobs",
		CreatedNS:    time.Now().UnixNano(),
		FileCount:    numShards,
		ShardCount:   numShards,
		TreeShards:   shardHashes,
	}
	if _, err := hsync.PutBackupSnapshotMerkleRoot(ctx, syncStore, mk, rootSnap); err != nil {
		t.Fatalf("PutBackupSnapshotMerkleRoot: %v", err)
	}

	// Gate 1: Healthy Gear-1 Auto-GC -> MUST do EXACTLY 0 GetRange AND 0 ListObjects!
	g0, l0 := be.getRangeCalls.Load(), be.listObjCalls.Load()
	rep1, err := fs.RunGC(ctx, GCOptions{DryRun: false, AllowRepack: false, MinLiveRatio: 0.60, GracePeriod: 0, SkipSnapshot: true})
	if err != nil {
		t.Fatalf("healthy Gear-1 GC: %v", err)
	}
	if be.getRangeCalls.Load()-g0 != 0 || be.listObjCalls.Load()-l0 != 0 {
		t.Fatalf("healthy Gear-1 Auto-GC touched cloud with 64 backup shards: GETs=%d Lists=%d (want 0, 0)",
			be.getRangeCalls.Load()-g0, be.listObjCalls.Load()-l0)
	}
	if rep1.DeadPacks != 0 {
		t.Fatalf("expected 0 dead packs, got %d", rep1.DeadPacks)
	}

	// Gate 2: hollow status dry-run (DryRun + SkipBackupScan + AllowRepack) -> EXACTLY 0 GETs & 0 Lists!
	g0, l0 = be.getRangeCalls.Load(), be.listObjCalls.Load()
	if _, err := fs.RunGC(ctx, GCOptions{DryRun: true, SkipBackupScan: true, AllowRepack: true, MinLiveRatio: 0.60, MinPackSize: 4 << 20}); err != nil {
		t.Fatalf("status dry-run GC: %v", err)
	}
	if be.getRangeCalls.Load()-g0 != 0 || be.listObjCalls.Load()-l0 != 0 {
		t.Fatalf("status DryRun+SkipBackupScan touched cloud: GETs=%d Lists=%d (want 0, 0)",
			be.getRangeCalls.Load()-g0, be.listObjCalls.Load()-l0)
	}

	// Gate 3: Unlink BOTH files -> real GC must lazily scan all 64 shards, PROTECT pinned pack #1,
	// and RECLAIM unpinned dead pack #2!
	if err := fs.Unlink(1, "pinned_by_backup.bin"); err != nil {
		t.Fatal(err)
	}
	if err := fs.Unlink(1, "unpinned_ephemeral.bin"); err != nil {
		t.Fatal(err)
	}
	g0, l0 = be.getRangeCalls.Load(), be.listObjCalls.Load()
	rep3, err := fs.RunGC(ctx, GCOptions{DryRun: false, AllowRepack: false, GracePeriod: 0, SkipSnapshot: true})
	if err != nil {
		t.Fatalf("real GC on mixed dead packs: %v", err)
	}
	if be.getRangeCalls.Load()-g0 < numShards {
		t.Fatalf("expected lazy backup scan to inspect >= %d shards, got %d GETs", numShards, be.getRangeCalls.Load()-g0)
	}
	if rep3.SkippedGrace != 1 || rep3.DeadPacks != 1 {
		t.Fatalf("expected 1 backup-pinned pack protected + 1 unpinned dead pack reclaimed, got %+v", rep3)
	}
	t.Logf("Multi-Mode Gate PASS: healthy Auto-GC=0 GETs/0 Lists, status=0 GETs/0 Lists, real GC scanned %d shards -> protected=1 reclaimed=1",
		be.getRangeCalls.Load()-g0)
}

// TestCostBudget_AutoSnapshotContinuousWriteNoStarvation verifies that nonstop continuous file
// writes NEVER starve background AutoSnapshot (neither the very first boot snapshot nor subsequent
// incremental HLWD1 deltas).
func TestCostBudget_AutoSnapshotContinuousWriteNoStarvation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dir := t.TempDir()
	m, err := meta.Open(filepath.Join(dir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	c, err := cache.New(filepath.Join(dir, "staging"), filepath.Join(dir, "cache"), 32<<20)
	if err != nil {
		t.Fatal(err)
	}
	be := newCountingSpyBackend(t, 0)
	var mk [32]byte
	mk[0] = 0x75

	vcfg := DefaultConfig()
	vcfg.AutoSnapshot = true
	vcfg.AutoSnapshotMinInterval = 180 * time.Millisecond
	vcfg.AutoSnapshotCompactInterval = 24 * time.Hour

	pcfg := pack.DefaultConfig()
	pcfg.Quiescence = 20 * time.Millisecond
	pcfg.TinyQuiescence = 20 * time.Millisecond

	fs := New(vcfg, pcfg, mk, m, c, be)
	fs.Start(ctx)
	defer fs.Stop()

	// Continuously create + write + commit a file every 35ms (faster than settleWin=90ms!),
	// ensuring time.Since(lastCommitAt) NEVER settles during the entire test window!
	stopWriter := make(chan struct{})
	var writerWG sync.WaitGroup
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		tk := time.NewTicker(35 * time.Millisecond)
		defer tk.Stop()
		seq := 0
		for {
			select {
			case <-stopWriter:
				return
			case <-tk.C:
				seq++
				n, err := fs.CreateFile(1, fmt.Sprintf("stream_%04d.dat", seq), 0o644)
				if err != nil {
					continue
				}
				_, _ = fs.WriteAt(ctx, n.Ino, []byte("continuous-write-payload"), 0)
				fs.CloseFile(n.Ino)
			}
		}
	}()

	// Poll up to 3s for at least 2 cloud snapshots (1 base HLWS2 + >=1 incremental HLWD1 delta)
	// WITHOUT ever pausing the nonstop writer!
	deadline := time.Now().Add(3 * time.Second)
	var snaps []store.SnapshotInfo
	for time.Now().Before(deadline) {
		snaps, err = be.ListSnapshots(ctx)
		if err == nil && len(snaps) >= 2 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	close(stopWriter)
	writerWG.Wait()

	if len(snaps) < 2 {
		t.Fatalf("continuous writes starved AutoSnapshot! expected >= 2 cloud snapshots (base + delta) within 3s, got %d: %+v",
			len(snaps), snaps)
	}
	t.Logf("AutoSnapshot Non-Starvation PASS: published %d snapshots under continuous 35ms write stream (%s, %s)",
		len(snaps), snaps[0].Name, snaps[1].Name)
}

// Every size of file is read by one of several paths. Files of one blob between 2 and 4 MiB, as
// most photos are, once had none that read ahead: every 128 KiB took a request of its own.
//
// Files imported from a backup consist of many small chunks instead.
func TestCostBudget_FilesOfAnySize(t *testing.T) {
	t.Run("written", func(t *testing.T) { testFilesOfAnySize(t, 4<<20) })
	t.Run("imported", func(t *testing.T) { testFilesOfAnySize(t, 128<<10) })
}

func testFilesOfAnySize(t *testing.T, chunk int64) {
	ctx := context.Background()
	sizes := []int64{300 << 10, 1 << 20, 2<<20 - 1, 2 << 20, 2<<20 + 1, 2300 << 10, 3 << 20, 4<<20 - 1, 4 << 20, 4<<20 + 1, 5 << 20, 6 << 20, 8<<20 + 1, 13 << 20}
	for _, link := range []struct {
		name string
		rtt  time.Duration
	}{{"slow", 300 * time.Millisecond}, {"fast", 2 * time.Millisecond}} {
		dir := t.TempDir()
		m, err := meta.Open(filepath.Join(dir, "meta.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()
		c, err := cache.New(filepath.Join(dir, "staging"), filepath.Join(dir, "cache"), 512<<20)
		if err != nil {
			t.Fatal(err)
		}
		c.SetRAMCap(256 << 20)
		be := newCountingSpyBackend(t, 0)
		mk := [32]byte{0x72}
		fs := New(DefaultConfig(), pack.DefaultConfig(), mk, m, c, be)

		var buf bytes.Buffer // one pack with all of them, so that none owns most of it
		var blobs []meta.Blob
		var nodes []meta.ImportedNodeSpec
		plain := map[int64][]byte{}
		for _, size := range sizes {
			data, _ := crypto.RandomBytes(int(size))
			plain[size] = data
			var exts []meta.Extent
			for off := int64(0); off < size; off += chunk {
				raw := data[off:min(off+chunk, size)]
				h := crypto.HashBytes(raw)
				enc, flags, err := crypto.EncryptBlobWithMode(mk, h, raw, crypto.CompressionOff)
				if err != nil {
					t.Fatal(err)
				}
				blobs = append(blobs, meta.Blob{Hash: crypto.HashHex(h), PackID: "p", PackOffset: int64(buf.Len()), EncLen: int64(len(enc)), RawLen: int64(len(raw)), Flags: flags})
				buf.Write(enc)
				exts = append(exts, meta.Extent{FileOffset: off, Length: int64(len(raw)), BlobHash: crypto.HashHex(h)})
			}
			nodes = append(nodes, meta.ImportedNodeSpec{ParentIno: 1, Name: fmt.Sprint(size), Kind: meta.KindFile, Mode: 0o644, Size: size, MtimeNS: 1, Extents: exts})
		}
		rid, err := be.PutPack(ctx, "p", buf.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := m.BatchImportCloudNodes([]meta.Pack{{PackID: "p", RemoteID: rid, Size: int64(buf.Len()), BlobCount: len(blobs), CreatedNS: 1}}, blobs, nodes, true); err != nil {
			t.Fatal(err)
		}

		worst := map[string]int64{}
		for _, size := range sizes {
			n, err := m.Lookup(1, fmt.Sprint(size))
			if err != nil {
				t.Fatal(err)
			}
			for _, how := range []struct {
				name  string
				step  int64
				pairs bool // like the kernel, which reads ahead with two requests that can overtake each other
			}{{"8 KiB", 8 << 10, false}, {"128 KiB", 128 << 10, false}, {"128 KiB, out of order", 128 << 10, true}, {"1 MiB", 1 << 20, false}} {
				for _, b := range blobs {
					c.EvictBlob(b.Hash)
				}
				fs.ResetColdReadState()
				for range 30 {
					fs.recordBackendRTT(link.rtt)
				}
				var offs []int64
				for off := int64(0); off < size; off += how.step {
					offs = append(offs, off)
				}
				for i := 1; how.pairs && i+1 < len(offs); i += 2 {
					offs[i], offs[i+1] = offs[i+1], offs[i]
				}
				gets, bytes0 := be.getRangeCalls.Load(), be.Stats().GetBytes.Load()
				for _, off := range offs {
					got := make([]byte, min(how.step, size-off))
					if k, err := fs.ReadAt(ctx, n.Ino, got, off); err != nil && err != io.EOF || !bytes.Equal(got[:k], plain[size][off:off+int64(len(got))]) {
						t.Fatalf("%d bytes at %d: %d, %v", len(got), off, k, err)
					}
				}
				fs.WaitPrefetch()
				gets, loaded := be.getRangeCalls.Load()-gets, be.Stats().GetBytes.Load()-bytes0
				worst[how.name] = max(worst[how.name], gets)
				limit := 5 + size/(1<<20) // the first requests find out that it is a stream
				if link.name == "slow" && size <= 4<<20 {
					limit = (size + size/chunk*64 + 4<<20 - 1) / (4 << 20) // of 4 MiB with the overhead of encryption
				}
				if gets > limit || loaded > size*2 {
					t.Errorf("%s link, %.1f MiB in reads of %s: %d requests, %.1f MiB downloaded", link.name, float64(size)/(1<<20), how.name, gets, float64(loaded)/(1<<20))
				}
			}
		}
		t.Logf("%s link: most requests for a file: %v", link.name, worst)
	}
}
