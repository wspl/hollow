package vfs

import (
	"bytes"
	"context"
	"math/rand"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
)

// roundsBackend finds out how many requests a reader had to make one after the other.
type roundsBackend struct {
	*countingSpyBackend
	mu     sync.Mutex
	done   int // requests one after the other that are complete
	bytes  int64
	rounds int
}

func (b *roundsBackend) GetRange(ctx context.Context, id string, off, n int64) ([]byte, error) {
	b.mu.Lock()
	round := b.done + 1
	b.rounds = max(b.rounds, round)
	b.bytes += n
	b.mu.Unlock()
	data, err := b.countingSpyBackend.GetRange(ctx, id, off, n)
	b.mu.Lock()
	b.done = max(b.done, round)
	b.mu.Unlock()
	return data, err
}

// The kernel reads a file with many requests at once, which arrive in any order, and chunks end anywhere.
// Whatever these are, a stream must be recognized at once, and nothing may be downloaded twice.
func TestColdStreamsTakeFewRounds(t *testing.T) {
	const size, request = 14 << 20, 128 << 10
	layouts := 12
	if testing.Short() {
		layouts = 5
	}
	for _, tc := range []struct{ window, median, worst int }{{1, 3, 4}, {2, 3, 4}, {4, 2, 4}, {8, 2, 4}, {12, 2, 4}} {
		var all []int
		for seed := range layouts {
			r := rand.New(rand.NewSource(int64(seed)))
			fs, ino, be := randomLayout(t, r, size)
			wanted := make(chan int, size/request)
			next := make(chan struct{}, size/request)
			var wg sync.WaitGroup
			var mu sync.Mutex
			read := make([]bool, size/request)
			for range tc.window {
				wg.Add(1)
				go func() {
					defer wg.Done()
					buf := make([]byte, request)
					for i := range wanted {
						if n, err := fs.ReadAt(t.Context(), ino, buf, int64(i)*request); err != nil || n != request {
							t.Errorf("read %d bytes at %d: %v", n, i*request, err)
						}
						mu.Lock()
						read[i] = true
						mu.Unlock()
						next <- struct{}{}
					}
				}()
			}
			first := r.Perm(tc.window) // the first ones overtake each other
			for _, i := range first {
				wanted <- i
			}
			for i := tc.window; i < size/request; i++ {
				for done := false; !done; { // a window of requests moves over the file
					mu.Lock()
					done = read[i-tc.window]
					mu.Unlock()
					if !done {
						<-next
					}
				}
				wanted <- i
			}
			close(wanted)
			wg.Wait()
			fs.WaitPrefetch()
			if be.bytes > size*11/10 {
				t.Errorf("%d requests at once, layout %d: %d bytes downloaded for a file of %d", tc.window, seed, be.bytes, size)
			}
			all = append(all, be.rounds)
		}
		slices.Sort(all)
		if all[len(all)/2] > tc.median || all[len(all)-1] > tc.worst {
			t.Errorf("%d requests at once: %v rounds, want at most %d for most files and %d for all", tc.window, all, tc.median, tc.worst)
		}
		t.Logf("%d requests at once: %v rounds", tc.window, all)
	}
}

// randomLayout makes a file of chunks of random sizes somewhere in a pack with those of other files.
func randomLayout(t *testing.T, r *rand.Rand, size int) (*FS, int64, *roundsBackend) {
	t.Helper()
	dir := t.TempDir()
	m, err := meta.Open(filepath.Join(dir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	c, err := cache.New(filepath.Join(dir, "staging"), filepath.Join(dir, "cache"), 512<<20)
	if err != nil {
		t.Fatal(err)
	}
	c.SetRAMCap(128 << 20)
	const latency = 60 * time.Millisecond
	be := &roundsBackend{countingSpyBackend: newCountingSpyBackend(t, latency)}
	var mk [32]byte
	var packed bytes.Buffer
	var blobs []meta.Blob
	add := func(most int) (meta.Blob, int64) {
		raw := make([]byte, min(most, 64<<10+r.Intn(192<<10)))
		r.Read(raw)
		h := crypto.HashBytes(raw)
		enc, flags, err := crypto.EncryptBlobWithMode(mk, h, raw, crypto.CompressionOff)
		if err != nil {
			t.Fatal(err)
		}
		b := meta.Blob{Hash: crypto.HashHex(h), PackID: "p", PackOffset: int64(packed.Len()), EncLen: int64(len(enc)), RawLen: int64(len(raw)), Flags: flags}
		packed.Write(enc)
		blobs = append(blobs, b)
		return b, int64(len(raw))
	}
	for before := r.Intn(17 << 20); packed.Len() < before; {
		add(size)
	}
	var exts []meta.Extent
	for off := int64(0); off < int64(size); {
		b, n := add(size - int(off))
		exts = append(exts, meta.Extent{FileOffset: off, Length: n, BlobHash: b.Hash})
		off += n
	}
	for packed.Len() < 32<<20 {
		add(size)
	}
	id, err := be.PutPack(t.Context(), "p", packed.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UnixNano()
	if _, _, err := m.BatchImportCloudNodes([]meta.Pack{{PackID: "p", RemoteID: id, Size: int64(packed.Len()), BlobCount: len(blobs), CreatedNS: now}}, blobs,
		[]meta.ImportedNodeSpec{{ParentIno: 1, Name: "f", Kind: meta.KindFile, Mode: 0o644, Size: int64(size), MtimeNS: now, Extents: exts}}, true); err != nil {
		t.Fatal(err)
	}
	n, err := m.Lookup(1, "f")
	if err != nil {
		t.Fatal(err)
	}
	fs := New(DefaultConfig(), pack.DefaultConfig(), mk, m, c, be)
	fs.recordBackendRTT(latency)
	return fs, n.Ino, be
}
