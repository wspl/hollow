package dirsync

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"runtime"
	"runtime/debug"
	"runtime/pprof"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/store"
	hsync "github.com/wspl/hollow/internal/sync"
)

// listVault is a vault with snapshots of a few files with very many extents, as the databases of a server
// have. The blobs are only a few random bytes each: a gc copies them without looking at what is in them.
type listVault struct {
	t     testing.TB
	cloud store.Backend
	st    hsync.ObjectStore
	r     *rand.Rand
	rng   *rand.ChaCha8
	files [][]hsync.BlobRecord // the blobs of each file as they are now
	data  map[string][]byte    // of every blob, if they are checked later
	want  map[string][]string  // the hashes in every snapshot, by its ID
	n     int

	perPack int        // blobs
	size    func() int // of the next blob
}

const listBlobRaw = 4096

func newListVault(t testing.TB, seed uint64, files, blobs int, keep bool) *listVault {
	t.Helper()
	dir, err := store.NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	var cloud store.Backend = dir
	if seed%2 == 1 {
		cloud = &gdriveDupIDStore{LocalDir: dir}
	}
	st, err := hsync.NewBackendObjectStore(cloud)
	if err != nil {
		t.Fatal(err)
	}
	v := &listVault{t: t, cloud: cloud, st: st, r: rand.New(rand.NewPCG(1, seed)), rng: rand.NewChaCha8([32]byte{byte(seed)}), want: make(map[string][]string), perPack: 500}
	v.size = func() int { return 40 + v.r.IntN(20) }
	if keep {
		v.data = make(map[string][]byte)
	}
	for range files {
		v.files = append(v.files, make([]hsync.BlobRecord, blobs))
	}
	return v
}

// fill gives every file its first blobs.
func (v *listVault) fill() {
	for i := range v.files {
		copy(v.files[i], v.upload(len(v.files[i])))
	}
}

// upload stores n new blobs in packs.
func (v *listVault) upload(n int) []hsync.BlobRecord {
	v.t.Helper()
	var out []hsync.BlobRecord
	for n > 0 {
		k := min(n, v.perPack)
		n -= k
		v.n++
		id := fmt.Sprintf("p_%024x", v.n)
		var pack []byte
		first := len(out)
		for range k {
			var hash [32]byte
			_, _ = v.rng.Read(hash[:])
			data := make([]byte, v.size())
			_, _ = v.rng.Read(data)
			h := hex.EncodeToString(hash[:])
			if v.data != nil {
				v.data[h] = data
			}
			out = append(out, hsync.BlobRecord{Hash: h, PackID: id, PackOffset: int64(len(pack)), EncLen: int64(len(data)), RawLen: listBlobRaw})
			pack = append(pack, data...)
		}
		rid, err := v.cloud.PutPack(context.Background(), id, pack)
		if err != nil {
			v.t.Fatal(err)
		}
		for i := range out[first:] {
			out[first+i].RemoteID = rid
		}
	}
	return out
}

// overwrite replaces a part of the blobs of every file, as often as there were backups whose snapshots
// are gone by now.
func (v *listVault) overwrite(part float64, times int) {
	v.t.Helper()
	for range times {
		for i := range v.files {
			for _, b := range v.upload(int(part * float64(len(v.files[i])))) {
				v.files[i][v.r.IntN(len(v.files[i]))] = b
			}
		}
	}
}

type listKind int

const (
	pageLists   listKind = iota // the format for files that use parts of blobs
	plainLists                  // the format for all others
	inlineLists                 // in the snapshot itself
)

func (v *listVault) snapshot(at time.Time, kind listKind) string {
	v.t.Helper()
	sh := &hsync.BackupTreeShard{Blobs: make(map[string]hsync.BlobRecord)}
	id := "list-" + at.UTC().Format("20060102-150405") + "-aaaaaa"
	for i, blobs := range v.files {
		ent := hsync.BackupEntry{RelPath: fmt.Sprintf("dir/db%d.sqlite", i), Kind: meta.KindFile, Mode: 0o600, Size: int64(len(blobs)) * listBlobRaw, ContentHash: "x"}
		for k, b := range blobs {
			ex := hsync.ExtentRef{FileOffset: int64(k) * listBlobRaw, Length: listBlobRaw, BlobHash: b.Hash}
			if k == 0 && kind == pageLists {
				ex.FileOffset, ex.BlobOffset, ex.Length = 1, 1, listBlobRaw-1
			}
			ent.Extents = append(ent.Extents, ex)
			sh.Blobs[b.Hash] = b
			if v.data != nil {
				v.want[id] = append(v.want[id], b.Hash)
			}
		}
		sh.Entries = append(sh.Entries, ent)
	}
	ctx := context.Background()
	snap := &hsync.BackupSnapshot{ID: id, FolderID: "list", RemotePrefix: "/list", DeviceID: "server", CreatedNS: at.UnixNano(), FileCount: len(v.files)}
	if kind == inlineLists {
		snap.Entries, snap.Blobs = sh.Entries, sh.Blobs
		if _, err := hsync.PutBackupSnapshot(ctx, v.st, [32]byte{1}, snap); err != nil {
			v.t.Fatal(err)
		}
		return id
	}
	hash, enc, err := hsync.EncodeBackupTreeShard([32]byte{1}, sh)
	if err != nil {
		v.t.Fatal(err)
	}
	if _, err := v.st.PutObject(ctx, hsync.BackupTreeShardObjectPath(hash), enc); err != nil {
		v.t.Fatal(err)
	}
	snap.Version, snap.ShardCount, snap.TreeShards = hsync.BackupSnapshotVersionMerkle, 1, []string{hash}
	if _, err := hsync.PutBackupSnapshotMerkleRoot(ctx, v.st, [32]byte{1}, snap); err != nil {
		v.t.Fatal(err)
	}
	return id
}

// check fails the test unless every snapshot has all of its blobs. It returns the packs that are used.
func (v *listVault) check() map[string]bool {
	v.t.Helper()
	ctx := context.Background()
	used := make(map[string]bool)
	packs := make(map[string][]byte)
	refs, err := hsync.ListBackupSnapshotRefs(ctx, v.st)
	if err != nil {
		v.t.Fatal(err)
	}
	if len(refs) != len(v.want) {
		v.t.Fatalf("%d snapshots, want %d", len(refs), len(v.want))
	}
	for id, hashes := range v.want {
		snap, _, err := hsync.GetBackupSnapshot(ctx, v.st, [32]byte{1}, id)
		if err != nil {
			v.t.Fatal(err)
		}
		var got []string
		for _, ent := range snap.Entries {
			for _, ex := range ent.Extents {
				got = append(got, ex.BlobHash)
			}
		}
		if !slices.Equal(got, hashes) {
			v.t.Fatalf("snapshot %s lists other blobs than before", id)
		}
		for _, h := range hashes {
			b := snap.Blobs[h]
			used[b.PackID] = true
			pack, ok := packs[b.RemoteID]
			if !ok {
				if pack, err = v.cloud.GetRange(ctx, b.RemoteID, 0, -1); err != nil {
					v.t.Fatalf("snapshot %s: %v", id, err)
				}
				packs[b.RemoteID] = pack
			}
			if end := b.PackOffset + b.EncLen; b.Hash != h || b.RawLen != listBlobRaw || end > int64(len(pack)) || !bytes.Equal(pack[b.PackOffset:end], v.data[h]) {
				v.t.Fatalf("snapshot %s has the wrong bytes for a blob: %+v", id, b)
			}
		}
	}
	return used
}

// register makes m the machine that has uploaded everything so far.
func (v *listVault) register(m *Manager) {
	v.t.Helper()
	listed, err := v.cloud.ListPacks(context.Background())
	if err != nil {
		v.t.Fatal(err)
	}
	for _, p := range listed {
		if err := m.state.addPack(hsync.PackRef{PackID: strings.TrimSuffix(p.Name, ".hpk"), RemoteID: p.RemoteID, Size: p.Size}, 1); err != nil {
			v.t.Fatal(err)
		}
	}
	for id := range v.want {
		snap, _, err := hsync.GetBackupSnapshot(context.Background(), v.st, [32]byte{1}, id)
		if err != nil {
			v.t.Fatal(err)
		}
		if err := m.state.putBlobs(snap.Blobs, v.present(), false); err != nil {
			v.t.Fatal(err)
		}
	}
}

func (v *listVault) present() map[string]bool {
	out := make(map[string]bool)
	for id := range v.packs() {
		out[id] = true
	}
	return out
}

// relocate finds the blobs again that a gc has moved.
func (v *listVault) relocate() {
	v.t.Helper()
	at := make(map[string]hsync.BlobRecord)
	for id := range v.want {
		snap, _, err := hsync.GetBackupSnapshot(context.Background(), v.st, [32]byte{1}, id)
		if err != nil {
			v.t.Fatal(err)
		}
		maps.Copy(at, snap.Blobs)
	}
	for _, blobs := range v.files {
		for i := range blobs {
			if b, ok := at[blobs[i].Hash]; ok {
				blobs[i] = b
			}
		}
	}
}

// checkBooks fails the test unless the vault has every blob where the books of m say.
func (v *listVault) checkBooks(m *Manager) (blobs int) {
	v.t.Helper()
	rows, err := m.state.db.Query(`SELECT hash, pack_id, remote_id, pack_offset, enc_len FROM snapshot_blobs`)
	if err != nil {
		v.t.Fatal(err)
	}
	defer rows.Close()
	packs := make(map[string][]byte)
	for rows.Next() {
		var b hsync.BlobRecord
		if err := rows.Scan(&b.Hash, &b.PackID, &b.RemoteID, &b.PackOffset, &b.EncLen); err != nil {
			v.t.Fatal(err)
		}
		pack, ok := packs[b.RemoteID]
		if !ok {
			if pack, err = v.cloud.GetRange(context.Background(), b.RemoteID, 0, -1); err != nil {
				v.t.Fatalf("the books name pack %s: %v", b.PackID, err)
			}
			packs[b.RemoteID] = pack
		}
		if end := b.PackOffset + b.EncLen; end > int64(len(pack)) || !bytes.Equal(pack[b.PackOffset:end], v.data[b.Hash]) {
			v.t.Fatalf("a blob is not where the books say: %+v", b)
		}
		blobs++
	}
	if err := rows.Err(); err != nil {
		v.t.Fatal(err)
	}
	return blobs
}

func (v *listVault) packs() map[string]int64 {
	v.t.Helper()
	listed, err := v.cloud.ListPacks(context.Background())
	if err != nil {
		v.t.Fatal(err)
	}
	out := make(map[string]int64)
	for _, p := range listed {
		out[strings.TrimSuffix(p.Name, ".hpk")] = p.Size
	}
	return out
}

var listGC = GCOptions{AllowRepack: true, MinPackSize: 1 << 10, TargetPackSize: 25_000, GracePeriod: new(time.Duration), Permanent: true}

// repackSeeds returns the seeds of the random vaults. HOLLOW_TEST_SEEDS="<first> <count>" asks for others.
func repackSeeds() (out []uint64) {
	first, count := uint64(0), uint64(12)
	if testing.Short() {
		count = 5
	}
	if s := os.Getenv("HOLLOW_TEST_SEEDS"); s != "" {
		_, _ = fmt.Sscan(s, &first, &count)
	}
	for i := range count {
		out = append(out, first+i)
	}
	return out
}

func randomListVault(t testing.TB, seed uint64, files int) *listVault {
	v := newListVault(t, seed, files, 1000, true)
	v.perPack = 20 + v.r.IntN(200)
	v.fill()
	start := time.Now().Add(-100 * 24 * time.Hour)
	for i := range 3 + v.r.IntN(5) {
		v.overwrite(0.05*v.r.Float64(), 1+v.r.IntN(40))
		v.snapshot(start.Add(time.Duration(i)*time.Hour), listKind(v.r.IntN(3)))
	}
	return v
}

// faultyBackend fails in the middle of an operation that changes the vault, or before one that reads it.
type faultyBackend struct {
	store.Backend
	left atomic.Int64 // operations
	hook func()
	once sync.Once
}

var errFault = errors.New("no network")

func (b *faultyBackend) fault() error {
	if b.left.Add(-1) == 0 {
		return errFault
	}
	return nil
}

func (b *faultyBackend) PutPack(ctx context.Context, id string, data []byte) (string, error) {
	if b.hook != nil {
		b.once.Do(b.hook)
	}
	if err := b.fault(); err != nil {
		return "", err
	}
	return b.Backend.PutPack(ctx, id, data)
}

func (b *faultyBackend) GetRange(ctx context.Context, id string, offset, length int64) ([]byte, error) {
	if err := b.fault(); err != nil {
		return nil, err
	}
	return b.Backend.GetRange(ctx, id, offset, length)
}

func (b *faultyBackend) Trash(ctx context.Context, id string) error {
	return errors.Join(b.Backend.Trash(ctx, id), b.fault())
}

func (b *faultyBackend) Delete(ctx context.Context, id string) error {
	return errors.Join(b.Backend.Delete(ctx, id), b.fault())
}

func (b *faultyBackend) PutObject(ctx context.Context, path string, data []byte) (string, error) {
	id, err := b.Backend.(store.SyncObjectStore).PutObject(ctx, path, data)
	return id, errors.Join(err, b.fault())
}

func (b *faultyBackend) ListObjects(ctx context.Context, prefix string) ([]store.SnapshotInfo, error) {
	if err := b.fault(); err != nil {
		return nil, err
	}
	return b.Backend.(store.SyncObjectStore).ListObjects(ctx, prefix)
}

func TestRepackKeepsAllBlobs(t *testing.T) {
	for _, seed := range repackSeeds() {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			v := randomListVault(t, seed, 1+int(seed%5))
			m := newTestPeer(t, v.cloud, [32]byte{1}, "gc", nil, nil)
			opt := listGC
			opt.DryRun = true
			plan, err := m.RunGCWithOptions(t.Context(), opt)
			if err != nil {
				t.Fatal(err)
			}
			v.check()
			opt.DryRun = false
			rep, err := m.RunGCWithOptions(t.Context(), opt)
			if err != nil {
				t.Fatal(err)
			}
			used, packs := v.check(), v.packs()
			t.Logf("%+v", *rep)
			if rep.RepackedPacks == 0 || rep.NewPacks == 0 || rep.RewrittenSnapshots == 0 {
				t.Fatal("nothing was repacked")
			}
			// Everything used before is moved or in a pack that has stayed.
			for id := range packs {
				if !used[id] && rep.OrphanPacks == 0 {
					t.Errorf("pack %s is left although nothing uses it", id)
				}
			}
			if plan.RepackedPacks != rep.RepackedPacks || plan.MovedBlobs != rep.MovedBlobs || plan.UploadBytes != rep.UploadBytes || plan.DownloadBytes != rep.DownloadBytes {
				t.Errorf("the dry run promised %+v", *plan)
			}
			rep, err = m.RunGCWithOptions(t.Context(), opt)
			if err != nil {
				t.Fatal(err)
			}
			if rep.RepackedPacks > 0 || rep.HardDeleted > 0 {
				t.Errorf("there is work left for a second gc: %+v", *rep)
			}
			v.check()
		})
	}
}

func TestRepackWithALimit(t *testing.T) {
	v := randomListVault(t, 4, 5)
	m := newTestPeer(t, v.cloud, [32]byte{1}, "gc", nil, nil)
	opt := listGC
	opt.DryRun = true
	all, err := m.RunGCWithOptions(t.Context(), opt)
	if err != nil {
		t.Fatal(err)
	}
	opt.DryRun, opt.MaxMoveBytes = false, all.UploadBytes/4
	left := all.RepackedPacks
	for run := 0; left > 0; run++ {
		rep, err := m.RunGCWithOptions(t.Context(), opt)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("%d of %d packs, %d bytes", rep.RepackedPacks, left, rep.UploadBytes)
		if rep.RepackedPacks == 0 || rep.UploadBytes > opt.MaxMoveBytes || run > 10 {
			t.Fatalf("run %d: %+v", run, *rep)
		}
		if run == 0 && rep.RepackedPacks <= all.RepackedPacks/4 {
			t.Errorf("the first run repacked only %d of %d packs, not those with the least use", rep.RepackedPacks, all.RepackedPacks)
		}
		left = rep.LeftPacks
		v.check()
	}

	opt.MaxMoveBytes = 1 // less than any pack
	v.relocate()
	v.overwrite(0.05, 40)
	v.snapshot(time.Now().Add(-time.Hour), pageLists)
	rep, err := m.RunGCWithOptions(t.Context(), opt)
	if err != nil {
		t.Fatal(err)
	}
	if rep.RepackedPacks != 1 || rep.LeftPacks == 0 {
		t.Errorf("a tiny limit should still move one pack: %+v", *rep)
	}
	v.check()
}

// Whenever a repack stops, all snapshots are complete, and the next gc cleans up.
func TestRepackThatFails(t *testing.T) {
	for _, seed := range repackSeeds() {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			v := randomListVault(t, seed, 1)
			unlock := func() { // what a gc does after 20 minutes
				locks, err := v.st.ListObjects(t.Context(), "gc/")
				if err != nil {
					t.Fatal(err)
				}
				for _, l := range locks {
					if err := v.st.DeleteObject(t.Context(), l.RemoteID); err != nil {
						t.Fatal(err)
					}
				}
			}
			cloud := &faultyBackend{Backend: v.cloud}
			m := newTestPeer(t, cloud, [32]byte{1}, "gc", nil, nil)
			opt := listGC
			opt.TargetPackSize = 5000
			v.register(m)
			blobs := v.checkBooks(m)
			failed := 0
			for at := 1 + v.r.Int64N(20); ; at += 1 + v.r.Int64N(at) {
				unlock()
				cloud.left.Store(at)
				_, err := m.RunGCWithOptions(t.Context(), opt)
				v.check()
				if n := v.checkBooks(m); n != blobs && err == nil {
					t.Fatalf("the books have %d of %d blobs", n, blobs)
				}
				if cloud.left.Load() > 0 {
					if err != nil {
						t.Fatal(err)
					}
					break
				}
				if err != nil {
					failed++
				}
			}
			t.Logf("failed %d times", failed)
			if failed == 0 {
				t.Error("the failures were not in the way")
			}
			cloud.left.Store(0)
			unlock()
			for range 2 {
				if _, err := m.RunGCWithOptions(t.Context(), opt); err != nil {
					t.Fatal(err)
				}
			}
			used := v.check()
			for id := range v.packs() {
				if !used[id] {
					t.Errorf("pack %s is left although nothing uses it", id)
				}
			}
			if n := v.checkBooks(m); n != blobs {
				t.Errorf("the books have %d of %d blobs", n, blobs)
			}
		})
	}
}

// While blobs are moved, another machine stores a snapshot that needs more of the old packs than was
// known.
func TestRepackDuringABackup(t *testing.T) {
	v := newListVault(t, 0, 2, 3000, true)
	v.fill()
	before := [][]hsync.BlobRecord{slices.Clone(v.files[0]), slices.Clone(v.files[1])}
	v.overwrite(0.05, 30)
	v.snapshot(time.Now().Add(-48*time.Hour), pageLists)
	after := v.files
	cloud := &faultyBackend{Backend: v.cloud}
	cloud.hook = func() {
		v.files = before
		v.snapshot(time.Now().Add(-24*time.Hour), pageLists)
		v.files = after
		v.snapshot(time.Now().Add(-23*time.Hour), inlineLists)
	}
	m := newTestPeer(t, cloud, [32]byte{1}, "gc", nil, nil)
	rep, err := m.RunGCWithOptions(t.Context(), listGC)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%+v", *rep)
	if rep.RewrittenSnapshots != 3 {
		t.Errorf("%d snapshots were changed, want all 3", rep.RewrittenSnapshots)
	}
	v.check()
	if rep.HardDeleted == 0 || rep.HardDeleted == rep.RepackedPacks {
		t.Errorf("%d of %d packs were removed; the new snapshot needs some of them, but not all", rep.HardDeleted, rep.RepackedPacks)
	}
}

func TestRepackDownloadsWhatItNeeds(t *testing.T) {
	v := newListVault(t, 0, 1, 512, true)
	v.perPack, v.size = 128, func() int { return 128 << 10 } // packs of 16 MiB
	v.fill()
	kept := map[int]bool{0: true, 1: true, 2: true, 60: true, 127: true}
	small := v.size
	v.size = func() int { return 1000 }
	next := v.upload(512)
	v.size = small
	for i := range v.files[0] {
		if !kept[i%128] {
			v.files[0][i] = next[i]
		}
	}
	v.snapshot(time.Now().Add(-48*time.Hour), pageLists)
	m := newTestPeer(t, v.cloud, [32]byte{1}, "gc", nil, nil)
	opt := listGC
	opt.TargetPackSize = 16 << 20
	rep, err := m.RunGCWithOptions(t.Context(), opt)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%+v", *rep)
	v.check()
	want := int64(4 * 5 * 128 << 10) // and the gaps in the pack of the small ones
	if rep.SparsePacks < 4 || rep.DownloadBytes < want || rep.DownloadBytes > want+1<<20 {
		t.Errorf("%d bytes were downloaded for %d", rep.DownloadBytes, want)
	}
}

// What a repack needs does not depend on how many snapshots there are.
func TestRepackMemory(t *testing.T) {
	if testing.Short() {
		t.Skip("measures memory")
	}
	defer debug.SetGCPercent(debug.SetGCPercent(20))
	peak := func(snaps int) int64 {
		v := newListVault(t, 0, 1, 30_000, false)
		v.fill()
		for i := range snaps {
			v.overwrite(0.002, 5)
			v.snapshot(time.Now().Add(time.Duration(i-100)*time.Hour), pageLists)
		}
		v.files = nil
		m := newTestPeer(t, v.cloud, [32]byte{1}, "gc", nil, nil)
		opt := listGC
		opt.MinLiveRatio = 0.999
		return peakHeap(func() {
			if rep, err := m.RunGCWithOptions(t.Context(), opt); err != nil || rep.RewrittenSnapshots != snaps {
				t.Errorf("%+v, %v", rep, err)
			}
		})
	}
	few, many := peak(8), peak(48)
	t.Logf("%d MB for 8 snapshots, %d MB for 48", few>>20, many>>20)
	if many > 2*few {
		t.Errorf("a repack took %d MB for 48 snapshots, and %d MB for 8", many>>20, few>>20)
	}
}

// peakHeap runs fn and returns how much memory it needed at most.
func peakHeap(fn func()) int64 {
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	var peak atomic.Uint64
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			case <-time.After(5 * time.Millisecond):
				var m runtime.MemStats
				runtime.ReadMemStats(&m)
				if last := peak.Load(); m.HeapInuse > last {
					peak.Store(m.HeapInuse)
					if name := os.Getenv("HOLLOW_TEST_HEAP"); name != "" && m.HeapInuse > last+last/10 {
						if f, err := os.Create(name); err == nil {
							_ = pprof.Lookup("heap").WriteTo(f, 0)
							_ = f.Close()
						}
					}
				}
			}
		}
	}()
	fn()
	close(stop)
	<-done
	return int64(peak.Load()) - int64(before.HeapInuse)
}

// HOLLOW_TEST_LISTS="<snapshots> <files> <blobs per file> <bytes per blob>" shows what a gc of such a
// vault needs.
func TestRepackScale(t *testing.T) {
	var snaps, files, blobs, size int
	if _, err := fmt.Sscan(os.Getenv("HOLLOW_TEST_LISTS"), &snaps, &files, &blobs, &size); err != nil {
		t.Skip("set HOLLOW_TEST_LISTS")
	}
	v := newListVault(t, 0, files, blobs, false)
	v.size = func() int { return size }
	v.fill()
	start := time.Now().Add(-100 * 24 * time.Hour)
	for i := range snaps {
		v.overwrite(0.01, 20)
		v.snapshot(start.Add(time.Duration(i)*time.Hour), pageLists)
	}
	v.files = nil
	for _, dry := range []bool{true, false} {
		m := newTestPeer(t, v.cloud, [32]byte{1}, "gc", nil, nil)
		var none time.Duration
		var rep *GCReport
		var err error
		began := time.Now()
		peak := peakHeap(func() {
			rep, err = m.RunGCWithOptions(t.Context(), GCOptions{DryRun: dry, AllowRepack: true, MinLiveRatio: 0.95, MinPackSize: 1 << 10, TargetPackSize: int64(500 * size), GracePeriod: &none, Permanent: true})
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("dry run %v: %v, at most %d MB; %+v", dry, time.Since(began).Round(time.Millisecond), peak>>20, *rep)
	}
}
