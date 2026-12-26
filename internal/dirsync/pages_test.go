package dirsync

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
	hsync "github.com/wspl/hollow/internal/sync"
	"github.com/wspl/hollow/internal/vfs"
)

func init() {
	pageRowsRead, pageRowsWrite = 3, 2 // no file in a test is large enough for 1024
	minEngineSave = 20_000
	notCovered = func(relPath string) { panic("stored only a part of " + relPath) }
}

func newPagesBackup(t *testing.T) (*backupTest, *faultyCloud) {
	t.Helper()
	cloud := newFaultyCloud(t)
	b := &backupTest{cfg: DefaultConfig(t.TempDir(), [32]byte{1}), cloud: cloud, src: t.TempDir()}
	b.cfg.TargetPackSize = 512 << 10
	b.cfg.PackGrace = 0
	b.fc = FolderConfig{ID: "b", LocalDir: b.src, RemotePrefix: "/b", Mode: ModeBackup, BackupPolicy: PolicyMirror, SnapshotOnly: true}
	return b, cloud
}

// tryRun is run for passes that may fail.
func (b *backupTest) tryRun(t *testing.T) (*FolderReport, error) {
	t.Helper()
	m, err := NewManager(b.cfg, b.cloud, []FolderConfig{b.fc})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	rep, err := m.SyncOnce(context.Background(), SyncOptions{})
	if err != nil {
		return nil, err
	}
	return &rep.Folders[0], nil
}

func randomBytes(r *rand.Rand, n int) []byte {
	b := make([]byte, n)
	r.Read(b)
	return b
}

// writeSparse replaces the content of a file. Pages that are zero become holes.
func writeSparse(t *testing.T, path string, data []byte) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	for off := 0; off < len(data); off += pageSize {
		if page := data[off:min(off+pageSize, len(data))]; !isAllZero(page) {
			if _, err := f.WriteAt(page, int64(off)); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := f.Truncate(int64(len(data))); err != nil {
		t.Fatal(err)
	}
}

// changingFiles are large files that change in all the ways programs change them.
type changingFiles struct {
	r     *rand.Rand
	dir   string
	files map[string][]byte
	old   [][]byte
	n     int
}

func (c *changingFiles) set(t *testing.T, name string, data []byte) {
	path := filepath.Join(c.dir, name)
	if c.r.Intn(4) == 0 { // like a program that writes a new file and renames it
		writeSparse(t, path+".tmp", data)
		if err := os.Rename(path+".tmp", path); err != nil {
			t.Fatal(err)
		}
	} else {
		writeSparse(t, path, data)
	}
	c.files[name] = data
}

func (c *changingFiles) step(t *testing.T) string {
	r := c.r
	names := slices.Sorted(maps.Keys(c.files))
	if len(names) < 2 || len(names) < 6 && r.Intn(8) == 0 {
		c.n++
		name := fmt.Sprintf("f%d", c.n)
		c.set(t, name, randomBytes(r, r.Intn(2<<20)))
		return "create " + name
	}
	name := names[r.Intn(len(names))]
	data := slices.Clone(c.files[name])
	size := len(data)
	at := func() int { return r.Intn(size + 1) }
	what := ""
	switch k := r.Intn(16); {
	case k < 5:
		what = "scattered writes"
		for range 1 + r.Intn(40) {
			copy(data[at():], randomBytes(r, 1+r.Intn(6000)))
		}
	case k == 5:
		what = "large write"
		copy(data[at():], randomBytes(r, r.Intn(1<<20)))
	case k == 6:
		what = "append"
		data = append(data, randomBytes(r, r.Intn(700<<10))...)
	case k == 7:
		what = "truncate"
		data = data[:at()]
	case k == 8:
		what = "insert"
		data = slices.Insert(data, at(), randomBytes(r, 1+r.Intn(9000))...)
	case k == 9:
		what = "zero"
		from := at()
		clear(data[from:min(size, from+r.Intn(900<<10))])
	case k == 10:
		what = "grow with zeros"
		data = append(data, make([]byte, r.Intn(900<<10))...)
	case k == 11:
		what = "touch"
	case k == 12 && len(c.old) > 0:
		what = "earlier content"
		data = c.old[r.Intn(len(c.old))]
	case k == 13:
		other := names[r.Intn(len(names))]
		if other == name {
			return "nothing"
		}
		a, b := filepath.Join(c.dir, name), filepath.Join(c.dir, other)
		for _, mv := range [][2]string{{a, a + ".x"}, {b, a}, {a + ".x", b}} {
			if err := os.Rename(mv[0], mv[1]); err != nil {
				t.Fatal(err)
			}
		}
		c.files[name], c.files[other] = c.files[other], c.files[name]
		return "swap " + name + " and " + other
	case k == 14:
		c.n++
		to := fmt.Sprintf("r%d", c.n)
		if err := os.Rename(filepath.Join(c.dir, name), filepath.Join(c.dir, to)); err != nil {
			t.Fatal(err)
		}
		delete(c.files, name)
		c.files[to] = data
		if r.Intn(2) == 0 { // and changed before the next backup
			copy(data[at():], randomBytes(r, 5000))
			writeSparse(t, filepath.Join(c.dir, to), data)
		}
		return "rename " + name + " to " + to
	case k == 15:
		if r.Intn(2) == 0 {
			_ = os.Remove(filepath.Join(c.dir, name))
			delete(c.files, name)
			return "delete " + name
		}
		c.n++
		name = fmt.Sprintf("c%d", c.n)
		what = "copy"
	}
	c.old = append(c.old, data)
	c.set(t, name, data)
	return what + " " + name
}

// checkState verifies that the stored page hashes and extents of all files belong together.
func checkState(t *testing.T, b *backupTest) {
	t.Helper()
	st, err := openStateDB(filepath.Join(b.cfg.DataDir, "dirsync", "dirsync.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	rows, err := st.db.Query(`SELECT rel_path, size, content_hash, extents_json FROM snapshot_entries WHERE folder_id = ? ORDER BY rel_path`, b.fc.ID)
	if err != nil {
		t.Fatal(err)
	}
	var entries []snapEntryRow
	for rows.Next() {
		var e snapEntryRow
		if err := rows.Scan(&e.RelPath, &e.Size, &e.ContentHash, &e.ExtentsJSON); err != nil {
			t.Fatal(err)
		}
		entries = append(entries, e)
	}
	_ = rows.Close()
	paged := 0
	for _, e := range entries {
		var seg []pageRow
		p := &pageStore{st: st, folderID: b.fc.ID}
		for from := int64(0); ; from = seg[len(seg)-1].seg + 1 {
			next, err := p.rows(b.fc.ID, e.RelPath, from)
			if err != nil {
				t.Fatal(err)
			}
			if len(next) == 0 {
				break
			}
			seg = append(seg, next...)
		}
		if !isPaged(e.ContentHash) {
			if len(seg) > 0 {
				t.Fatalf("%s is not paged, but has %d segments", e.RelPath, len(seg))
			}
			continue
		}
		paged += len(seg)
		sum := newPageSum(e.Size)
		for _, s := range seg {
			sum.add(s.seg, s.hashes)
		}
		if sum.String() != e.ContentHash {
			t.Fatalf("%s: stored hashes do not fit its checksum", e.RelPath)
		}
		exts, lens, err := hsync.DecodeExtents([]byte(e.ExtentsJSON))
		if err != nil || newPageBase(exts, lens, e.Size, "", nil) == nil {
			t.Fatalf("%s: extents make no sense: %v", e.RelPath, err)
		}
	}
	var total int
	if err := st.db.QueryRow(`SELECT count(*) FROM snapshot_pages WHERE folder_id = ?`, b.fc.ID).Scan(&total); err != nil || total != paged {
		t.Fatalf("%d segments are stored, %d belong to files: %v", total, paged, err)
	}
}

func checkFiles(t *testing.T, how, dir string, want map[string][]byte) {
	t.Helper()
	ents, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(ents) != len(want) {
		t.Fatalf("%s: %d files, want %d", how, len(ents), len(want))
	}
	for name, data := range want {
		got, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		sameBytes(t, how+": "+name, got, data)
	}
}

func sameBytes(t *testing.T, what string, got, want []byte) {
	t.Helper()
	if bytes.Equal(got, want) {
		return
	}
	n := 0
	for n < len(got) && n < len(want) && got[n] == want[n] {
		n++
	}
	t.Fatalf("%s: %d bytes, want %d, differ from %d on", what, len(got), len(want), n)
}

func newBlankFS(t *testing.T, b *backupTest, backend store.Backend) (*vfs.FS, *meta.Store) {
	t.Helper()
	dir := t.TempDir()
	m, err := meta.Open(filepath.Join(dir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	c, err := cache.New(filepath.Join(dir, "staging"), filepath.Join(dir, "cache"), 8<<20)
	if err != nil {
		t.Fatal(err)
	}
	f := vfs.New(vfs.Config{SyncEnabled: false}, pack.DefaultConfig(), b.cfg.MasterKey, m, c, backend)
	f.Start(context.Background())
	t.Cleanup(func() { f.Stop(); _ = m.Close() })
	return f, m
}

// readMounted reads a file from start to end and then at random places.
func readMounted(t *testing.T, r *rand.Rand, f *vfs.FS, path string, want []byte) {
	t.Helper()
	nd, err := f.LookupPath(path)
	if err != nil {
		t.Fatalf("%s: %v", path, err)
	}
	if nd.Size != int64(len(want)) {
		t.Fatalf("%s: %d bytes, want %d", path, nd.Size, len(want))
	}
	read := func(off, n int) int {
		buf := randomBytes(r, n)
		k, err := f.ReadAt(context.Background(), nd.Ino, buf, int64(off))
		if err != nil && err != io.EOF {
			t.Fatalf("%s at %d: %v", path, off, err)
		}
		sameBytes(t, fmt.Sprintf("%s from %d on", path, off), buf[:k], want[off:min(off+n, len(want))])
		return k
	}
	for off := 0; off < len(want); {
		off += read(off, 1+r.Intn(200<<10))
	}
	for range 30 {
		if len(want) > 0 {
			read(r.Intn(len(want)), 1+r.Intn(20000))
		}
	}
}

// A file with a large hole, in which everything before and after the hole changes. Both parts were once
// stored as if they were next to each other, and the end of the file was in no backup.
func TestPagesOnBothSidesOfAHole(t *testing.T) {
	b, _ := newPagesBackup(t)
	r := rand.New(rand.NewSource(1))
	const hole = 32 << 20 // some systems do not tell about smaller ones
	path := filepath.Join(b.src, "image")
	for round, sizes := range [][2]int{{1 << 20, 1 << 20}, {1 << 20, 1 << 20}, {700_000, 900_001}, {segmentSize + 5000, 3 * segmentSize}} {
		data := slices.Concat(randomBytes(r, sizes[0]), make([]byte, hole), randomBytes(r, sizes[1]))
		writeSparse(t, path, data)
		f, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		spans := dataSpans(f, int64(len(data)))
		_ = f.Close()
		if len(spans) < 2 {
			t.Skip("no holes on this file system")
		}
		rep := b.run(t)
		checkFiles(t, fmt.Sprint("round ", round), b.restore(t, rep.SnapshotID), map[string][]byte{"image": data})
	}
}

// What v0.5.4 has stored in this way is recognized as soon as the file changes again.
func TestPagesHealFilesWithHoles(t *testing.T) {
	b, _ := newPagesBackup(t)
	r := rand.New(rand.NewSource(1))
	const hole = 2 << 20
	path := filepath.Join(b.src, "image")
	data := slices.Concat(randomBytes(r, 1<<20), make([]byte, hole), randomBytes(r, 3<<20))
	writeSparse(t, path, data)
	b.run(t)
	data[5]++
	writeSparse(t, path, data)
	b.run(t)

	st, err := openStateDB(filepath.Join(b.cfg.DataDir, "dirsync", "dirsync.db"))
	if err != nil {
		t.Fatal(err)
	}
	var raw string
	if err := st.db.QueryRow(`SELECT extents_json FROM snapshot_entries WHERE rel_path = 'image'`).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	exts, lens, err := hsync.DecodeExtents([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	for i := range exts {
		if exts[i].FileOffset >= hole {
			exts[i].FileOffset -= hole
		}
	}
	if raw, err = encodeExtents(exts, lens); err != nil {
		t.Fatal(err)
	}
	if _, err := st.db.Exec(`UPDATE snapshot_entries SET extents_json = ? WHERE rel_path = 'image'`, raw); err != nil {
		t.Fatal(err)
	}
	_ = st.Close()

	before := damagedStates.Load()
	data[len(data)-1]++
	writeSparse(t, path, data)
	rep := b.run(t)
	checkFiles(t, "healed", b.restore(t, rep.SnapshotID), map[string][]byte{"image": data})
	if damagedStates.Load() == before {
		t.Error("the damage was not noticed")
	}
}

func TestCoveredFindsWhatIsMissing(t *testing.T) {
	ext := func(off, n int64) hsync.ExtentRef { return hsync.ExtentRef{FileOffset: off, Length: n} }
	data := []dataSpan{{0, 8192}, {40960, 8192}} // the last page is not full
	const size = 40960 + 5000
	for _, tc := range []struct {
		exts  []hsync.ExtentRef
		zeros []dataSpan
		want  bool
	}{
		{[]hsync.ExtentRef{ext(0, 8192), ext(40960, 5000)}, nil, true},
		{[]hsync.ExtentRef{ext(0, size)}, nil, true},
		{[]hsync.ExtentRef{ext(0, 100), ext(100, 8092), ext(20000, 20960), ext(40960, 5000)}, nil, true},
		{[]hsync.ExtentRef{ext(0, 8192)}, nil, false},
		{[]hsync.ExtentRef{ext(0, 8192), ext(40960, 4096)}, nil, false},
		{[]hsync.ExtentRef{ext(0, 8192), ext(40960, 4096)}, []dataSpan{{45056, 904}}, true},
		{[]hsync.ExtentRef{ext(0, 8192), ext(40960, 4096)}, []dataSpan{{45057, 903}}, false},
		{[]hsync.ExtentRef{ext(0, 4096), ext(4097, 4095), ext(40960, 5000)}, nil, false},
		{[]hsync.ExtentRef{ext(0, 8192), ext(8000, 200), ext(40960, 5000)}, nil, false},
		{[]hsync.ExtentRef{ext(0, 8192), ext(40960, 5000)}, []dataSpan{{45000, 960}}, false},
		{nil, nil, false},
	} {
		if got := covered(data, tc.exts, tc.zeros, size); got != tc.want {
			t.Errorf("%v, %v: %v", tc.exts, tc.zeros, got)
		}
	}
	if !covered(nil, nil, nil, size) {
		t.Error("an empty file needs nothing")
	}
}

// Whatever happens to the files, to the connection, and to old snapshots: every snapshot that is
// left gives back exactly what was there.
func TestPagesRandomChanges(t *testing.T) {
	seeds := 24
	if testing.Short() {
		seeds = 4
	}
	if n, err := strconv.Atoi(os.Getenv("HOLLOW_TEST_SEEDS")); err == nil {
		seeds = n
	}
	first, _ := strconv.Atoi(os.Getenv("HOLLOW_TEST_FIRST_SEED")) // to run many of them in parts
	before := damagedStates.Load()
	t.Cleanup(func() { // after all seeds
		if n := damagedStates.Load() - before; n > 0 {
			t.Errorf("%d sound states were taken for damaged", n)
		}
	})
	for seed := first; seed < first+seeds; seed++ {
		t.Run(strconv.Itoa(seed), func(t *testing.T) {
			t.Parallel()
			r := rand.New(rand.NewSource(int64(seed)))
			b, cloud := newPagesBackup(t)
			if seed%3 == 0 {
				b.cfg.ChunkSize = 64 << 10
			}
			if seed%2 == 0 {
				b.cfg.maxSmallRanges = 1
			}
			c := &changingFiles{r: r, dir: b.src, files: map[string][]byte{}}
			want := map[string]map[string][]byte{}
			var order, log []string
			defer func() {
				if t.Failed() {
					t.Logf("history: %q", log)
				}
			}()
			published := func(id string) {
				if id != "" {
					want[id] = maps.Clone(c.files)
					order = append(order, id)
				}
			}
			for round := range 12 {
				for range 1 + r.Intn(4) {
					log = append(log, c.step(t))
				}
				if r.Intn(4) == 0 { // the connection breaks
					var left atomic.Int64
					left.Store(int64(r.Intn(4)))
					cloud.beforePut(func(int64) error {
						if left.Add(-1) < 0 {
							return errOffline
						}
						return nil
					})
					rep, err := b.tryRun(t)
					if err != nil && !errors.Is(err, errOffline) {
						t.Fatal(err)
					}
					cloud.beforePut(nil)
					if err == nil {
						published(rep.SnapshotID)
					}
					log = append(log, fmt.Sprintf("backup with a fault: %v", err))
					if r.Intn(2) == 0 {
						log = append(log, c.step(t))
					}
				}
				rep := b.run(t)
				if len(rep.Missed) > 0 {
					t.Fatalf("missed %+v", rep.Missed)
				}
				log = append(log, "backup "+rep.SnapshotID)
				checkState(t, b)
				published(rep.SnapshotID)
				if len(order) == 0 || !maps.EqualFunc(want[order[len(order)-1]], c.files, bytes.Equal) {
					t.Fatalf("round %d: no snapshot of changes", round)
				}
				if r.Intn(4) == 0 && len(order) > 1 {
					m, err := NewManager(b.cfg, b.cloud, []FolderConfig{b.fc})
					if err != nil {
						t.Fatal(err)
					}
					for len(order) > 1 && r.Intn(3) > 0 {
						i := r.Intn(len(order) - 1)
						if err := m.DeleteBackupSnapshot(context.Background(), order[i]); err != nil {
							t.Fatal(err)
						}
						delete(want, order[i])
						order = slices.Delete(order, i, i+1)
					}
					_, err = m.RunGCWithOptions(context.Background(), GCOptions{AllowRepack: r.Intn(2) == 0, MinLiveRatio: 0.6, MinPackSize: 256 << 10})
					_ = m.Close()
					if err != nil {
						t.Fatal(err)
					}
					log = append(log, "garbage collection")
				}
			}
			mounted, _ := newBlankFS(t, b, cloud.LocalDir)
			for _, id := range order {
				checkFiles(t, "restored "+id, b.restore(t, id), want[id])
				for name, data := range want[id] {
					readMounted(t, r, mounted, "/.backups/"+id+"/"+name, data)
				}
			}
			last := order[len(order)-1]
			drive, m := newBlankFS(t, b, cloud.LocalDir)
			if _, err := vfs.ImportBackupSnapshot(context.Background(), b.cfg.MasterKey, cloud.LocalDir, m, vfs.ImportBackupOptions{SnapshotID: last}); err != nil {
				t.Fatal(err)
			}
			for name, data := range want[last] {
				readMounted(t, r, drive, "/"+name, data)
				if len(data) == 0 {
					continue
				}
				nd, err := drive.LookupPath("/" + name)
				if err != nil {
					t.Fatal(err)
				}
				data = slices.Clone(data)
				off := r.Intn(len(data))
				data[off]++
				if _, err := drive.WriteAt(context.Background(), nd.Ino, data[off:off+1], int64(off)); err != nil {
					t.Fatal(err)
				}
				readMounted(t, r, drive, "/"+name, data)
			}
		})
	}
}

// A backup uploads what has changed, not the chunks around it, and old blobs do not pile up.
func TestPagesUploadOnlyChanges(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	b, _ := newPagesBackup(t)
	path := filepath.Join(b.src, "disk.img")
	data := randomBytes(r, 24<<20)
	writeSparse(t, path, data)
	b.run(t)
	change := func(pages int) {
		f, err := os.OpenFile(path, os.O_WRONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		for range pages {
			off := r.Intn(len(data)/pageSize) * pageSize
			page := randomBytes(r, pageSize)
			copy(data[off:], page)
			if _, err := f.WriteAt(page, int64(off)); err != nil {
				t.Fatal(err)
			}
		}
	}
	change(60)
	if rep := b.run(t); rep.UploadedBytes < 60*cdcMinChunk {
		t.Fatalf("the first change uploaded %d bytes: page hashes should not be kept for files that never change", rep.UploadedBytes)
	}
	var total int64
	const pages = 60
	rounds := 40
	if testing.Short() {
		rounds = 12
	}
	var last string
	for range rounds {
		change(pages)
		rep := b.run(t)
		total += rep.UploadedBytes
		last = rep.SnapshotID
	}
	t.Logf("%d bytes uploaded for %d bytes of changes", total, rounds*pages*pageSize)
	if total > int64(rounds)*pages*pageSize*13/10 {
		t.Fatalf("%d bytes uploaded for %d bytes of changes", total, rounds*pages*pageSize)
	}
	m, err := NewManager(b.cfg, b.cloud, []FolderConfig{b.fc})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	dir := t.TempDir()
	rep, err := m.RestoreBackupSnapshot(context.Background(), last, dir)
	if err != nil {
		t.Fatal(err)
	}
	checkFiles(t, "restored", dir, map[string][]byte{"disk.img": data})
	t.Logf("%d bytes downloaded for %d", rep.DownloadedBytes, len(data))
	if rep.DownloadedBytes > int64(len(data))*3/2 {
		t.Fatalf("%d bytes downloaded for a file of %d", rep.DownloadedBytes, len(data))
	}
}

// smallRangesOf returns how many small ranges of packs the only file of a backup is in, and how much
// of it is there.
func smallRangesOf(t *testing.T, b *backupTest) (n int, size int64) {
	t.Helper()
	st, err := openStateDB(filepath.Join(b.cfg.DataDir, "dirsync", "dirsync.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	var extents string
	if err := st.db.QueryRow(`SELECT extents_json FROM snapshot_entries WHERE kind = 1`).Scan(&extents); err != nil {
		t.Fatal(err)
	}
	exts, err := decodeExtents(extents)
	if err != nil {
		t.Fatal(err)
	}
	var blobs []hsync.BlobRecord
	seen := map[string]bool{}
	for _, ex := range exts {
		if seen[ex.BlobHash] {
			continue
		}
		seen[ex.BlobHash] = true
		var br hsync.BlobRecord
		if err := st.db.QueryRow(`SELECT remote_id, pack_offset, enc_len FROM snapshot_blobs WHERE hash = ?`, ex.BlobHash).Scan(&br.RemoteID, &br.PackOffset, &br.EncLen); err != nil {
			t.Fatal(err)
		}
		blobs = append(blobs, br)
	}
	for _, sp := range mergeSpans(blobs) {
		if sp.end-sp.start < smallRange {
			n++
			size += sp.end - sp.start
		}
	}
	return n, size
}

// The more often a file is backed up, the more packs its parts are in. They are brought together
// little by little, and what older snapshots need stays.
func TestScatteredFilesAreRepacked(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	b, cloud := newPagesBackup(t)
	b.cfg.TargetPackSize = 8 << 20
	b.cfg.maxSmallRanges = 1 << 40
	path := filepath.Join(b.src, "db")
	data := randomBytes(r, 32<<20)
	writeSparse(t, path, data)
	b.run(t)
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	const pages = 20
	round := func() *FolderReport {
		for range pages {
			page, off := randomBytes(r, pageSize), r.Intn(len(data)/pageSize)*pageSize
			copy(data[off:], page)
			if _, err := f.WriteAt(page, int64(off)); err != nil {
				t.Fatal(err)
			}
		}
		return b.run(t)
	}
	want := map[string][]byte{}
	backup := func() *FolderReport {
		rep := round()
		if len(want) < 5 && r.Intn(8) == 0 {
			want[rep.SnapshotID] = slices.Clone(data)
		}
		return rep
	}
	rounds := 90
	for range rounds {
		if rep := backup(); rep.RepackedBytes != 0 {
			t.Fatalf("%d bytes uploaded again", rep.RepackedBytes)
		}
	}
	before, size := smallRangesOf(t, b)
	if before < 60 {
		t.Fatalf("the file is only in %d small ranges", before)
	}

	const limit = 8 + 32>>3 // one more for every 8 MiB of the file
	b.cfg.maxSmallRanges = 8
	var again, most int64
	n := 0
	for ; n < 40; n++ {
		rep := backup()
		again += rep.RepackedBytes
		most = max(most, rep.RepackedBytes)
		if rep.UploadedBytes > rep.RepackedBytes+pages*pageSize*5/4 {
			t.Fatalf("%d bytes uploaded for %d bytes of changes and %d that were uploaded again", rep.UploadedBytes, pages*pageSize, rep.RepackedBytes)
		}
		if left, _ := smallRangesOf(t, b); left <= limit {
			break
		}
	}
	after, _ := smallRangesOf(t, b)
	t.Logf("%d small ranges with %d bytes became %d in %d backups that uploaded %d bytes again, at most %d at once", before, size, after, n+1, again, most)
	if after > limit || again > size+size/4 || most > int64(len(data))/repackShare+smallRange {
		t.Fatal("too many ranges, or too much uploaded")
	}

	// From now on, no backup uploads much more than what has changed.
	again = 0
	for range rounds / 2 {
		again += backup().RepackedBytes
		if left, _ := smallRangesOf(t, b); left > limit+1 {
			t.Fatalf("%d small ranges", left)
		}
	}
	t.Logf("then %d bytes for %d bytes of changes", again, rounds/2*pages*pageSize)
	if again > int64(rounds/2*pages*pageSize)*3 {
		t.Fatalf("%d bytes uploaded again for %d bytes of changes", again, rounds/2*pages*pageSize)
	}

	m, err := NewManager(b.cfg, b.cloud, []FolderConfig{b.fc})
	if err != nil {
		t.Fatal(err)
	}
	_, err = m.RunGCWithOptions(context.Background(), GCOptions{})
	_ = m.Close()
	if err != nil {
		t.Fatal(err)
	}
	last := round().SnapshotID
	want[last] = data
	for id, data := range want {
		cloud.packGets.Store(0)
		checkFiles(t, "restored", b.restore(t, id), map[string][]byte{"db": data})
		if gets := cloud.packGets.Load(); id == last && gets > 2*limit+10 {
			t.Errorf("%d requests to restore the last snapshot", gets)
		}
	}
}

// Pages that are put together again can be the very ones that were a blob before. They still move.
func TestRepackedBlobsAreNew(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	b, _ := newPagesBackup(t)
	b.cfg.TargetPackSize = 8 << 20
	b.cfg.maxSmallRanges = 1 << 40
	path := filepath.Join(b.src, "db")
	data := randomBytes(r, 16<<20)
	writeSparse(t, path, data)
	b.run(t)
	write := func(off, n int) string {
		f, err := os.OpenFile(path, os.O_WRONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		copy(data[off:], randomBytes(r, n))
		if _, err := f.WriteAt(data[off:off+n], int64(off)); err != nil {
			t.Fatal(err)
		}
		return b.run(t).SnapshotID
	}
	end := len(data) - pageSize // behind all others, so that they start a blob again
	write(end, pageSize)
	for i := range 20 { // half of one segment and half of the next make a whole blob
		write((2*i+1)*segmentSize+segmentSize/2, segmentSize)
	}
	before, _ := smallRangesOf(t, b)
	b.cfg.maxSmallRanges = 2
	var last string
	for range 12 {
		last = write(end, pageSize)
	}
	after, _ := smallRangesOf(t, b)
	t.Logf("%d small ranges became %d", before, after)
	if before < 20 || after > 4 {
		t.Errorf("%d small ranges became %d", before, after)
	}
	checkFiles(t, "restored", b.restore(t, last), map[string][]byte{"db": data})
}

// roundTrips counts how often a reader of a slow cloud waited: requests under way together count once.
type roundTrips struct {
	*store.LocalDir
	mu                            sync.Mutex
	active, rounds, requests, got int64
}

func (s *roundTrips) GetRange(ctx context.Context, id string, off, n int64) ([]byte, error) {
	s.mu.Lock()
	if s.active == 0 {
		s.rounds++
	}
	s.active++
	s.requests++
	s.mu.Unlock()
	time.Sleep(20 * time.Millisecond)
	data, err := s.LocalDir.GetRange(ctx, id, off, n)
	s.mu.Lock()
	s.active--
	s.got += int64(len(data))
	s.mu.Unlock()
	return data, err
}

// Neighbouring pages that changed in different backups are in different packs. Reading such a file
// from the mount fetches them together, and each of them once.
func TestStreamOfPagesFromManyPacks(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	b, cloud := newPagesBackup(t)
	b.cfg.TargetPackSize = 32 << 20
	path := filepath.Join(b.src, "db")
	data := randomBytes(r, 16<<20)
	writeSparse(t, path, data)
	b.run(t)
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var last string
	for range 60 {
		for range 100 { // all of them in 4 MiB
			off := (1024 + r.Intn(1024)) * pageSize
			page := randomBytes(r, pageSize)
			copy(data[off:], page)
			if _, err := f.WriteAt(page, int64(off)); err != nil {
				t.Fatal(err)
			}
		}
		last = b.run(t).SnapshotID
	}

	open := func() (*vfs.FS, int64, *roundTrips) {
		slow := &roundTrips{LocalDir: cloud.LocalDir}
		v, _ := newBlankFS(t, b, slow)
		nd, err := v.LookupPath("/.backups/" + last + "/db")
		if err != nil {
			t.Fatal(err)
		}
		slow.mu.Lock()
		defer slow.mu.Unlock()
		slow.rounds, slow.requests, slow.got = 0, 0, 0
		return v, nd.Ino, slow
	}

	v, ino, slow := open()
	buf := make([]byte, 1<<20)
	if _, err := v.ReadAt(context.Background(), ino, buf, 5<<20); err != nil {
		t.Fatal(err)
	}
	sameBytes(t, "one large read", buf, data[5<<20:6<<20])
	v.WaitPrefetch()
	slow.mu.Lock()
	t.Logf("one large read: %d requests in %d rounds", slow.requests, slow.rounds)
	if slow.rounds > 6 { // 40 without fetching together
		t.Errorf("one large read waited %d times for %d requests", slow.rounds, slow.requests)
	}
	slow.mu.Unlock()

	v, ino, slow = open()
	var rounds, requests int64
	buf = buf[:128<<10]
	for off := 0; off < len(data); off += len(buf) {
		if off == 4<<20 || off == 8<<20 {
			slow.mu.Lock()
			rounds, requests = slow.rounds-rounds, slow.requests-requests
			slow.mu.Unlock()
		}
		if _, err := v.ReadAt(context.Background(), ino, buf, int64(off)); err != nil && err != io.EOF {
			t.Fatal(err)
		}
		sameBytes(t, fmt.Sprintf("from %d on", off), buf, data[off:off+len(buf)])
	}
	v.WaitPrefetch()
	slow.mu.Lock()
	defer slow.mu.Unlock()
	t.Logf("%d requests in %d rounds, of these %d in %d for the changed part; %d bytes for %d",
		slow.requests, slow.rounds, requests, rounds, slow.got, len(data))
	if rounds > 12 { // 38 without fetching together and ahead
		t.Errorf("waited %d times for %d requests", rounds, requests)
	}
	if slow.got > int64(len(data))*11/8 { // 1.24 without anything twice
		t.Errorf("%d bytes downloaded for a file of %d", slow.got, len(data))
	}
}

// A file that grows by a little at a time does not end up in countless tiny blobs.
func TestPagesOfGrowingFile(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	b, cloud := newPagesBackup(t)
	path := filepath.Join(b.src, "log")
	data := randomBytes(r, 1<<20)
	writeSparse(t, path, data)
	b.run(t)
	var total int64
	var last string
	const rounds = 100
	for range rounds {
		data = append(data, randomBytes(r, 3000)...)
		writeSparse(t, path, data)
		rep := b.run(t)
		total += rep.UploadedBytes
		last = rep.SnapshotID
	}
	st, err := hsync.NewBackendObjectStore(cloud.LocalDir)
	if err != nil {
		t.Fatal(err)
	}
	snap, _, err := hsync.GetBackupSnapshot(context.Background(), st, b.cfg.MasterKey, last)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%d bytes uploaded for %d; %d blobs", total, rounds*3000, len(snap.Blobs))
	if len(snap.Blobs) > 40 || total > rounds*3000*5 {
		t.Fatalf("%d bytes uploaded for %d; %d blobs", total, rounds*3000, len(snap.Blobs))
	}
	checkFiles(t, "restored", b.restore(t, last), map[string][]byte{"log": data})
}

// Another file may take the path of a large one before the scan comes to where that is now.
func TestPagesOfRotatedFiles(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	const large, logs = 3 << 20, 6 // the order in which a scan finds them is that of the file system
	for _, size := range []int{1000, 700_000} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			b, _ := newPagesBackup(t)
			at := func(name string) string { return filepath.Join(b.src, name) }
			files := make(map[string][]byte)
			change := func() {
				for i := range logs {
					name := fmt.Sprintf("log%d", i)
					if n := large - len(files[name]); n > 0 {
						files[name] = append(files[name], randomBytes(r, n)...)
					}
					for range 100 { // so that the chunks of the first backup are of no use
						copy(files[name][r.Intn(large):], randomBytes(r, 100))
					}
					writeSparse(t, at(name), files[name])
				}
			}
			backup := func(what string, limit int64) {
				before := damagedStates.Load()
				rep := b.run(t)
				if rep.UploadedBytes > limit {
					t.Errorf("%s: %d bytes uploaded, want at most %d", what, rep.UploadedBytes, limit)
				}
				if damagedStates.Load() != before {
					t.Errorf("%s: a sound state was taken for damaged", what)
				}
				checkState(t, b)
				checkFiles(t, what, b.restore(t, rep.SnapshotID), files)
			}
			for round := range 3 {
				for range 3 {
					change()
					b.run(t)
				}
				for i := range logs {
					name := fmt.Sprintf("log%d", i)
					to := fmt.Sprintf("log%d.%d", i, round)
					if err := os.Rename(at(name), at(to)); err != nil {
						t.Fatal(err)
					}
					files[to] = files[name]
					files[name] = randomBytes(r, size)
					writeSparse(t, at(name), files[name])
				}
				backup("rotated", int64(logs*size*11/10+500_000))
				change()
				b.run(t)
				for i := range logs / 2 {
					a, b := fmt.Sprintf("log%d", i), fmt.Sprintf("log%d", logs-1-i)
					for _, mv := range [][2]string{{a, "x"}, {b, a}, {"x", b}} {
						if err := os.Rename(at(mv[0]), at(mv[1])); err != nil {
							t.Fatal(err)
						}
					}
					files[a], files[b] = files[b], files[a]
				}
				backup("swapped", 500_000)
			}
		})
	}
}

// If what is stored about a file does not fit together, it is read as if it were new.
func TestPagesDamagedState(t *testing.T) {
	for what, q := range map[string]string{
		"rows lost":      `DELETE FROM snapshot_pages WHERE seg % 3 = 1`,
		"all rows lost":  `DELETE FROM snapshot_pages`,
		"last row lost":  `DELETE FROM snapshot_pages WHERE seg = (SELECT max(seg) FROM snapshot_pages)`,
		"hashes changed": `UPDATE snapshot_pages SET hashes = randomblob(length(hashes)) WHERE seg = 2`,
		"hashes swapped": `UPDATE snapshot_pages SET hashes = (SELECT hashes FROM snapshot_pages p WHERE p.seg = 5) WHERE seg = 4`,
		"extra row":      `INSERT INTO snapshot_pages SELECT folder_id, rel_path, 9999, hashes FROM snapshot_pages WHERE seg = 1`,
		"extents gone":   `UPDATE snapshot_entries SET extents_json = ''`,
		"extents broken": `UPDATE snapshot_entries SET extents_json = substr(extents_json, 1, length(extents_json) / 2)`,
		"blobs gone":     `DELETE FROM snapshot_blobs WHERE hash IN (SELECT hash FROM snapshot_blobs ORDER BY hash LIMIT 20)`,
	} {
		t.Run(what, func(t *testing.T) {
			r := rand.New(rand.NewSource(1))
			b, _ := newPagesBackup(t)
			data := randomBytes(r, 5<<20)
			for range 3 {
				copy(data[r.Intn(len(data)):], randomBytes(r, 9000))
				writeSparse(t, filepath.Join(b.src, "f"), data)
				b.run(t)
			}
			st, err := openStateDB(filepath.Join(b.cfg.DataDir, "dirsync", "dirsync.db"))
			if err != nil {
				t.Fatal(err)
			}
			res, err := st.db.Exec(q)
			if err != nil {
				t.Fatal(err)
			}
			if n, _ := res.RowsAffected(); n == 0 {
				t.Fatal("nothing damaged")
			}
			_ = st.Close()
			copy(data[1<<20:], randomBytes(r, 3000))
			writeSparse(t, filepath.Join(b.src, "f"), data)
			rep := b.run(t)
			checkFiles(t, "restored", b.restore(t, rep.SnapshotID), map[string][]byte{"f": data})
			checkState(t, b)
			copy(data[2<<20:], randomBytes(r, 3000))
			writeSparse(t, filepath.Join(b.src, "f"), data)
			if rep = b.run(t); rep.UploadedBytes > 64<<10 {
				t.Fatalf("%d bytes uploaded for a small change afterwards", rep.UploadedBytes)
			}
			checkFiles(t, "restored", b.restore(t, rep.SnapshotID), map[string][]byte{"f": data})
		})
	}
}

// The dangerous kind of damage: hashes that say a page has not changed when the extents have an
// older version of it.
func TestPagesNewerThanExtents(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	b, _ := newPagesBackup(t)
	path := filepath.Join(b.src, "f")
	data := randomBytes(r, 3<<20)
	change := func(off int) {
		copy(data[off:], randomBytes(r, 5000))
		writeSparse(t, path, data)
	}
	onState := func(q string, args ...any) {
		t.Helper()
		st, err := openStateDB(filepath.Join(b.cfg.DataDir, "dirsync", "dirsync.db"))
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		if _, err := st.db.Exec(q, args...); err != nil {
			t.Fatal(err)
		}
	}
	change(0)
	b.run(t)
	change(1 << 20)
	b.run(t)
	onState(`CREATE TABLE older AS SELECT * FROM snapshot_entries`)
	change(2 << 20)
	b.run(t)
	onState(`UPDATE snapshot_entries SET (content_hash, extents_json) = (SELECT content_hash, extents_json FROM older o WHERE o.rel_path = snapshot_entries.rel_path)`)
	change(100)
	checkFiles(t, "restored", b.restore(t, b.run(t).SnapshotID), map[string][]byte{"f": data})
	checkState(t, b)
}

// Page hashes of a backup that did not finish must not be mixed with those of the next one.
func TestPagesOfFailedBackupAreForgotten(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	b, cloud := newPagesBackup(t)
	path := filepath.Join(b.src, "f")
	v1 := randomBytes(r, 3<<20)
	for range 2 {
		copy(v1[1<<20:], randomBytes(r, 5000))
		writeSparse(t, path, v1)
		b.run(t)
	}
	v2 := slices.Clone(v1)
	copy(v2[2<<20:], randomBytes(r, 5000))
	writeSparse(t, path, v2)
	cloud.beforePut(func(int64) error { return errOffline })
	if _, err := b.tryRun(t); !errors.Is(err, errOffline) {
		t.Fatal(err)
	}
	cloud.beforePut(nil)
	copy(v1, randomBytes(r, 5000)) // and what v2 changed is as before
	writeSparse(t, path, v1)
	checkFiles(t, "restored", b.restore(t, b.run(t).SnapshotID), map[string][]byte{"f": v1})
	checkState(t, b)
}

// A file that was put together wrongly is reported and not restored; the others are.
func TestRestoreChecksWholeFiles(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	b, cloud := newPagesBackup(t)
	files := map[string][]byte{"a": randomBytes(r, 1<<20), "b": randomBytes(r, 1<<20)}
	var id string
	for range 3 {
		for name, data := range files {
			copy(data[r.Intn(len(data)):], randomBytes(r, 9000))
			writeSparse(t, filepath.Join(b.src, name), data)
		}
		id = b.run(t).SnapshotID
	}
	st, err := hsync.NewBackendObjectStore(cloud.LocalDir)
	if err != nil {
		t.Fatal(err)
	}
	snap, _, err := hsync.GetBackupSnapshot(context.Background(), st, b.cfg.MasterKey, id)
	if err != nil {
		t.Fatal(err)
	}
	for i := range snap.Entries {
		if snap.Entries[i].RelPath == "a" {
			exts := snap.Entries[i].Extents
			for j := range exts {
				if exts[j].BlobOffset > 0 { // one page off
					exts[j].BlobOffset -= pageSize
					break
				}
			}
		}
	}
	if _, err := hsync.PutBackupSnapshot(context.Background(), st, b.cfg.MasterKey, snap); err != nil {
		t.Fatal(err)
	}
	m, err := NewManager(b.cfg, b.cloud, []FolderConfig{b.fc})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	dir := t.TempDir()
	rep, err := m.RestoreBackupSnapshot(context.Background(), id, dir)
	if err == nil || rep == nil || rep.RestoredFiles != 1 {
		t.Fatalf("restored %+v: %v", rep, err)
	}
	t.Log(err)
	checkFiles(t, "restored", dir, map[string][]byte{"b": files["b"]})
}

// TestBackupProcess is not a test: TestKilledBackupsLoseNothing runs it in processes of their own.
func TestBackupProcess(t *testing.T) {
	src := os.Getenv("HOLLOW_TEST_BACKUP_SRC")
	if src == "" {
		t.Skip("only runs as a child process")
	}
	l, err := store.NewLocalDir(os.Getenv("HOLLOW_TEST_BACKUP_CLOUD"), 0)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := newPagesBackup(t)
	cloud := &faultyCloud{LocalDir: l}
	b.cloud, b.src, b.fc.LocalDir, b.cfg.DataDir = cloud, src, src, os.Getenv("HOLLOW_TEST_BACKUP_DATA")
	if n, err := strconv.Atoi(os.Getenv("HOLLOW_TEST_BACKUP_PUTS")); err == nil {
		cloud.beforePut(func(int64) error {
			if n--; n < 0 {
				p, _ := os.FindProcess(os.Getpid())
				_ = p.Kill()
				select {}
			}
			return nil
		})
	}
	b.run(t)
}

func TestKilledBackupsLoseNothing(t *testing.T) {
	seeds := 6
	if testing.Short() {
		seeds = 2
	}
	for seed := range seeds {
		t.Run(strconv.Itoa(seed), func(t *testing.T) {
			t.Parallel()
			r := rand.New(rand.NewSource(int64(100 + seed)))
			b, _ := newPagesBackup(t)
			dir := t.TempDir()
			l, err := store.NewLocalDir(dir, 0)
			if err != nil {
				t.Fatal(err)
			}
			b.cloud = l
			c := &changingFiles{r: r, dir: b.src, files: map[string][]byte{}}
			killed := 0
			for range 12 {
				for range 1 + r.Intn(3) {
					c.step(t)
				}
				for range 1 + r.Intn(3) {
					cmd := exec.Command(os.Args[0], "-test.run=^TestBackupProcess$")
					cmd.Env = append(os.Environ(), "HOLLOW_TEST_BACKUP_SRC="+b.src, "HOLLOW_TEST_BACKUP_DATA="+b.cfg.DataDir, "HOLLOW_TEST_BACKUP_CLOUD="+dir)
					byTime := r.Intn(2) == 0
					if !byTime {
						cmd.Env = append(cmd.Env, "HOLLOW_TEST_BACKUP_PUTS="+strconv.Itoa(r.Intn(3)))
					}
					if err := cmd.Start(); err != nil {
						t.Fatal(err)
					}
					if byTime {
						time.AfterFunc(time.Duration(10+r.Intn(60))*time.Millisecond, func() { _ = cmd.Process.Kill() })
					}
					if cmd.Wait() != nil {
						killed++
						if r.Intn(3) == 0 {
							c.step(t)
						}
					}
				}
				rep := b.run(t)
				checkState(t, b)
				id := rep.SnapshotID
				if id == "" { // a killed backup has published it
					m, err := NewManager(b.cfg, b.cloud, []FolderConfig{b.fc})
					if err != nil {
						t.Fatal(err)
					}
					list, err := m.ListBackupSnapshots(context.Background(), "")
					_ = m.Close()
					if err != nil || len(list) == 0 {
						t.Fatalf("no snapshots: %v", err)
					}
					id = list[0].ID
				}
				checkFiles(t, "restored "+id, b.restore(t, id), c.files)
			}
			t.Logf("%d backups killed", killed)
			if killed == 0 {
				t.Fatal("none means nothing was tested")
			}
		})
	}
}
