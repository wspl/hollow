package meta

import (
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// rowsOf returns all rows of a query as text.
func rowsOf(t *testing.T, s *Store, query string) []string {
	t.Helper()
	rows, err := s.wdb.Query(query)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	cols, _ := rows.Columns()
	var out []string
	for rows.Next() {
		row := make([]any, len(cols))
		for i := range row {
			row[i] = new(any)
		}
		if err := rows.Scan(row...); err != nil {
			t.Fatal(err)
		}
		var b strings.Builder
		for _, v := range row {
			fmt.Fprintf(&b, "%v|", *v.(*any))
		}
		out = append(out, b.String())
	}
	return out
}

// randomVault makes the packs and files of a vault whose files use parts of blobs, share them, and have
// blobs that are in two packs.
func randomVault(r *rand.Rand, packs, files int) ([]SyncPackSpec, []SyncNodeSpec) {
	var specs []SyncPackSpec
	var hashes []string
	raw := make(map[string]int64)
	for p := range packs {
		id := fmt.Sprintf("pack%04d", p)
		spec := SyncPackSpec{Pack: Pack{PackID: id, RemoteID: "r" + id, CreatedNS: 1}}
		for at := int64(0); len(spec.Blobs) < 1+r.IntN(200); {
			hash := fmt.Sprintf("%016x", r.Uint64())
			if len(hashes) > 0 && r.IntN(20) == 0 {
				hash = hashes[r.IntN(len(hashes))]
			}
			if slices.ContainsFunc(spec.Blobs, func(b Blob) bool { return b.Hash == hash }) {
				continue
			}
			if raw[hash] == 0 {
				raw[hash] = 100 + r.Int64N(1000)
				hashes = append(hashes, hash)
			}
			spec.Blobs = append(spec.Blobs, Blob{Hash: hash, PackID: id, RemoteID: "r" + id, PackOffset: at, EncLen: raw[hash] + 40, RawLen: raw[hash], Flags: uint8(r.IntN(2))})
			at += raw[hash] + 40
		}
		spec.Pack.BlobCount = len(spec.Blobs)
		specs = append(specs, spec)
	}
	nodes := []SyncNodeSpec{{Path: "/d", Name: "d", Kind: KindDir, ObjID: "od", Mode: 0o755, MtimeNS: 1}}
	for i := range files {
		n := SyncNodeSpec{Path: fmt.Sprintf("/d/%d", i), Name: fmt.Sprint(i), Kind: KindFile, ObjID: fmt.Sprintf("o%d", i), HeadRev: fmt.Sprintf("v%d", r.IntN(3)), Mode: 0o644, MtimeNS: 1}
		for range r.IntN(8) {
			h := hashes[r.IntN(len(hashes))]
			length := raw[h]
			off := int64(0)
			if r.IntN(5) == 0 { // a part of it
				length = 1 + r.Int64N(length)
				off = r.Int64N(raw[h] - length + 1)
			}
			n.Extents = append(n.Extents, Extent{FileOffset: n.Size, Length: length, BlobHash: h, BlobOffset: off})
			n.Size += length
		}
		nodes = append(nodes, n)
	}
	return specs, nodes
}

// Indexes that are built anew and flags that are set at the end give the same database as row by row.
func TestManyBlobsAtOnce(t *testing.T) {
	defer func(n int) { bulkBlobs = n }(bulkBlobs)
	tables := []string{
		`SELECT * FROM packs ORDER BY pack_id`,
		`SELECT * FROM blobs ORDER BY hash`,
		`SELECT e.*, i.obj_id FROM extents e JOIN inodes i ON i.ino = e.ino ORDER BY i.obj_id, e.file_offset`,
		`SELECT obj_id, kind, size, state, head_rev FROM inodes WHERE ino > 1 ORDER BY obj_id`,
		`SELECT name, sql FROM sqlite_master WHERE type = 'index' AND name LIKE 'idx%' ORDER BY name`,
		`PRAGMA cache_size`,
		`PRAGMA temp_store`,
		`PRAGMA foreign_key_check`,
		`PRAGMA integrity_check`,
	}
	all := func(string) bool { return true }
	for seed := range uint64(6) {
		r := rand.New(rand.NewPCG(seed, 1))
		packs, nodes := randomVault(r, 20, 400)
		half := len(packs) / 2
		// Then some files change, some go, and a pack comes again with other places.
		later := slices.Clone(nodes[:len(nodes)-40])
		for i := range later {
			if later[i].Kind == KindFile && r.IntN(4) == 0 {
				later[i].HeadRev += "x"
				later[i].Extents = slices.Clone(nodes[1+r.IntN(300)].Extents)
				later[i].Size = 0
				for _, e := range later[i].Extents {
					later[i].Size += e.Length
				}
			}
		}
		moved := packs[0]
		moved.Pack.PackID, moved.Pack.RemoteID = "moved", "rmoved"
		moved.Blobs = slices.Clone(moved.Blobs)
		for i := range moved.Blobs {
			moved.Blobs[i].PackID, moved.Blobs[i].RemoteID = "moved", "rmoved"
			moved.Blobs[i].PackOffset += 1000
		}

		var want [][]string
		for _, bulk := range []int{1 << 30, 100} {
			bulkBlobs = bulk
			s, err := Open(filepath.Join(t.TempDir(), "meta.db"))
			if err != nil {
				t.Fatal(err)
			}
			var got [][]string
			look := func() {
				for _, q := range tables {
					got = append(got, rowsOf(t, s, q))
				}
			}
			for step, in := range []struct {
				packs []SyncPackSpec
				nodes []SyncNodeSpec
			}{{packs, nodes}, {[]SyncPackSpec{moved}, later}, {packs[:half], nodes}, {nil, nil}} {
				if _, err := s.ApplySyncProjection(in.packs, in.nodes, nil, all); err != nil {
					t.Fatalf("seed %d, step %d: %v", seed, step, err)
				}
				look()
			}
			_ = s.Close()
			if want == nil {
				want = got
				continue
			}
			for i := range want {
				if !slices.Equal(want[i], got[i]) {
					t.Fatalf("seed %d, step %d: %s\n%d rows, they should be %d", seed, i/len(tables), tables[i%len(tables)], len(got[i]), len(want[i]))
				}
			}
			if n := len(got[3]); n != len(nodes) {
				t.Fatalf("%d entries instead of %d", n, len(nodes))
			}
		}
	}
}

// Two objects can stand for one file. Its extents are those of the second one.
func TestTwoObjectsForOneFile(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	packs := []SyncPackSpec{{Pack: Pack{PackID: "p", RemoteID: "r", BlobCount: 2}, Blobs: []Blob{
		{Hash: "h1", PackID: "p", RemoteID: "r", EncLen: 10, RawLen: 10}, {Hash: "h2", PackID: "p", RemoteID: "r", PackOffset: 10, EncLen: 10, RawLen: 10}}}}
	file := func(path, id, merged, rev, hash string) SyncNodeSpec {
		return SyncNodeSpec{Path: path, Name: path[1:], Kind: KindFile, ObjID: id, MergedObjs: merged, HeadRev: rev, Size: 10, MtimeNS: 1, Extents: []Extent{{Length: 10, BlobHash: hash}}}
	}
	all := func(string) bool { return true }
	if _, err := s.ApplySyncProjection(packs, []SyncNodeSpec{file("/a", "o1", "", "v1", "h1")}, nil, all); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ApplySyncProjection(nil, []SyncNodeSpec{file("/a", "o2", "o1", "v2", "h2"), file("/b", "o1", "", "v3", "h1")}, nil, all); err != nil {
		t.Fatal(err)
	}
	if bad := rowsOf(t, s, `SELECT ino, COUNT(*) FROM extents GROUP BY ino, file_offset HAVING COUNT(*) > 1`); len(bad) > 0 {
		t.Errorf("%v", bad)
	}
}

func TestBlobsOfFiles(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	r := rand.New(rand.NewPCG(5, 5))
	packs, nodes := randomVault(r, 10, 200)
	nodes = append(nodes, SyncNodeSpec{Path: "/d/sub", Name: "sub", Kind: KindDir, ObjID: "osub", MtimeNS: 1})
	deep := nodes[7]
	deep.Path, deep.Name, deep.ObjID = "/d/sub/x", "x", "odeep"
	nodes = append(nodes, deep)
	if _, err := s.ApplySyncProjection(packs, nodes, nil, func(string) bool { return true }); err != nil {
		t.Fatal(err)
	}
	const small = 2000
	want, wantSmall := make(map[string]bool), make(map[string]bool)
	for _, n := range nodes {
		for _, e := range n.Extents {
			want[e.BlobHash] = true
			if n.Size <= small && n.Name != "x" {
				wantSmall[e.BlobHash] = true
			}
		}
	}
	check := func(what string, got []Blob, want map[string]bool) {
		t.Helper()
		if len(got) != len(want) {
			t.Errorf("%s: %d blobs instead of %d", what, len(got), len(want))
		}
		for _, b := range got {
			ref, err := s.GetBlob(b.Hash)
			if !want[b.Hash] || err != nil || *ref != b {
				t.Fatalf("%s: %+v instead of %+v, %v", what, b, ref, err)
			}
		}
	}
	d, err := s.LookupPath("/d")
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.SmallFileBlobs(d.Ino, false, small, 1000)
	if err != nil {
		t.Fatal(err)
	}
	check("small files", got, wantSmall)
	if !slices.IsSortedFunc(got, func(a, b Blob) int {
		return strings.Compare(fmt.Sprintf("%s %09d", a.PackID, a.PackOffset), fmt.Sprintf("%s %09d", b.PackID, b.PackOffset))
	}) {
		t.Error("they are not in the order of the packs")
	}
	if deep.Size <= small {
		for _, e := range deep.Extents {
			wantSmall[e.BlobHash] = true
		}
	}
	if got, err = s.SmallFileBlobs(1, true, small, 1000); err != nil {
		t.Fatal(err)
	}
	check("small files of the tree", got, wantSmall)
	if got, err := s.SmallFileBlobs(1, true, small, 100); err != nil || got != nil {
		t.Errorf("%d blobs of a tree that is too large, %v", len(got), err)
	}
	if got, err := s.SmallFileBlobs(d.Ino, false, small, 100); err != nil || got != nil {
		t.Errorf("%d blobs of a directory that is too large, %v", len(got), err)
	}
	all, files, err := s.SubtreeBlobs(1)
	if err != nil || files != 201 {
		t.Errorf("%d files, %v", files, err)
	}
	check("all", all, want)
	x, err := s.LookupPath("/d/sub/x")
	if err != nil {
		t.Fatal(err)
	}
	one, files, err := s.SubtreeBlobs(x.Ino)
	if err != nil || files != 1 || len(one) != len(deep.Extents) {
		t.Errorf("%d blobs of %d files, %v", len(one), files, err)
	}
	if err := s.SetPinned(x.Ino, true); err != nil {
		t.Fatal(err)
	}
	pinned, err := s.ListPinnedBlobHashes()
	if err != nil || len(pinned) != len(one) || len(one) > 0 && !pinned[one[0].Hash] {
		t.Errorf("%v are pinned, %v", pinned, err)
	}
	if plan := rowsOf(t, s, `EXPLAIN QUERY PLAN SELECT DISTINCT e.blob_hash FROM inodes i CROSS JOIN extents e ON e.ino = i.ino WHERE i.pinned <> 0`); !strings.Contains(plan[0], "idx_inodes_pinned") {
		t.Errorf("looking for pinned files reads all of them: %s", plan)
	}
}
