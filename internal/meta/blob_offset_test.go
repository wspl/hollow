package meta

import (
	"path/filepath"
	"sync"
	"testing"
)

// A database made before extents had blob_offset gets the column, also when several processes open
// it at the same moment.
func TestOpenAddsBlobOffsets(t *testing.T) {
	path := filepath.Join(t.TempDir(), "meta.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	blob := Blob{Hash: "aa", PackID: "p", EncLen: 140, RawLen: 100}
	file := func(name string, ex Extent) []ImportedNodeSpec {
		return []ImportedNodeSpec{{ParentIno: 1, Name: name, Kind: KindFile, Size: ex.Length, Extents: []Extent{ex}}}
	}
	if _, _, err := s.BatchImportCloudNodes([]Pack{{PackID: "p", RemoteID: "r", Size: 140}}, []Blob{blob}, file("whole", Extent{Length: 100, BlobHash: "aa"}), false); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"extents", "snap_extents"} {
		if _, err := s.wdb.Exec("ALTER TABLE " + table + " DROP COLUMN blob_offset"); err != nil {
			t.Fatal(err)
		}
	}
	_ = s.Close()

	var wg sync.WaitGroup
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s, err := Open(path)
			if err != nil {
				t.Error(err)
				return
			}
			_ = s.Close()
		}()
	}
	wg.Wait()
	if s, err = Open(path); err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	stored := func() (flags int) {
		if err := s.rdb.QueryRow(`SELECT flags FROM blobs WHERE hash = 'aa'`).Scan(&flags); err != nil {
			t.Fatal(err)
		}
		return flags
	}
	check := func(name string, want Extent) {
		t.Helper()
		n, err := s.Lookup(1, name)
		if err != nil {
			t.Fatal(err)
		}
		exts, err := s.GetExtents(n.Ino)
		if err != nil || len(exts) != 1 {
			t.Fatalf("%v: %v", exts, err)
		}
		if e := exts[0]; e.Length != want.Length || e.BlobOffset != want.BlobOffset || e.Blob.Flags != 0 {
			t.Fatalf("got %+v, want %+v", e, want)
		}
	}
	check("whole", Extent{Length: 100})
	if stored() != 0 {
		t.Fatal("a blob that is used as a whole is marked")
	}
	if _, _, err := s.BatchImportCloudNodes(nil, nil, file("part", Extent{Length: 40, BlobHash: "aa", BlobOffset: 60}), false); err != nil {
		t.Fatal(err)
	}
	if stored() != blobPartlyUsed {
		t.Fatal("a blob of which a part is used is not marked: older versions would read the wrong data")
	}
	check("part", Extent{Length: 40, BlobOffset: 60})
	check("whole", Extent{Length: 100})
}
