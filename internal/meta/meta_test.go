package meta

import (
	"database/sql"
	"path/filepath"
	"testing"
	"time"
)

func TestMetaCRUDAndPackCommit(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(filepath.Join(dir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	d, err := st.MkdirAll("photos/2026", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	f, err := st.CreateFile(d.Ino, "a.jpg", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	gen, err := st.MarkDirty(f.Ino, 1234, 0, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := st.MarkClosed(f.Ino); err != nil {
		t.Fatal(err)
	}

	dirty, err := st.ListDirtyReady(time.Now().Add(time.Second).UnixNano(), 100)
	if err != nil || len(dirty) != 1 || dirty[0].Name != "a.jpg" {
		t.Fatalf("unexpected dirty list: %+v err=%v", dirty, err)
	}

	p := &Pack{PackID: "p1", RemoteID: "drive-id-1", Size: 1250, BlobCount: 1, CreatedNS: time.Now().UnixNano()}
	blobs := []Blob{{Hash: "abcd", PackID: "p1", PackOffset: 0, EncLen: 1250, RawLen: 1234, Flags: 0}}
	committed, err := st.CommitPack(p, blobs, []FileExtentCommit{{
		Ino:         f.Ino,
		ExpectedGen: gen,
		Size:        1234,
		Extents:     []Extent{{FileOffset: 0, Length: 1234, BlobHash: "abcd"}},
		NewState:    StateCachedClean,
	}})
	if err != nil || len(committed) != 1 {
		t.Fatalf("commit failed: %v %v", committed, err)
	}

	exts, err := st.GetExtents(f.Ino)
	if err != nil || len(exts) != 1 || exts[0].Blob.RemoteID != "drive-id-1" {
		t.Fatalf("unexpected extents: %+v err=%v", exts, err)
	}

	entries, err := st.ListDir(d.Ino)
	if err != nil || len(entries) != 1 || entries[0].Inode.State != StateCachedClean {
		t.Fatalf("unexpected entries: %+v err=%v", entries, err)
	}
}

// Another connection can have the lock for a moment. Users notice nothing.
func TestWritersWaitForTheLock(t *testing.T) {
	path := filepath.Join(t.TempDir(), "meta.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	other, err := sql.Open("sqlite", "file:"+path+"?_txlock=immediate&_pragma=busy_timeout(10000)")
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	for name, write := range map[string]func() error{
		"create": func() error { _, err := s.CreateFile(1, "file", 0o644); return err },
		"mkdir":  func() error { _, err := s.Mkdir(1, "dir", 0o755); return err },
		"save":   func() error { return s.SaveSyncKV("key", []byte("value")) },
		"sync": func() error {
			_, err := s.ApplySyncProjection(nil, []SyncNodeSpec{{Path: "/new", Name: "new", Kind: KindDir, ObjID: "o"}}, nil, func(string) bool { return false })
			return err
		},
	} {
		tx, err := other.Begin()
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error)
		go func() { done <- write() }()
		select {
		case err := <-done:
			t.Errorf("%s did not wait: %v", name, err)
			_ = tx.Rollback()
			continue
		case <-time.After(100 * time.Millisecond):
		}
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}
