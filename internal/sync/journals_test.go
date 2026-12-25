package hsync

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/wspl/hollow/internal/store"
)

type failingStore struct {
	ObjectStore
	puts int // until it fails
}

var errPut = errors.New("no connection")

func (s *failingStore) PutObject(ctx context.Context, path string, data []byte) (string, error) {
	if strings.HasPrefix(path, "journals/") {
		if s.puts == 0 {
			return "", errPut
		}
		s.puts--
	}
	return s.ObjectStore.PutObject(ctx, path, data)
}

// Many changes are published in several journals. Whatever part of them arrives makes sense: a file never
// comes before its directory, or before the pack that it is in.
func TestManyChangesInSeveralJournals(t *testing.T) {
	defer func(n int) { MaxJournalOps = n }(MaxJournalOps)
	MaxJournalOps = 7
	ctx := t.Context()
	l, err := store.NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	st, err := NewBackendObjectStore(l)
	if err != nil {
		t.Fatal(err)
	}
	link := &failingStore{ObjectStore: st, puts: -1}
	a := NewEngine(EngineConfig{DeviceID: "a", MasterKey: [32]byte{1}}, link)
	const dirs, files = 5, 6
	for d := range dirs {
		pack := PackRecord{PackID: fmt.Sprint("pack", d), OriginDevice: "a"}
		dir, _ := a.LocalCreateDir(RootObjID, fmt.Sprint("dir", d), 0o755)
		for f := range files {
			hash := fmt.Sprintf("%d-%d", d, f)
			pack.Blobs = append(pack.Blobs, BlobRecord{Hash: hash, PackID: pack.PackID, RawLen: 1})
			a.LocalCreateAndPutFile(dir, fmt.Sprint("file", f), 0o644, 1, 0, []ExtentRef{{Length: 1, BlobHash: hash}})
		}
		a.RegisterLocalPack(pack)
	}
	want := len(a.pendingOps)

	pushed := 0
	for link.puts = 1; ; link.puts = 1 { // a connection that breaks after every journal
		n, err := a.PushWith(ctx, nil, PushOptions{})
		pushed += n
		b := NewEngine(EngineConfig{DeviceID: "b", MasterKey: [32]byte{1}}, st)
		if _, perr := b.Pull(ctx); perr != nil {
			t.Fatal(perr)
		}
		seen := 0
		for p, pe := range b.Project().ByPath {
			for _, x := range pe.Extents {
				if _, ok := b.LookupLiveBlob(x.BlobHash); !ok {
					t.Fatalf("after %d changes, nobody knows where %s is", pushed, p)
				}
			}
			if strings.Contains(p, "conflict") {
				t.Fatalf("after %d changes there is %s", pushed, p)
			}
			seen++
		}
		if seen == 0 && pushed > 0 {
			t.Fatalf("nothing is there after %d changes", pushed)
		}
		if err == nil {
			if seen != 1+dirs+dirs*files {
				t.Fatalf("%d paths", seen)
			}
			break
		}
		if !errors.Is(err, errPut) {
			t.Fatal(err)
		}
	}
	objs, err := st.ListObjects(ctx, "journals/")
	if err != nil {
		t.Fatal(err)
	}
	if pushed != want || len(objs) < want/MaxJournalOps {
		t.Fatalf("%d of %d changes in %d journals", pushed, want, len(objs))
	}
}
