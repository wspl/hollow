//go:build linux && !cgofuse

package fusemount

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/meta"
)

// A file that is replaced must not be downloaded first; one that is changed must keep the rest.
func TestReplacingAFileDownloadsNothing(t *testing.T) {
	if f, err := os.OpenFile("/dev/fuse", os.O_RDWR, 0); err != nil {
		t.Skip(err)
	} else {
		_ = f.Close()
	}
	base := t.TempDir()
	mnt := filepath.Join(base, "mnt")
	if err := os.Mkdir(mnt, 0o755); err != nil {
		t.Fatal(err)
	}
	hfs := testFS(t, base)
	srv, err := Mount(mnt, hfs, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		ended := make(chan struct{})
		go func() {
			_ = srv.Unmount()
			close(ended)
		}()
		select {
		case <-ended:
		case <-time.After(5 * time.Second): // it waits as long as another mount namespace has a copy
			t.Log("something else still has the mount")
		}
	}()
	old, _ := crypto.RandomBytes(12 << 20)
	p := filepath.Join(mnt, "things.blend")
	evicted := func(want []byte) {
		t.Helper()
		if err := os.WriteFile(p, want, 0o644); err != nil {
			t.Fatal(err)
		}
		for try := 0; ; try++ { // the kernel tells later that a file is closed
			if err := hfs.FlushAll(context.Background()); err != nil {
				t.Fatal(err)
			}
			if _, _, err := hfs.Evict("/"); err != nil {
				t.Fatal(err)
			}
			if n, err := hfs.LookupPath("/things.blend"); err != nil {
				t.Fatal(err)
			} else if n.State == meta.StateCloudOnly && n.Size == int64(len(want)) {
				break
			}
			if try == 500 {
				t.Fatal("the file does not leave the disk")
			}
			time.Sleep(10 * time.Millisecond)
		}
		hfs.ResetColdReadState()
	}
	content := func(want []byte) {
		t.Helper()
		if got, err := os.ReadFile(p); err != nil || !bytes.Equal(got, want) {
			t.Fatalf("read %d bytes instead of %d, %v", len(got), len(want), err)
		}
	}

	evicted(old)
	fetched := hfs.Metrics.BlobFetches.Load()
	next, _ := crypto.RandomBytes(5 << 20)
	if err := os.WriteFile(p, next, 0o644); err != nil { // O_WRONLY|O_CREATE|O_TRUNC
		t.Fatal(err)
	}
	if n := hfs.Metrics.BlobFetches.Load() - fetched; n != 0 {
		t.Errorf("%d blobs were downloaded to be thrown away", n)
	}
	content(next)

	evicted(old)
	f, err := os.OpenFile(p, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte("changed"), 5<<20); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	want := bytes.Clone(old)
	copy(want[5<<20:], "changed")
	content(want)

	evicted(old)
	if f, err = os.OpenFile(p, os.O_WRONLY|os.O_APPEND, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("more")); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	content(append(bytes.Clone(old), "more"...))
}
