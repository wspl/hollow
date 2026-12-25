package vfs

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/durable"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/store"
)

type importLab struct {
	t      *testing.T
	root   string
	dir    string // the folder that is offloaded
	files  map[string][]byte
	fs     *FS
	m      *meta.Store
	cloud  *store.LocalDir
	masKey [32]byte
}

func newImportLab(t *testing.T) *importLab {
	l := &importLab{t: t, root: realTempDir(t), masKey: [32]byte{9}, files: map[string][]byte{
		"a.txt": []byte("a"), "sub/b.bin": bytes.Repeat([]byte("b"), 100<<10), "sub/deep/c.bin": bytes.Repeat([]byte("c"), 300<<10), "empty": {},
	}}
	l.dir = filepath.Join(l.root, "home", "project")
	for rel, data := range l.files {
		p := filepath.Join(l.dir, rel)
		_ = os.MkdirAll(filepath.Dir(p), 0o755)
		if err := os.WriteFile(p, data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	var err error
	if l.cloud, err = store.NewLocalDir(filepath.Join(l.root, "cloud"), 0); err != nil {
		t.Fatal(err)
	}
	l.start()
	return l
}

func (l *importLab) start() {
	l.m, _, l.fs = openCrashFS(l.t, l.root, l.masKey, l.cloud)
	f, m := l.fs, l.m
	l.t.Cleanup(func() { f.Stop(); _ = m.Close() })
}

func (l *importLab) offload() error {
	_, err := l.fs.OffloadLocalDirWithOptions(OffloadOptions{SrcDir: l.dir, MountPoint: filepath.Join(l.root, "mnt"), Policy: PolicyUpload})
	return err
}

// isBack checks that the folder is as it was, and that no trace of the offload is left.
func (l *importLab) isBack(when string) {
	l.t.Helper()
	if isLink(l.dir) {
		l.t.Fatalf("%s: the folder is a link", when)
	}
	for rel, want := range l.files {
		if got, err := os.ReadFile(filepath.Join(l.dir, rel)); err != nil || !bytes.Equal(got, want) {
			l.t.Fatalf("%s: %s has %d of %d bytes, %v", when, rel, len(got), len(want), err)
		}
	}
	if recs, err := l.m.ListOffloads(); err != nil || len(recs) > 0 {
		l.t.Errorf("%s: it is still listed as offloaded: %v, %v", when, recs, err)
	}
	if left, _ := filepath.Glob(filepath.Join(l.root, "staging", "import_*")); len(left) > 0 {
		l.t.Errorf("%s: left over: %v", when, left)
	}
	if dirty, err := l.m.ListDirtyReady(time.Now().Add(time.Hour).UnixNano(), 100); err == nil && len(dirty) > 0 {
		l.t.Errorf("%s: %d files are still to be uploaded", when, len(dirty))
	}
}

func (l *importLab) isInVault() {
	l.t.Helper()
	if !isLink(l.dir) {
		l.t.Fatal("the folder is not a link")
	}
	if err := l.fs.FlushAll(context.Background()); err != nil {
		l.t.Fatal(err)
	}
	rec, err := l.m.GetOffload(l.dir)
	if err != nil {
		l.t.Fatal(err)
	}
	for rel, want := range l.files {
		if got, err := readPath(l.fs, rec.VaultPath+"/"+rel); err != nil || !bytes.Equal(got, want) {
			l.t.Fatalf("%s has %d of %d bytes, %v", rel, len(got), len(want), err)
		}
	}
}

func TestOffloadThatCannotBeRecordedPutsTheFolderBack(t *testing.T) {
	broken := errors.New("the disk is broken")
	for fail := 1; ; fail++ {
		l := newImportLab(t)
		var n atomic.Int64
		var repaired atomic.Bool
		l.m.OnFlushForTest(func() error {
			if n.Add(1) == int64(fail) && !repaired.Load() {
				return broken
			}
			return nil
		})
		err := l.offload()
		repaired.Store(true)
		if err == nil {
			if fail == 1 {
				t.Fatal("the offload does not flush the metadata")
			}
			l.isInVault()
			return
		}
		if !errors.Is(err, broken) {
			t.Fatal(err)
		}
		l.isBack("after a failed flush")
		if err := l.offload(); err != nil {
			t.Fatalf("a second attempt: %v", err)
		}
		l.isInVault()
	}
}

func TestOffloadIsNotUploadedBeforeItIsDone(t *testing.T) {
	l := newImportLab(t)
	var tried, early int
	durable.OnSyncForTest(func(p string) {
		// The second time, the metadata has the files already, and an upload could begin at any moment.
		if !strings.Contains(filepath.Base(p), importIntentSuffix) || isLink(l.dir) {
			return
		}
		tried++
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = l.fs.FlushAll(ctx)
		if packs, err := l.cloud.ListPacks(context.Background()); err == nil {
			early += len(packs)
		}
	})
	defer durable.OnSyncForTest(nil)
	if err := l.offload(); err != nil {
		t.Fatal(err)
	}
	if tried != 2 || early > 0 {
		t.Errorf("%d packs were uploaded while the offload could still be undone (%d attempts)", early, tried)
	}
	l.isInVault()
}

// If the folder cannot be put back at once, the next start does it, and until then nothing is uploaded.
func TestOffloadIsUndoneByTheNextStart(t *testing.T) {
	broken := errors.New("the disk is broken")
	l := newImportLab(t)
	var repaired atomic.Bool
	l.m.OnFlushForTest(func() error {
		if repaired.Load() {
			return nil
		}
		return broken
	})
	if err := l.offload(); !errors.Is(err, broken) {
		t.Fatalf("offload: %v", err)
	}
	repaired.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = l.fs.FlushAll(ctx)
	if packs, _ := l.cloud.ListPacks(context.Background()); len(packs) > 0 {
		t.Errorf("%d packs were uploaded", len(packs))
	}
	l.fs.Stop()
	_ = l.m.Close()
	l.start()
	l.isBack("after a restart")
	if err := l.offload(); err != nil {
		t.Fatal(err)
	}
	l.isInVault()
}
