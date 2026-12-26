package vfs

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
)

// lateCloud does not answer until answers is closed, and then with errors while it is offline.
type lateCloud struct {
	*store.LocalDir
	answers chan struct{}
	offline atomic.Bool
}

func (c *lateCloud) ListObjects(ctx context.Context, prefix string) ([]store.SnapshotInfo, error) {
	select {
	case <-c.answers:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if c.offline.Load() {
		return nil, errors.New("offline")
	}
	return c.LocalDir.ListObjects(ctx, prefix)
}

// A drive that is mounted for the first time does not look empty before the index has arrived.
func TestFirstSyncComesFirst(t *testing.T) {
	dir := t.TempDir()
	cloud, err := store.NewLocalDir(filepath.Join(dir, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	open := func(name string, b store.Backend) *FS {
		m, err := meta.Open(filepath.Join(dir, name+".db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = m.Close() })
		c, err := cache.New(filepath.Join(dir, name, "staging"), filepath.Join(dir, name, "cache"), 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		cfg := DefaultConfig()
		cfg.SyncEnabled, cfg.DeviceID, cfg.SyncInterval = true, name, time.Hour
		return New(cfg, pack.DefaultConfig(), [32]byte{1}, m, c, b)
	}

	a := open("a", cloud) // the vault is new, too
	a.Start(t.Context())
	if _, err := a.Mkdir(1, "dir", 0o755); err != nil {
		t.Fatal(err)
	}
	n, err := a.CreateFile(1, "file", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.WriteAt(t.Context(), n.Ino, []byte("data"), 0); err != nil {
		t.Fatal(err)
	}
	a.CloseFile(n.Ino)
	if _, err := a.SyncNow(t.Context(), true); err != nil {
		t.Fatal(err)
	}
	a.Stop()

	users := map[string]func(f *FS) error{
		"Lookup":      func(f *FS) error { _, err := f.Lookup(1, "file"); return err },
		"LookupPath":  func(f *FS) error { _, err := f.LookupPath("/file"); return err },
		"LookupDir":   func(f *FS) error { _, err := f.LookupDirIno("/dir"); return err },
		"ReadDir":     func(f *FS) error { return atLeastTwo(f.ReadDir(1)) },
		"ReadDirPage": func(f *FS) error { l, _, err := f.ReadDirPage(1, "", 10); return atLeastTwo(l, err) },
		"Mkdir": func(f *FS) error {
			if _, err := f.Mkdir(1, "dir", 0o755); !errors.Is(err, meta.ErrExists) {
				return errors.Join(errors.New("there is another directory now"), err)
			}
			return nil
		},
	}
	late := &lateCloud{LocalDir: cloud, answers: make(chan struct{})}
	late.offline.Store(true)
	b := open("b", late)
	b.Start(t.Context())
	if root, err := b.GetAttr(1); err != nil || root.Kind != meta.KindDir {
		t.Errorf("the root is %+v, %v", root, err)
	}
	type answer struct {
		name string
		err  error
	}
	answers := make(chan answer, len(users))
	ask := func() {
		for name, use := range users {
			go func() { answers <- answer{name, use(b)} }()
		}
	}
	ask()
	select {
	case a := <-answers:
		t.Fatalf("%s returned %v before anything was known", a.name, a.err)
	case <-time.After(100 * time.Millisecond):
	}
	close(late.answers)
	for range users {
		if a := <-answers; !errors.Is(a.err, ErrNoIndex) {
			t.Errorf("%s returned %v while the cloud cannot be reached", a.name, a.err)
		}
	}
	late.offline.Store(false)
	for deadline := time.Now().Add(20 * time.Second); b.first.missing.Load(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("it does not try again")
		}
	}
	ask()
	for range users {
		if a := <-answers; a.err != nil {
			t.Errorf("%s: %v", a.name, a.err)
		}
	}
	b.Stop()

	// From then on, the drive works without the cloud.
	b = open("b", &lateCloud{LocalDir: cloud, answers: make(chan struct{})})
	b.Start(t.Context())
	if b.first.missing.Load() {
		t.Error("it waits again")
	}
	if err := users["ReadDir"](b); err != nil {
		t.Error(err)
	}
	b.Stop()

	// Whoever waits does not keep the drive from stopping.
	c := open("c", &lateCloud{LocalDir: cloud, answers: make(chan struct{})})
	c.Start(t.Context())
	stuck := make(chan error)
	go func() { stuck <- users["Lookup"](c) }()
	time.Sleep(50 * time.Millisecond)
	c.Stop()
	if err := <-stuck; !errors.Is(err, ErrNoIndex) {
		t.Errorf("it returned %v", err)
	}
}

func atLeastTwo(l []meta.DirEntry, err error) error {
	if err == nil && len(l) < 2 {
		return errors.New("it looks empty")
	}
	return err
}
