//go:build !windows

package vfs

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/pack"
)

// describe lists everything below dir with its permissions, time, and content.
func describe(t *testing.T, dir string) map[string]string {
	t.Helper()
	out := map[string]string{}
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(dir, p)
		fi, err := d.Info()
		if err != nil {
			return err
		}
		what := fi.Mode().String()
		switch {
		case fi.Mode()&os.ModeSymlink != 0:
			target, err := os.Readlink(p)
			if err != nil {
				return err
			}
			what = "-> " + target
		case !d.IsDir():
			what += " " + fi.ModTime().UTC().Format(time.RFC3339Nano)
			if fi.Mode()&0o400 != 0 {
				raw, err := os.ReadFile(p)
				if err != nil {
					return err
				}
				what += fmt.Sprintf(" %q", raw)
			}
		}
		out[rel] = what
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// The module cache of Go and .git/objects have read-only files, some in read-only directories. All of it
// has to leave the disk once it is uploaded, and to come back as it was.
func TestOffloadKeepsPermissions(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root may do everything")
	}
	ctx := context.Background()
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence = 0
	hfs, _ := newTestFS(t, pcfg)
	work := t.TempDir()
	src := filepath.Join(work, strings.Repeat("\u9879\u76ee", 40)) // almost as long as a name can be
	files := map[string]os.FileMode{
		"plain": 0o644, "script": 0o755, "private": 0o600, "mod/pkg@v1/sub/a.go": 0o444, "mod/pkg@v1/b.go": 0o444,
		"objects/ab/cdef": 0o444, "unreadable": 0o200, "group": 0o664, `back\slash`: 0o644, "caf\u00e9/\u4e2d\u6587": 0o644, "empty": 0o444,
	}
	if runtime.GOOS == "linux" {
		files["caf\xe9"], files["caf\xe8/\xff"] = 0o644, 0o444
	}
	when := time.Date(2020, 2, 3, 4, 5, 6, 123456000, time.UTC)
	for name, mode := range files {
		p := filepath.Join(src, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		content := "content of " + name
		if name == "empty" {
			content = ""
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(p, mode); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(p, when, when); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink("mod/pkg@v1", filepath.Join(src, "link")); err != nil {
		t.Fatal(err)
	}
	dirs := map[string]os.FileMode{"mod/pkg@v1/sub": 0o555, "mod/pkg@v1": 0o555, "mod": 0o711, "objects/ab": 0o775 | os.ModeSetgid}
	open := func(root string) {
		_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, _ error) error {
			if d != nil && d.IsDir() {
				_ = os.Chmod(p, 0o755)
			}
			return nil
		})
	}
	t.Cleanup(func() { open(work) })
	for _, name := range []string{"mod/pkg@v1/sub", "mod/pkg@v1", "mod", "objects/ab"} {
		if err := os.Chmod(filepath.Join(src, name), dirs[name]); err != nil {
			t.Fatal(err)
		}
	}
	want := describe(t, src)

	mnt := filepath.Join(work, "mnt")
	if err := os.MkdirAll(mnt, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := hfs.OffloadLocalDirWithOptions(OffloadOptions{SrcDir: src, MountPoint: mnt, EvictAfterUpload: true}); err != nil {
		t.Fatal(err)
	}
	if err := hfs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	left := 0
	staging := hfs.cache.StagingDir()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		left = 0
		_ = filepath.WalkDir(staging, func(_ string, d fs.DirEntry, _ error) error {
			if d != nil && !d.IsDir() {
				left++
			}
			return nil
		})
		if left == 0 || time.Now().After(deadline) {
			break
		}
	}
	if left > 0 {
		t.Errorf("%d files are uploaded, but still on the disk", left)
	}
	if _, _, err := hfs.RestoreLocalDir(ctx, src); err != nil {
		t.Fatal(err)
	}
	got := describe(t, src)
	for name, w := range want {
		if got[name] != w {
			t.Errorf("%s: %s, want %s", name, got[name], w)
		}
	}
	if len(got) != len(want) {
		t.Errorf("%d entries, want %d", len(got), len(want))
	}
}
