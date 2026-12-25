//go:build linux && !cgofuse

package fusemount

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
	"unicode/utf8"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
	"github.com/wspl/hollow/internal/vfs"
)

// Programs see the names that they gave, whatever bytes these are, and the vault gets names that JSON
// can hold.
func TestNamesThatAreNotUTF8(t *testing.T) {
	if f, err := os.OpenFile("/dev/fuse", os.O_RDWR, 0); err != nil {
		t.Skip(err)
	} else {
		_ = f.Close()
	}
	base := t.TempDir()
	m, err := meta.Open(filepath.Join(base, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	c, err := cache.New(filepath.Join(base, "staging"), filepath.Join(base, "cache"), 4<<20)
	if err != nil {
		t.Fatal(err)
	}
	b, err := store.NewLocalDir(filepath.Join(base, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	hfs := vfs.New(vfs.DefaultConfig(), pack.DefaultConfig(), [32]byte{1}, m, c, b)
	defer hfs.Stop()
	mnt := filepath.Join(base, "mnt")
	if err := os.Mkdir(mnt, 0o755); err != nil {
		t.Fatal(err)
	}
	srv, err := Mount(mnt, hfs, Options{})
	if err != nil {
		t.Skip(err)
	}
	defer srv.Unmount()

	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	list := func(dir string) (out []string) {
		t.Helper()
		ents, err := os.ReadDir(dir)
		check(err)
		for _, e := range ents {
			out = append(out, e.Name())
		}
		slices.Sort(out)
		return out
	}
	given := []string{"caf\xe8", "caf\xe9", "plain", "\U0010F7FF", "\xff", "\u4e2d\u6587"}
	slices.Sort(given)
	for _, name := range given {
		check(os.WriteFile(filepath.Join(mnt, name), []byte("content of "+name), 0o644))
	}
	if got := list(mnt); !slices.Equal(got, given) {
		t.Fatalf("%q, want %q", got, given)
	}
	for _, name := range given {
		got, err := os.ReadFile(filepath.Join(mnt, name))
		if err != nil || string(got) != "content of "+name {
			t.Errorf("%q: %q, %v", name, got, err)
		}
	}
	check(os.Mkdir(filepath.Join(mnt, "dir\xe9"), 0o755))
	check(os.Rename(filepath.Join(mnt, "caf\xe9"), filepath.Join(mnt, "dir\xe9", "new\xe9")))
	check(os.Symlink("to\xe9", filepath.Join(mnt, "link\xe9")))
	if got, err := os.Readlink(filepath.Join(mnt, "link\xe9")); err != nil || got != "to\xe9" {
		t.Errorf("%q, %v", got, err)
	}
	check(os.Remove(filepath.Join(mnt, "\xff")))
	if got := list(filepath.Join(mnt, "dir\xe9")); !slices.Equal(got, []string{"new\xe9"}) {
		t.Errorf("%q", got)
	}
	ents, _, err := hfs.ReadDirPage(1, "", 100)
	check(err)
	for _, e := range ents {
		if !utf8.ValidString(e.Name) || !utf8.ValidString(e.Inode.Target) {
			t.Errorf("the vault has %q -> %q", e.Name, e.Inode.Target)
		}
	}
	check(os.Remove(filepath.Join(mnt, "dir\xe9", "new\xe9")))
	check(os.Remove(filepath.Join(mnt, "dir\xe9")))
}
