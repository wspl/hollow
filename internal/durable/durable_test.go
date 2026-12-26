package durable

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestWriteFileReplacesTheWholeFile(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "config.json")
	for _, data := range []string{"a long first version", "short", ""} {
		if err := WriteFile(p, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
		if got, err := os.ReadFile(p); err != nil || string(got) != data {
			t.Fatalf("%q, %v", got, err)
		}
	}
	if fi, err := os.Stat(p); err != nil || runtime.GOOS != "windows" && fi.Mode().Perm() != 0o600 {
		t.Errorf("%v, %v", fi.Mode(), err)
	}
	if ents, _ := os.ReadDir(dir); len(ents) != 1 {
		t.Errorf("something is left over: %v", ents)
	}

	// Where it cannot be written, the old content stays, and nothing else.
	if err := os.Mkdir(filepath.Join(dir, "taken"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "taken", "x"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := WriteFile(filepath.Join(dir, "taken"), []byte("x"), 0o600); err == nil {
		t.Error("a folder was replaced")
	}
	if ents, _ := os.ReadDir(dir); len(ents) != 2 {
		t.Errorf("something is left over: %v", ents)
	}
}

func TestFlushingManyFiles(t *testing.T) {
	var synced []string
	OnSyncForTest(func(p string) { synced = append(synced, p) })
	defer OnSyncForTest(nil)
	for _, n := range []int{0, 1, 7, 300} {
		dir := t.TempDir()
		synced = nil
		var paths []string
		for i := range n {
			p := filepath.Join(dir, fmt.Sprint(i%5), fmt.Sprint(i))
			_ = os.MkdirAll(filepath.Dir(p), 0o755)
			if err := os.WriteFile(p, []byte(p), 0o644); err != nil {
				t.Fatal(err)
			}
			paths = append(paths, p)
		}
		if err := Files(context.Background(), paths); err != nil {
			t.Fatal(err)
		}
		if err := Renames(context.Background(), dir, paths); err != nil {
			t.Fatal(err)
		}
		if len(synced) != n {
			t.Errorf("%d of %d files are flushed", len(synced), n)
		}
		for _, p := range paths {
			if got, err := os.ReadFile(p); err != nil || string(got) != p {
				t.Fatalf("%s has %q, %v", p, got, err)
			}
			if ents, _ := filepath.Glob(filepath.Join(filepath.Dir(p), TempPrefix+"*")); len(ents) > 0 {
				t.Fatalf("left over: %v", ents)
			}
		}
	}
}

func TestWhatIsMissingIsNotFlushed(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing")
	if err := WriteOut(missing); !os.IsNotExist(err) {
		t.Errorf("WriteOut: %v", err)
	}
	if err := Files(context.Background(), []string{missing}); err == nil {
		t.Error("Files does not mind")
	}
}

// Whoever deletes a directory right after a file was put into it has deleted that file, too.
func TestDirectoryIsDeletedAfterTheRename(t *testing.T) {
	root := t.TempDir()
	tmp := filepath.Join(root, "tmp")
	var placed []string
	for _, dir := range []string{"tmp", "stays", "gone", "gone/deep"} {
		if err := os.Mkdir(filepath.Join(root, dir), 0o755); err != nil {
			t.Fatal(err)
		}
		if dir != "tmp" {
			placed = append(placed, filepath.Join(root, dir, "file"))
			if err := os.WriteFile(placed[len(placed)-1], []byte("x"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := os.RemoveAll(filepath.Join(root, "gone")); err != nil {
		t.Fatal(err)
	}
	for i := range placed {
		if err := Renames(t.Context(), tmp, placed[:i+1]); err != nil {
			t.Error(err)
		}
	}
	// When the whole disk is gone, nobody has deleted anything.
	if err := os.RemoveAll(root); err != nil {
		t.Fatal(err)
	}
	if err := Renames(t.Context(), tmp, placed); err == nil {
		t.Error("no error although the disk is gone")
	}
}
