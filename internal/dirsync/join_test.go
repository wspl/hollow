package dirsync

import (
	"bytes"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	hsync "github.com/wspl/hollow/internal/sync"
)

// withZeros returns data of which some parts are zero, in areas of all sizes and at any offset, as in
// shared libraries, models, and disk images.
func withZeros(seed int64, size int) []byte {
	rng := rand.New(rand.NewSource(seed))
	b := make([]byte, size)
	_, _ = rng.Read(b)
	for off := 0; off < size; {
		off += rng.Intn(400 << 10)
		n := []int{100, 5000, 70 << 10, 300 << 10, 900 << 10}[rng.Intn(5)] + rng.Intn(5000)
		if off < size {
			clear(b[off:min(off+n, size)])
		}
		off += n
	}
	return b
}

// writeWithHoles writes data, leaving out the blocks of the given size that are zero.
func writeWithHoles(t *testing.T, path string, data []byte, block int) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := f.Truncate(int64(len(data))); err != nil {
		t.Fatal(err)
	}
	for off := 0; off < len(data); off += block {
		p := data[off:min(off+block, len(data))]
		if isAllZero(p) {
			continue
		}
		if _, err := f.WriteAt(p, int64(off)); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSameContentIsSplitAlikeWhateverItsHoles(t *testing.T) {
	split := func(path string, data []byte) []hsync.ExtentRef {
		exts, _, _, _, err := hashFileOnly(path, 0)
		if err != nil {
			t.Fatal(err)
		}
		got := make([]byte, len(data))
		for _, ex := range exts {
			copy(got[ex.FileOffset:], data[ex.FileOffset:ex.FileOffset+ex.Length])
		}
		if !bytes.Equal(got, data) {
			t.Fatal("something that is not zero was left out")
		}
		return exts
	}
	for seed := range int64(12) {
		data := withZeros(seed, 3<<20+int(seed)*12345)
		dir := t.TempDir()
		dense := filepath.Join(dir, "dense")
		mustWriteFile(t, dense, data)
		want := split(dense, data)
		for _, block := range []int{4 << 10, 16 << 10, 256 << 10} {
			p := filepath.Join(dir, "sparse")
			writeWithHoles(t, p, data, block)
			if got := split(p, data); !reflect.DeepEqual(got, want) {
				t.Fatalf("seed %d: with holes of %d KiB, the file is split into %d parts, not %d", seed, block>>10, len(got), len(want))
			}
		}
	}
}

func TestJoinWithTheSameFiles(t *testing.T) {
	files := map[string][]byte{
		"lib/libembree.so": withZeros(1, 5<<20),
		"lib/libquad.so":   withZeros(2, 2<<20),
		"disk.img":         append(make([]byte, 3<<20), 1),
		"zeros.bin":        make([]byte, 1<<20),
		"small.txt":        []byte("hello"),
		"empty":            nil,
	}
	join := func(l *vaultLab, dir string, chunkSize int64) *Manager {
		l.tweak = func(c *Config) { c.ChunkSize = chunkSize }
		return l.machine(dir, synced)
	}
	conflicts := func(dir string) (out []string) {
		_ = filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
			if err == nil && strings.Contains(d.Name(), "(conflict") {
				out = append(out, p)
			}
			return nil
		})
		return out
	}
	// How the file was split when it was stored: by this version, or by something else.
	for name, chunkSize := range map[string]int64{"split alike": 0, "split differently": 100 << 10} {
		t.Run(name, func(t *testing.T) {
			l := newVaultLab(t)
			a := t.TempDir()
			for rel, data := range files {
				writeWithHoles(t, filepath.Join(a, rel), data, 4<<10)
			}
			l.backup(join(l, a, chunkSize))

			for name, write := range map[string]func(dir string){
				"without holes": func(dir string) {
					for rel, data := range files {
						mustWriteFile(t, filepath.Join(dir, rel), data)
					}
				},
				"with other holes": func(dir string) {
					for rel, data := range files {
						writeWithHoles(t, filepath.Join(dir, rel), data, 64<<10)
					}
				},
				"synced earlier": func(dir string) { l.backup(join(l, dir, 0)) },
			} {
				dir := t.TempDir()
				write(dir)
				rep := l.backup(join(l, dir, 0))
				if rep.UploadedBytes != 0 || rep.LocalCreated != 0 || rep.LocalModified != 0 || len(conflicts(dir)) > 0 {
					t.Errorf("%s: uploaded %d bytes, created %d, modified %d, conflicts %v",
						name, rep.UploadedBytes, rep.LocalCreated, rep.LocalModified, conflicts(dir))
				}
				assertTreesEqual(t, "a", a, name, dir)
			}
		})
	}

	t.Run("a file that differs is still kept", func(t *testing.T) {
		l := newVaultLab(t)
		a, b := t.TempDir(), t.TempDir()
		ours, theirs := bytes.Clone(files["lib/libembree.so"]), files["lib/libembree.so"]
		ours[len(ours)-100] ^= 1
		mustWriteFile(t, filepath.Join(a, "lib.so"), theirs)
		mustWriteFile(t, filepath.Join(b, "lib.so"), ours)
		l.backup(join(l, a, 0))
		l.backup(join(l, b, 0))
		if got := conflicts(b); len(got) != 1 {
			t.Fatalf("conflicts %v", got)
		}

		// Whoever joins with both copies has nothing new.
		rep := l.backup(join(l, b, 0))
		if rep.UploadedBytes != 0 || rep.LocalCreated != 0 || len(conflicts(b)) != 1 {
			t.Fatalf("joined again: uploaded %d bytes, created %d, conflicts %v", rep.UploadedBytes, rep.LocalCreated, conflicts(b))
		}
		var found int
		for _, p := range append(conflicts(b), filepath.Join(b, "lib.so")) {
			if got, _ := os.ReadFile(p); bytes.Equal(got, ours) || bytes.Equal(got, theirs) {
				found++
			}
		}
		if found != 2 {
			t.Fatalf("%d of the 2 versions are left", found)
		}
	})
}

func TestTouchingAFileThatWasSplitDifferentlyIsNoChange(t *testing.T) {
	l := newVaultLab(t)
	dir := t.TempDir()
	p := filepath.Join(dir, "lib.so")
	data := withZeros(7, 4<<20)
	mustWriteFile(t, p, data)
	l.tweak = func(c *Config) { c.ChunkSize = 100 << 10 }
	m := l.machine(dir, synced)
	l.backup(m)
	m.cfg.ChunkSize = 0
	later := time.Now().Add(time.Minute)
	l.must(os.Chtimes(p, later, later))
	if rep := l.backup(m); rep.LocalModified != 0 {
		t.Error("a file that was only touched counts as modified")
	}
	data[3<<20] ^= 1
	l.must(os.WriteFile(p, data, 0o644))
	if rep := l.backup(m); rep.LocalModified != 1 {
		t.Error("a change was not noticed")
	}
}
