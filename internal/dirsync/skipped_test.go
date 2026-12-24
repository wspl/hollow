package dirsync

import (
	"bytes"
	"context"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"testing"
	"time"
)

// A backup left out an empty mural.tmp without a word, and a restore had one file less.
func TestBackupKeepsTemporaryFilesAndTellsWhatItSkips(t *testing.T) {
	eachBackupMode(t, func(t *testing.T, b *backupTest) {
		kept := []string{"mural.tmp", "a.swp", "b.swo", ".DS_Store", "Thumbs.db", "desktop.ini", "sub/other.tmp"}
		for _, p := range kept {
			write(t, b.src, p, "")
		}
		write(t, b.src, ".hollowignore", "*.log\n# a comment\nbuild/\n")
		for _, p := range []string{"~$letter.docx", ".~lock.table.ods#", "1.log", "2.log", "3.log", "sub/4.log", "build/x", "build/y", "sub/cache"} {
			write(t, b.src, p, "x")
		}
		b.fc.ExtraIgnore = []string{"sub/cache"}
		rep := b.run(t)
		dir := b.restore(t, rep.SnapshotID)
		for _, p := range append(kept, "notes", "live.sqlite", ".hollowignore") {
			if _, err := os.Stat(filepath.Join(dir, p)); err != nil {
				t.Error(err)
			}
		}
		for i := range rep.Skipped { // directories are read in any order
			if s := &rep.Skipped[i]; s.Rule == "*.log" {
				if len(s.Examples) != 3 {
					t.Errorf("examples %v", s.Examples)
				}
				s.Examples = nil
			}
		}
		if want := []SkippedPaths{
			{Rule: "*.log", From: ".hollowignore", Files: 4},
			{Rule: ".~lock.*", From: "built in", Files: 1, Examples: []string{".~lock.table.ods#"}},
			{Rule: "build", From: ".hollowignore", Folders: 1, Examples: []string{"build"}},
			{Rule: "sub/cache", From: "--ignore", Files: 1, Examples: []string{"sub/cache"}},
			{Rule: "~$*", From: "built in", Files: 1, Examples: []string{"~$letter.docx"}},
		}; !reflect.DeepEqual(rep.Skipped, want) {
			t.Errorf("skipped %+v\nwant %+v", rep.Skipped, want)
		}
		if rep := b.run(t); len(rep.Skipped) != 5 { // also when nothing has changed
			t.Errorf("then skipped %+v", rep.Skipped)
		}
	})
}

func TestSyncSkipsTemporaryFiles(t *testing.T) {
	b, _ := newPagesBackup(t)
	b.fc.Mode, b.fc.BackupPolicy, b.fc.SnapshotOnly = ModeBidirectional, "", false
	write(t, b.src, "notes", "v1")
	write(t, b.src, "mural.tmp", "")
	rep := b.run(t)
	want := []SkippedPaths{{Rule: "*.tmp", From: "built in", Files: 1, Examples: []string{"mural.tmp"}}}
	if rep.LocalCreated != 1 || !reflect.DeepEqual(rep.Skipped, want) {
		t.Fatalf("%d files, skipped %+v", rep.LocalCreated, rep.Skipped)
	}
}

func TestRestoreLeavesIdenticalFilesAlone(t *testing.T) {
	eachBackupMode(t, func(t *testing.T, b *backupTest) {
		r := rand.New(rand.NewSource(1))
		files := map[string][]byte{"empty": {}, "small": randomBytes(r, 100), "large": randomBytes(r, 9<<20), "holes": make([]byte, 6<<20), "zeros": make([]byte, 300<<10)}
		copy(files["holes"][1<<20:], randomBytes(r, 1<<20))
		for name, data := range files {
			writeSparse(t, filepath.Join(b.src, name), data)
		}
		b.run(t)
		large := files["large"] // with --snapshot-only, it is stored in pages from its first change on
		copy(large[5<<20:], randomBytes(r, pageSize))
		writeSparse(t, filepath.Join(b.src, "large"), large)
		snapshot := b.run(t).SnapshotID

		b.cfg.DataDir = t.TempDir() // a computer that has none of the files
		m, err := NewManager(b.cfg, b.cloud, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()
		dir := t.TempDir()
		restore := func(files int) *RestoreReport {
			t.Helper()
			rep, err := m.RestoreBackupSnapshot(context.Background(), snapshot, dir)
			if err != nil {
				t.Fatal(err)
			}
			if rep.RestoredFiles != files || rep.RestoredFiles+rep.UnchangedFiles != 7 {
				t.Fatalf("%d files restored and %d unchanged, want %d of 7 restored", rep.RestoredFiles, rep.UnchangedFiles, files)
			}
			return rep
		}
		check := func() {
			t.Helper()
			for name, want := range files {
				if got, err := os.ReadFile(filepath.Join(dir, name)); err != nil || !bytes.Equal(got, want) {
					t.Fatalf("%s is different (%v)", name, err)
				}
			}
		}
		first := restore(7)
		check()

		at := func(name string) time.Time {
			fi, err := os.Stat(filepath.Join(dir, name))
			if err != nil {
				t.Fatal(err)
			}
			return fi.ModTime()
		}
		saved := at("small")
		if err := os.Chtimes(filepath.Join(dir, "small"), time.Unix(1, 0), time.Unix(1, 0)); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(filepath.Join(dir, "small"), 0o600); err != nil {
			t.Fatal(err)
		}
		if again := restore(0); again.DownloadedBytes > first.DownloadedBytes/10 {
			t.Fatalf("%d bytes downloaded again, %d the first time", again.DownloadedBytes, first.DownloadedBytes)
		}
		if got := at("small"); !got.Equal(saved) {
			t.Fatalf("modified %v, want %v", got, saved)
		}
		if fi, err := os.Stat(filepath.Join(dir, "small")); err != nil || runtime.GOOS != "windows" && fi.Mode().Perm() != 0o644 {
			t.Fatalf("%v, %v", fi.Mode(), err)
		}

		// One byte is enough, also where the backup has a hole.
		for name, off := range map[string]int64{"small": 50, "large": 9<<20 - 1, "holes": 4 << 20, "zeros": 7} {
			f, err := os.OpenFile(filepath.Join(dir, name), os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			var p [1]byte
			if _, err := f.ReadAt(p[:], off); err != nil {
				t.Fatal(err)
			}
			p[0]++
			if _, err := f.WriteAt(p[:], off); err != nil {
				t.Fatal(err)
			}
			_ = f.Close()
		}
		write(t, dir, "empty", "not any more")
		restore(5)
		check()
	})
}
