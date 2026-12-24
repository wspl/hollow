//go:build unix

package dirsync

import (
	"path/filepath"
	"reflect"
	"syscall"
	"testing"
)

func TestBackupTellsAboutPipes(t *testing.T) {
	eachBackupMode(t, func(t *testing.T, b *backupTest) {
		if err := syscall.Mkfifo(filepath.Join(b.src, "pipe"), 0o600); err != nil {
			t.Fatal(err)
		}
		want := []SkippedPaths{{Rule: "not a file, folder, or symlink", From: "built in", Files: 1, Examples: []string{"pipe"}}}
		if rep := b.run(t); !reflect.DeepEqual(rep.Skipped, want) {
			t.Fatalf("skipped %+v", rep.Skipped)
		}
	})
}
