package main

import (
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/filelock"
)

// hold uses the drive in dir as another process does.
func hold(t *testing.T, dir string) *filelock.Lock {
	t.Helper()
	l, err := filelock.Acquire(filepath.Join(dir, "mount.lock"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l
}

func TestMountWaitsForTheEndOfTheLastOne(t *testing.T) {
	dir := t.TempDir()
	old := hold(t, dir)
	const ends = 300 * time.Millisecond
	begin := time.Now()
	ended := make(chan error)
	go func() {
		time.Sleep(ends)
		ended <- old.Close()
	}()
	l, err := lockDataDir(dir, time.Minute, 0)
	if err := <-ended; err != nil {
		t.Fatal(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	if took := time.Since(begin); took < ends {
		t.Errorf("it did not wait: %v", took)
	}
	// It holds the lock now.
	if _, err := lockDataDir(dir, 100*time.Millisecond, time.Minute); err == nil || !strings.Contains(err.Error(), "still uses") {
		t.Errorf("a second one: %v", err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	hold(t, dir)
}

func TestDriveThatIsMountedCannotBeMountedAgain(t *testing.T) {
	dir := t.TempDir()
	hold(t, dir)
	ln, err := net.Listen("unix", sockPath(dir))
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	const patience = 200 * time.Millisecond // the old one can answer for a moment before it ends
	begin := time.Now()
	if _, err := lockDataDir(dir, time.Minute, patience); err == nil || !strings.Contains(err.Error(), "mounted already") {
		t.Errorf("%v", err)
	}
	if took := time.Since(begin); took < patience || took > 10*time.Second {
		t.Errorf("it took %v", took)
	}
}
