//go:build linux && !cgofuse

package fusemount

import (
	"bufio"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
	"github.com/wspl/hollow/internal/vfs"
)

func testFS(t *testing.T, base string) *vfs.FS {
	t.Helper()
	m, err := meta.Open(filepath.Join(base, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	c, err := cache.New(filepath.Join(base, "staging"), filepath.Join(base, "cache"), 4<<20)
	if err != nil {
		t.Fatal(err)
	}
	b, err := store.NewLocalDir(filepath.Join(base, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	hfs := vfs.New(vfs.DefaultConfig(), pack.DefaultConfig(), [32]byte{1}, m, c, b)
	t.Cleanup(hfs.Stop)
	return hfs
}

// TestServeUntilKilled is not a test: it is the process that dies in TestMountOverADeadOne.
func TestServeUntilKilled(t *testing.T) {
	base := os.Getenv("HOLLOW_TEST_MOUNT")
	if base == "" {
		t.Skip("only runs as a child process")
	}
	if _, err := Mount(filepath.Join(base, "mnt"), testFS(t, base), Options{}); err != nil {
		t.Fatal(err)
	}
	os.Stdout.WriteString("mounted\n")
	select {}
}

// The mount of a process that was killed is in the way of the next one, and containers can be made so that
// not even root may unmount it.
func TestMountOverADeadOne(t *testing.T) {
	if f, err := os.OpenFile("/dev/fuse", os.O_RDWR, 0); err != nil {
		t.Skip(err)
	} else {
		_ = f.Close()
	}
	base := t.TempDir()
	mnt := filepath.Join(base, "mnt")
	cmd := exec.Command(os.Args[0], "-test.run=^TestServeUntilKilled$")
	cmd.Env = append(os.Environ(), "HOLLOW_TEST_MOUNT="+base)
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	line, _ := bufio.NewReader(out).ReadString('\n')
	_ = cmd.Process.Kill()
	_ = cmd.Wait()
	if line != "mounted\n" {
		t.Skipf("this machine cannot mount: %q", line)
	}
	detach := detachMount
	t.Cleanup(func() { _ = detach(mnt) })
	if err := probe(mnt); !isDeadMount(err) {
		t.Fatalf("it gives %v", err)
	}

	hfs := testFS(t, filepath.Join(base))
	detachMount = func(string) error { return errors.New("operation not permitted") }
	srv, err := Mount(mnt, hfs, Options{})
	if os.Geteuid() != 0 {
		detachMount = detach
		if err == nil || !strings.Contains(err.Error(), "left from a mount that has died") {
			t.Errorf("the error is %v", err)
		}
		t.Skip("only root can mount on top of it")
	}
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(mnt, "file"), []byte("data"), 0o644); err != nil {
		t.Error(err)
	}
	if got, err := os.ReadFile(filepath.Join(mnt, "file")); err != nil || string(got) != "data" {
		t.Errorf("read %q, %v", got, err)
	}
	detachMount = detach
	if err := srv.Unmount(); err != nil {
		t.Fatal(err)
	}
	if err := probe(mnt); !isDeadMount(err) {
		t.Errorf("below it is %v", err)
	}

	// Usually it is taken away.
	srv, err = Mount(mnt, hfs, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if srv.over {
		t.Error("on top again")
	}
	if err := srv.Unmount(); err != nil {
		t.Error(err)
	}
}
