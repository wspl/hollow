//go:build darwin || linux

package fusemount

import (
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"
)

// prepareMountPoint resolves symlinked parents (e.g. /tmp -> /private/tmp on macOS)
// and automatically force-unmounts a dead/stale FUSE/FSKit mountpoint left behind by a SIGKILL crash.
func prepareMountPoint(mountPoint string) (string, error) {
	abs, err := filepath.Abs(mountPoint)
	if err != nil {
		return "", err
	}
	parent := filepath.Dir(abs)
	if realParent, err := filepath.EvalSymlinks(parent); err == nil {
		abs = filepath.Join(realParent, filepath.Base(abs))
	}
	var detachErr error
	detach := func() {
		if runtime.GOOS == "darwin" {
			if detachErr = exec.Command("umount", "-f", abs).Run(); detachErr != nil {
				detachErr = exec.Command("diskutil", "unmount", "force", abs).Run()
			}
		} else {
			detachErr = detachMount(abs)
		}
	}
	if err := probe(abs); err != nil && !os.IsNotExist(err) {
		log.Printf("fuse: %s is left from a mount that has died (%v): unmounting it", abs, err)
		detach()
		if isDeadMount(probe(abs)) {
			return abs, &deadMountError{abs, detachErr}
		}
	}
	if err := os.MkdirAll(abs, 0o755); err != nil {
		detach()
		if err2 := os.MkdirAll(abs, 0o755); err2 != nil {
			return "", err2
		}
	}
	return abs, nil
}

// probe asks the file system about itself. The kernel answers a stat for some seconds after it has died.
func probe(path string) error {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return &os.PathError{Op: "statfs", Path: path, Err: err}
	}
	_, err := os.Stat(path)
	return err
}

// deadMountError says that a mountpoint is left from a process that has died, and cannot be unmounted.
type deadMountError struct {
	path  string
	cause error
}

func (e *deadMountError) Error() string {
	return fmt.Sprintf("%s is left from a mount that has died, and unmounting it fails: %v. Unmount it as root, or choose another directory", e.path, e.cause)
}

func isDeadMount(err error) bool {
	return errors.Is(err, syscall.ENOTCONN) || errors.Is(err, syscall.ECONNABORTED)
}

// detachMount lazily unmounts mountPoint on Linux, which also works while it is in use or dead.
var detachMount = func(mountPoint string) error {
	if exec.Command("fusermount3", "-uz", mountPoint).Run() == nil {
		return nil
	}
	if out, err := exec.Command("umount", "-l", mountPoint).CombinedOutput(); err != nil {
		return fmt.Errorf("%w: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}

// waitMountVisible waits until the kernel VFS actually exposes the new mount at mountPoint
// (stat(mountPoint).Dev != stat(parent).Dev), avoiding the brief race between FUSE_INIT and
// VFS visibility on macOS FSKit.
func waitMountVisible(mountPoint string, timeout time.Duration) {
	parentSt, err := os.Stat(filepath.Dir(mountPoint))
	if err != nil {
		return
	}
	parentSys, ok := parentSt.Sys().(*syscall.Stat_t)
	if !ok {
		return
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		st, err := os.Stat(mountPoint)
		if err == nil {
			if sys, ok := st.Sys().(*syscall.Stat_t); ok && sys.Dev != parentSys.Dev {
				return
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
}
