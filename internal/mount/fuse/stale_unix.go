//go:build darwin || linux

package fusemount

import (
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
	if _, err := os.Stat(abs); err != nil && !os.IsNotExist(err) {
		log.Printf("fuse: detected stale mountpoint at %s (%v), attempting force unmount", abs, err)
		if runtime.GOOS == "darwin" {
			if exec.Command("umount", "-f", abs).Run() != nil {
				_ = exec.Command("diskutil", "unmount", "force", abs).Run()
			}
		} else {
			_ = detachMount(abs)
		}
	}
	if err := os.MkdirAll(abs, 0o755); err != nil {
		if runtime.GOOS == "darwin" {
			if exec.Command("umount", "-f", abs).Run() != nil {
				_ = exec.Command("diskutil", "unmount", "force", abs).Run()
			}
		} else {
			_ = detachMount(abs)
		}
		if err2 := os.MkdirAll(abs, 0o755); err2 != nil {
			return "", err2
		}
	}
	return abs, nil
}

// detachMount lazily unmounts mountPoint on Linux, which also works while it is in use or dead.
func detachMount(mountPoint string) error {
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
