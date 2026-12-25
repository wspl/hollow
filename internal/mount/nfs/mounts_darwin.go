package nfsmount

import (
	"fmt"
	"log"
	"net"
	"os/exec"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

// mounts lists what is mounted without asking the file systems themselves, one of which may be dead.
func mounts() ([]unix.Statfs_t, error) {
	n, err := unix.Getfsstat(nil, unix.MNT_NOWAIT)
	if err != nil {
		return nil, err
	}
	buf := make([]unix.Statfs_t, n+8)
	if n, err = unix.Getfsstat(buf, unix.MNT_NOWAIT); err != nil {
		return nil, err
	}
	return buf[:n], nil
}

// isGone reports that the export is not mounted any more.
func isGone(export string) (bool, error) {
	all, err := mounts()
	if err != nil {
		return false, err
	}
	for i := range all {
		if unix.ByteSliceToString(all[i].Mntfromname[:]) == "localhost:"+export {
			return false, nil
		}
	}
	return true, nil
}

// detachDead removes a mount of ours at mountPoint whose process was killed. Nothing can be mounted
// there otherwise, and every program that looks at it hangs.
func detachDead(mountPoint string) {
	all, err := mounts()
	if err != nil {
		return
	}
	for i := range all {
		from := unix.ByteSliceToString(all[i].Mntfromname[:])
		on := unix.ByteSliceToString(all[i].Mntonname[:])
		if !strings.HasPrefix(from, "localhost:/") || on != mountPoint && on != "/private"+mountPoint {
			continue
		}
		port := mountedPort(on)
		if port == "" {
			continue
		}
		if c, err := net.DialTimeout("tcp", "127.0.0.1:"+port, time.Second); err == nil {
			_ = c.Close()
			continue
		}
		log.Printf("nfs: the process behind %s is gone, unmounting it", on)
		if out, err := exec.Command("umount", "-f", on).CombinedOutput(); err != nil {
			log.Printf("nfs: %v", fmt.Errorf("umount -f %s: %w: %s", on, err, strings.TrimSpace(string(out))))
		}
	}
}

// mountedPort returns the port of the server that is mounted at path.
func mountedPort(path string) string {
	out, err := exec.Command("nfsstat", "-m", path).Output()
	if err != nil {
		return ""
	}
	_, rest, ok := strings.Cut(string(out), ",port=")
	if !ok {
		return ""
	}
	end := strings.IndexFunc(rest, func(r rune) bool { return r < '0' || r > '9' })
	if end < 0 {
		end = len(rest)
	}
	return rest[:end]
}
