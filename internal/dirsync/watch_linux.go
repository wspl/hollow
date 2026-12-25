package dirsync

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"unsafe"

	"golang.org/x/sys/unix"

	"github.com/wspl/hollow/internal/names"
)

const inotifyMask = unix.IN_CREATE | unix.IN_DELETE | unix.IN_MOVED_FROM | unix.IN_MOVED_TO |
	unix.IN_MODIFY | unix.IN_CLOSE_WRITE | unix.IN_ATTRIB | unix.IN_DELETE_SELF | unix.IN_MOVE_SELF |
	unix.IN_ONLYDIR | unix.IN_DONT_FOLLOW | unix.IN_EXCL_UNLINK

// Other machines, or a program behind FUSE, can change these without an inotify event here.
var remoteFilesystems = map[int64]string{
	0x6969:     "nfs",
	0x517B:     "smb",
	0xFF534D42: "cifs",
	0xFE534D42: "smb2",
	0x65735546: "fuse",
	0x01021997: "9p",
	0x00C36400: "ceph",
	0x5346414F: "afs",
	0x0BD00BD0: "lustre",
	0x786F4256: "vboxsf",
	0xBACBACBC: "vmhgfs",
}

type inotifyWatch struct {
	f    *os.File
	fd   int
	root string
	h    watchHandler
	dirs map[int32]string // watch descriptor -> directory
	wds  map[string]int32
}

func watchDir(root string, h watchHandler) (io.Closer, error) {
	root, err := filepath.EvalSymlinks(root)
	if err != nil {
		return nil, err
	}
	var st unix.Statfs_t
	if err := unix.Statfs(root, &st); err != nil {
		return nil, err
	}
	if name, remote := remoteFilesystems[int64(st.Type)&0xFFFFFFFF]; remote {
		return nil, fmt.Errorf("%w on %s", errNoFileEvents, name)
	}
	fd, err := unix.InotifyInit1(unix.IN_CLOEXEC | unix.IN_NONBLOCK)
	if err != nil {
		return nil, fmt.Errorf("inotify: %w", err)
	}
	w := &inotifyWatch{
		f: os.NewFile(uintptr(fd), "inotify"), fd: fd, root: root, h: h,
		dirs: make(map[int32]string), wds: make(map[string]int32),
	}
	if err := w.add(""); err != nil {
		_ = w.f.Close()
		return nil, err
	}
	go w.run()
	return w.f, nil
}

// add watches rel and every directory below it. The watch on a directory exists before its content
// is listed, so a directory created meanwhile shows up in at least one of the two.
func (w *inotifyWatch) add(rel string) error {
	if rel == stagingDirName || rel != "" && w.h.skip != nil && w.h.skip(rel) {
		return nil
	}
	abs := names.Join(w.root, rel)
	wd, err := unix.InotifyAddWatch(w.fd, abs, inotifyMask)
	if err != nil {
		switch {
		case rel != "" && (errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ENOTDIR) || errors.Is(err, unix.EACCES)):
			return nil // gone again, replaced by a file, or unreadable; the scan reports the latter
		case errors.Is(err, unix.ENOSPC):
			return fmt.Errorf("inotify: too many directories for this machine's limit, raise fs.inotify.max_user_watches: %w", err)
		}
		return fmt.Errorf("inotify: watch %s: %w", abs, err)
	}
	if old, ok := w.dirs[int32(wd)]; ok && old != rel {
		delete(w.wds, old)
	}
	w.dirs[int32(wd)] = rel
	w.wds[rel] = int32(wd)

	entries, err := os.ReadDir(abs)
	if err != nil {
		return nil // as above
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		if err := w.add(joinRel(rel, names.FromDisk(e.Name()))); err != nil {
			return err
		}
	}
	return nil
}

// drop stops watching rel and everything below it, after it was moved away.
func (w *inotifyWatch) drop(rel string) {
	for dir, wd := range w.wds {
		if dir == rel || strings.HasPrefix(dir, rel+"/") {
			_, _ = unix.InotifyRmWatch(w.fd, uint32(wd))
			delete(w.wds, dir)
			delete(w.dirs, wd)
		}
	}
}

func (w *inotifyWatch) run() {
	buf := make([]byte, 64*1024)
	for {
		n, err := w.f.Read(buf)
		if err != nil {
			if !errors.Is(err, os.ErrClosed) {
				_ = w.f.Close()
				w.h.lost(err)
			}
			return
		}
		for off := 0; off+unix.SizeofInotifyEvent <= n; {
			ev := (*unix.InotifyEvent)(unsafe.Pointer(&buf[off]))
			name := buf[off+unix.SizeofInotifyEvent:][:ev.Len]
			off += unix.SizeofInotifyEvent + int(ev.Len)
			if err := w.handle(ev.Wd, ev.Mask, strings.TrimRight(string(name), "\x00")); err != nil {
				_ = w.f.Close()
				w.h.lost(err)
				return
			}
		}
	}
}

func (w *inotifyWatch) handle(wd int32, mask uint32, name string) error {
	if mask&unix.IN_Q_OVERFLOW != 0 {
		// Directories may have come and gone unseen, so the watches need a fresh start as well.
		if err := w.add(""); err != nil {
			return err
		}
		w.h.changed("", true)
		return nil
	}
	dir, known := w.dirs[wd]
	if !known {
		return nil // moved away or deleted; reported through its parent
	}
	if mask&unix.IN_IGNORED != 0 {
		delete(w.dirs, wd)
		if w.wds[dir] == wd {
			delete(w.wds, dir)
		}
		if dir == "" {
			return errors.New("inotify: the synced folder was deleted or unmounted")
		}
		return nil
	}
	if name == "" {
		if dir == "" && mask&(unix.IN_MOVE_SELF|unix.IN_DELETE_SELF) != 0 {
			return errors.New("inotify: the synced folder was moved or deleted")
		}
		w.h.changed(dir, false)
		return nil
	}
	rel := joinRel(dir, names.FromDisk(name))
	if rel == stagingDirName || rel == FolderMarkerName {
		return nil
	}
	isDir := mask&unix.IN_ISDIR != 0
	if isDir && mask&unix.IN_MOVED_FROM != 0 {
		w.drop(rel)
	}
	arrived := isDir && mask&(unix.IN_CREATE|unix.IN_MOVED_TO) != 0
	if _, watched := w.wds[rel]; isDir && !watched && mask&unix.IN_ATTRIB != 0 {
		arrived = true // it could not be read until now
	}
	if arrived {
		if err := w.add(rel); err != nil {
			return err
		}
	}
	w.h.changed(rel, arrived)
	return nil
}

// hasExactName reports whether the last element of path is spelled as on disk. Linux filesystems
// distinguish case, so a path that exists always is.
func hasExactName(string) bool { return true }
