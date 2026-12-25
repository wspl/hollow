package dirsync

import (
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"unsafe"

	"golang.org/x/sys/windows"

	"github.com/wspl/hollow/internal/names"
)

const watchFilter = windows.FILE_NOTIFY_CHANGE_FILE_NAME | windows.FILE_NOTIFY_CHANGE_DIR_NAME |
	windows.FILE_NOTIFY_CHANGE_ATTRIBUTES | windows.FILE_NOTIFY_CHANGE_SIZE |
	windows.FILE_NOTIFY_CHANGE_LAST_WRITE | windows.FILE_NOTIFY_CHANGE_CREATION

type winWatch struct {
	root string
	h    watchHandler
	dir  windows.Handle
	stop windows.Handle // event that ends run
	done chan struct{}
}

func watchDir(root string, h watchHandler) (io.Closer, error) {
	vol := filepath.VolumeName(root)
	if strings.HasPrefix(vol, `\\`) {
		return nil, fmt.Errorf("%w on network shares", errNoFileEvents)
	}
	if p, err := windows.UTF16PtrFromString(vol + `\`); err != nil || windows.GetDriveType(p) == windows.DRIVE_REMOTE {
		return nil, fmt.Errorf("%w on network drives", errNoFileEvents)
	}
	p, err := windows.UTF16PtrFromString(root)
	if err != nil {
		return nil, err
	}
	dir, err := windows.CreateFile(p, windows.FILE_LIST_DIRECTORY,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE, nil,
		windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OVERLAPPED, 0)
	if err != nil {
		return nil, fmt.Errorf("watch %s: %w", root, err)
	}
	stop, err := windows.CreateEvent(nil, 1, 0, nil)
	if err != nil {
		_ = windows.CloseHandle(dir)
		return nil, err
	}
	w := &winWatch{root: root, h: h, dir: dir, stop: stop, done: make(chan struct{})}
	started := make(chan error, 1)
	go w.run(started)
	if err := <-started; err != nil {
		<-w.done
		_ = windows.CloseHandle(stop)
		return nil, fmt.Errorf("watch %s: %w", root, err)
	}
	return w, nil
}

func (w *winWatch) Close() error {
	_ = windows.SetEvent(w.stop)
	<-w.done
	return windows.CloseHandle(w.stop)
}

func (w *winWatch) run(started chan<- error) {
	defer close(w.done)
	defer windows.CloseHandle(w.dir)
	fail := func(err error) {
		if started != nil {
			started <- err
		} else {
			w.h.lost(err)
		}
	}
	ready, err := windows.CreateEvent(nil, 1, 0, nil)
	if err != nil {
		fail(err)
		return
	}
	defer windows.CloseHandle(ready)

	// The kernel keeps collecting events between two calls, in a buffer of this size.
	buf := make([]uint32, 256*1024/4)
	raw := unsafe.Slice((*byte)(unsafe.Pointer(&buf[0])), len(buf)*4)
	for {
		ov := &windows.Overlapped{HEvent: ready}
		if err := windows.ReadDirectoryChanges(w.dir, &raw[0], uint32(len(raw)), true, watchFilter, nil, ov, 0); err != nil {
			fail(err)
			return
		}
		if started != nil {
			started <- nil
			started = nil
		}
		which, err := windows.WaitForMultipleObjects([]windows.Handle{w.stop, ready}, false, windows.INFINITE)
		if err != nil || which == windows.WAIT_OBJECT_0 {
			_ = windows.CancelIoEx(w.dir, ov)
			var n uint32
			_ = windows.GetOverlappedResult(w.dir, ov, &n, true) // the kernel lets go of buf
			if err != nil {
				fail(err)
			}
			return
		}
		var n uint32
		if err := windows.GetOverlappedResult(w.dir, ov, &n, true); err != nil && !errors.Is(err, windows.ERROR_NOTIFY_ENUM_DIR) {
			fail(err)
			return
		}
		if n == 0 {
			w.h.changed("", true) // more events than the buffer holds
			continue
		}
		w.dispatch(raw[:n])
	}
}

func (w *winWatch) dispatch(raw []byte) {
	for {
		info := (*windows.FileNotifyInformation)(unsafe.Pointer(&raw[0]))
		name := windows.UTF16ToString(unsafe.Slice(&info.FileName, info.FileNameLength/2))
		// A directory that was moved away and back is still the same one, but its content may not be.
		w.event(name, info.Action == windows.FILE_ACTION_ADDED || info.Action == windows.FILE_ACTION_RENAMED_NEW_NAME)
		if info.NextEntryOffset == 0 {
			return
		}
		raw = raw[info.NextEntryOffset:]
	}
}

func (w *winWatch) event(name string, arrived bool) {
	// Either the long or the 8.3 name may be reported.
	if strings.Contains(name, "~") {
		if long, err := longPath(filepath.Join(w.root, name)); err == nil {
			if rel, err := filepath.Rel(w.root, long); err == nil {
				name = rel
			}
		} else {
			w.h.changed(names.FromDisk(filepath.ToSlash(name)), arrived)
			dir := filepath.Dir(name)
			if dir == "." {
				dir = ""
			}
			w.h.changed(names.FromDisk(filepath.ToSlash(dir)), true)
			return
		}
	}
	rel := names.FromDisk(filepath.ToSlash(name))
	if rel == FolderMarkerName || rel == stagingDirName || strings.HasPrefix(rel, stagingDirName+"/") {
		return
	}
	w.h.changed(rel, arrived)
}

func longPath(path string) (string, error) {
	p, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return "", err
	}
	buf := make([]uint16, windows.MAX_LONG_PATH)
	n, err := windows.GetLongPathName(p, &buf[0], uint32(len(buf)))
	if err != nil {
		return "", err
	}
	return windows.UTF16ToString(buf[:min(int(n), len(buf))]), nil
}

// hasExactName reports whether the last element of path is spelled as on disk. NTFS usually finds
// a file under any case, so after a rename from a.txt to A.txt both paths seem to exist.
func hasExactName(path string) bool {
	p, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return false
	}
	var data windows.Win32finddata
	h, err := windows.FindFirstFile(p, &data)
	if err != nil {
		return true
	}
	_ = windows.FindClose(h)
	return windows.UTF16ToString(data.FileName[:]) == filepath.Base(path)
}
