//go:build linux && !cgofuse

package fusemount

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/wspl/hollow/internal/durable"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/names"
	"github.com/wspl/hollow/internal/vfs"
)

type Server struct {
	srv        *fuse.Server
	mountPoint string
	dev        uint64 // of the mounted file system
	over       bool   // on top of a dead one, see mountOver
}

func Available() bool { return true }

func Mount(mountPoint string, hfs *vfs.FS, opt Options) (*Server, error) {
	var err error
	mountPoint, err = prepareMountPoint(mountPoint)
	where := mountPoint
	var dead *deadMountError
	if errors.As(err, &dead) {
		// Some containers let nobody unmount anything, not even root. A new mount can go on top of it.
		fd, merr := mountOver(mountPoint, opt)
		if merr != nil {
			return nil, fmt.Errorf("%w (mounting on top of it fails, too: %v)", err, merr)
		}
		log.Printf("fuse: unmounting it fails (%v): mounting on top of it", dead.cause)
		where, err = fmt.Sprintf("/dev/fd/%d", fd), nil
	}
	if err != nil {
		return nil, err
	}
	root := &node{hfs: hfs, ino: 1}
	attrTO := 5 * time.Second
	entryTO := 5 * time.Second
	opts := &fs.Options{
		MountOptions: mountOptions(opt),
		AttrTimeout:  &attrTO,
		EntryTimeout: &entryTO,
	}
	srv, err := fs.Mount(where, root, opts)
	if err != nil {
		return nil, err
	}
	waitMountVisible(mountPoint, 5*time.Second)
	return &Server{srv: srv, mountPoint: mountPoint, dev: deviceOf(mountPoint), over: dead != nil}, nil
}

// mountOver mounts a new file system on top of a dead one and returns its connection. fusermount cannot do
// that, because it looks at the directory first. It takes root.
func mountOver(mountPoint string, opt Options) (int, error) {
	fd, err := syscall.Open("/dev/fuse", os.O_RDWR|syscall.O_CLOEXEC, 0)
	if err != nil {
		return -1, fmt.Errorf("/dev/fuse: %w", err)
	}
	mo := mountOptions(opt)
	data := []string{fmt.Sprintf("fd=%d,rootmode=%o,user_id=%d,group_id=%d,max_read=%d", fd, syscall.S_IFDIR, os.Geteuid(), os.Getegid(), mo.MaxWrite)}
	data = append(data, mo.Options...)
	if mo.AllowOther {
		data = append(data, "allow_other")
	}
	if err := syscall.Mount(mo.FsName, mountPoint, "fuse."+mo.Name, syscall.MS_NOSUID|syscall.MS_NODEV, strings.Join(data, ",")); err != nil {
		_ = syscall.Close(fd)
		return -1, err
	}
	return fd, nil
}

func deviceOf(path string) uint64 {
	var st syscall.Stat_t
	if syscall.Stat(path, &st) != nil {
		return 0
	}
	return st.Dev
}

func mountOptions(opt Options) fuse.MountOptions {
	mo := fuse.MountOptions{
		AllowOther:          opt.AllowOther,
		FsName:              "hollow",
		Name:                "hollow",
		MaxWrite:            1 << 20,
		MaxBackground:       64,
		CongestionThreshold: 48,
		Options:             opt.ExtraOpts,
	}
	if opt.AllowOther {
		// Without this the kernel leaves permission checks to the file system, which does none:
		// every user could read and change every file.
		mo.Options = append(slices.Clone(mo.Options), "default_permissions")
	}
	return mo
}

func (s *Server) Wait() { s.srv.Wait() }

func (s *Server) Unmount() error {
	if !s.over {
		return s.srv.Unmount()
	}
	if err := syscall.Unmount(s.mountPoint, 0); err != nil {
		return err
	}
	s.srv.Wait()
	return nil
}

// Detach takes the mount out of the directory tree even when programs still use it. Their open
// files go on working until this process exits. What else is mounted there by now stays.
func (s *Server) Detach() error {
	if deviceOf(s.mountPoint) != s.dev {
		return nil
	}
	return detachMount(s.mountPoint)
}

type node struct {
	fs.Inode
	hfs *vfs.FS
	ino int64
}

var (
	_ fs.NodeLookuper   = (*node)(nil)
	_ fs.NodeGetattrer  = (*node)(nil)
	_ fs.NodeReaddirer  = (*node)(nil)
	_ fs.NodeOpener     = (*node)(nil)
	_ fs.NodeCreater    = (*node)(nil)
	_ fs.NodeMkdirer    = (*node)(nil)
	_ fs.NodeUnlinker   = (*node)(nil)
	_ fs.NodeRmdirer    = (*node)(nil)
	_ fs.NodeRenamer    = (*node)(nil)
	_ fs.NodeLinker     = (*node)(nil)
	_ fs.NodeSymlinker  = (*node)(nil)
	_ fs.NodeReadlinker = (*node)(nil)
	_ fs.NodeSetattrer  = (*node)(nil)
	_ fs.NodeStatfser   = (*node)(nil)
	_ fs.NodeFsyncer    = (*node)(nil)
)

const readdirPageSize = 2048

func toErrno(err error) syscall.Errno {
	if err == nil {
		return 0
	}
	switch {
	case errors.Is(err, meta.ErrNotFound), errors.Is(err, os.ErrNotExist):
		return syscall.ENOENT
	case errors.Is(err, meta.ErrExists), errors.Is(err, os.ErrExist):
		return syscall.EEXIST
	case errors.Is(err, meta.ErrNotEmpty):
		return syscall.ENOTEMPTY
	case errors.Is(err, meta.ErrNotDir):
		return syscall.ENOTDIR
	case errors.Is(err, meta.ErrIsDir):
		return syscall.EISDIR
	case errors.Is(err, meta.ErrReadOnly):
		return syscall.EROFS
	case durable.NoSpace(err):
		return syscall.ENOSPC
	default:
		return syscall.EIO
	}
}

func fillAttr(n *meta.Inode, out *fuse.Attr) {
	out.Ino = uint64(n.Ino)
	out.Size = uint64(n.Size)
	out.Blocks = (uint64(n.Size) + 511) / 512
	out.Blksize = 65536
	mt := time.Unix(0, n.MtimeNS)
	ct := time.Unix(0, n.CtimeNS)
	out.SetTimes(&mt, &mt, &ct)
	out.Uid = uint32(os.Getuid())
	out.Gid = uint32(os.Getgid())
	switch n.Kind {
	case meta.KindDir:
		out.Mode = syscall.S_IFDIR | (n.Mode & 0o7777)
		out.Nlink = 2
	case meta.KindSymlink:
		out.Mode = syscall.S_IFLNK | 0o777
		out.Nlink = 1
	default:
		out.Mode = syscall.S_IFREG | (n.Mode & 0o7777)
		if n.Nlink > 0 {
			out.Nlink = uint32(n.Nlink)
		} else {
			out.Nlink = 1
		}
	}
}

func fuseFileMode(kind meta.InodeKind) uint32 {
	switch kind {
	case meta.KindDir:
		return syscall.S_IFDIR
	case meta.KindSymlink:
		return syscall.S_IFLNK
	default:
		return syscall.S_IFREG
	}
}

func (n *node) newChild(ctx context.Context, m *meta.Inode) *fs.Inode {
	stable := fs.StableAttr{
		Mode: fuseFileMode(m.Kind),
		Ino:  uint64(m.Ino),
	}
	return n.NewInode(ctx, &node{hfs: n.hfs, ino: m.Ino}, stable)
}

func (n *node) Getattr(ctx context.Context, f fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	m, err := n.hfs.GetAttr(n.ino)
	if err != nil {
		return toErrno(err)
	}
	fillAttr(m, &out.Attr)
	return 0
}

func (n *node) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	m, err := n.hfs.Lookup(n.ino, names.FromDisk(name))
	if err != nil {
		return nil, toErrno(err)
	}
	fillAttr(m, &out.Attr)
	return n.newChild(ctx, m), 0
}

type pagedDirStream struct {
	hfs       *vfs.FS
	parentIno int64
	afterName string
	buf       []meta.DirEntry
	idx       int
	done      bool
	fetchErr  error
}

func newPagedDirStream(hfs *vfs.FS, parentIno int64) (*pagedDirStream, syscall.Errno) {
	page, hasMore, err := hfs.ReadDirPage(parentIno, "", readdirPageSize)
	if err != nil {
		return nil, toErrno(err)
	}
	ds := &pagedDirStream{
		hfs:       hfs,
		parentIno: parentIno,
		buf:       page,
		done:      !hasMore,
	}
	if len(page) > 0 {
		ds.afterName = page[len(page)-1].Name
	}
	return ds, 0
}

func (s *pagedDirStream) HasNext() bool {
	if s.fetchErr != nil {
		return true
	}
	if s.idx < len(s.buf) {
		return true
	}
	if s.done {
		return false
	}
	page, hasMore, err := s.hfs.ReadDirPage(s.parentIno, s.afterName, readdirPageSize)
	if err != nil {
		s.fetchErr = err
		return true
	}
	if len(page) == 0 {
		s.done = true
		return false
	}
	s.buf = page
	s.idx = 0
	s.afterName = page[len(page)-1].Name
	if !hasMore {
		s.done = true
	}
	return true
}

func (s *pagedDirStream) Next() (fuse.DirEntry, syscall.Errno) {
	if s.fetchErr != nil {
		err := s.fetchErr
		s.fetchErr = nil
		s.done = true
		return fuse.DirEntry{}, toErrno(err)
	}
	e := s.buf[s.idx]
	s.idx++
	return fuse.DirEntry{
		Mode: fuseFileMode(e.Inode.Kind),
		Name: names.ToDisk(e.Name),
		Ino:  uint64(e.Inode.Ino),
	}, 0
}

func (s *pagedDirStream) Close() {
	s.buf = nil
	s.idx = 0
	s.done = true
}

func (n *node) Readdir(ctx context.Context) (fs.DirStream, syscall.Errno) {
	return newPagedDirStream(n.hfs, n.ino)
}

// Fsync handles both file fsync and directory fsyncdir (go-fuse routes FsyncDir here when
// the directory handle does not implement FileFsyncdirer).
func (n *node) Fsync(ctx context.Context, f fs.FileHandle, flags uint32) syscall.Errno {
	if fh, ok := f.(*fileHandle); ok && fh != nil {
		return fh.Fsync(ctx, flags)
	}
	return toErrno(n.hfs.SyncFile(n.ino))
}

func (n *node) Open(ctx context.Context, flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	isTrunc := (flags & syscall.O_TRUNC) != 0
	writable := isTrunc || flags&(syscall.O_WRONLY|syscall.O_RDWR|syscall.O_APPEND) != 0
	if writable && n.hfs.IsReadOnlyIno(n.ino) {
		return nil, 0, syscall.EROFS
	}
	if isTrunc {
		if err := n.hfs.Truncate(ctx, n.ino, 0); err != nil {
			return nil, 0, toErrno(err)
		}
	}
	// A file in the cloud is downloaded when it is changed, not when it is opened: many programs open files
	// for writing but only read them (sqlite3, duckdb, mmap). And the kernel leaves out O_TRUNC and truncates
	// the file afterwards, so that a file which is replaced would be downloaded first.
	if writable && !isTrunc {
		if cur, err := n.hfs.GetAttr(n.ino); err == nil && (cur.State == meta.StateCloudOnly || cur.State == meta.StateCachedClean) {
			n.hfs.RecordOpenAccess(n.ino)
			return &fileHandle{hfs: n.hfs, ino: n.ino, writable: true, lazyWrite: true}, fuse.FOPEN_KEEP_CACHE, 0
		}
	}
	if !writable {
		n.hfs.RecordOpenAccess(n.ino)
	}
	fh := &fileHandle{hfs: n.hfs, ino: n.ino, writable: writable}
	if writable {
		wh, err := n.hfs.OpenWrite(ctx, n.ino)
		if err != nil {
			return nil, 0, toErrno(err)
		}
		fh.wh = wh
	}
	return fh, fuse.FOPEN_KEEP_CACHE, 0
}

func (n *node) Create(ctx context.Context, name string, flags uint32, mode uint32, out *fuse.EntryOut) (*fs.Inode, fs.FileHandle, uint32, syscall.Errno) {
	m, err := n.hfs.CreateFile(n.ino, names.FromDisk(name), mode&0o7777)
	if errors.Is(err, meta.ErrExists) && flags&syscall.O_EXCL == 0 {
		m, err = n.hfs.Lookup(n.ino, names.FromDisk(name))
		if err == nil && flags&syscall.O_TRUNC != 0 {
			_ = n.hfs.Truncate(ctx, m.Ino, 0)
			m.Size = 0
		}
	}
	if err != nil {
		return nil, nil, 0, toErrno(err)
	}
	wh, err := n.hfs.OpenWrite(ctx, m.Ino)
	if err != nil {
		return nil, nil, 0, toErrno(err)
	}
	fillAttr(m, &out.Attr)
	fh := &fileHandle{hfs: n.hfs, ino: m.Ino, writable: true, wh: wh}
	return n.newChild(ctx, m), fh, fuse.FOPEN_KEEP_CACHE, 0
}

func (n *node) Mkdir(ctx context.Context, name string, mode uint32, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	m, err := n.hfs.Mkdir(n.ino, names.FromDisk(name), mode&0o7777)
	if err != nil {
		return nil, toErrno(err)
	}
	fillAttr(m, &out.Attr)
	return n.newChild(ctx, m), 0
}

func (n *node) Unlink(ctx context.Context, name string) syscall.Errno {
	return toErrno(n.hfs.Unlink(n.ino, names.FromDisk(name)))
}

func (n *node) Rmdir(ctx context.Context, name string) syscall.Errno {
	return toErrno(n.hfs.Rmdir(n.ino, names.FromDisk(name)))
}

func (n *node) Rename(ctx context.Context, name string, newParent fs.InodeEmbedder, newName string, flags uint32) syscall.Errno {
	np, ok := newParent.(*node)
	if !ok {
		return syscall.EINVAL
	}
	const renameNoReplace = 1
	if flags&^uint32(renameNoReplace) != 0 {
		return syscall.EINVAL
	}
	return toErrno(n.hfs.RenameEx(n.ino, names.FromDisk(name), np.ino, names.FromDisk(newName), (flags&renameNoReplace) != 0))
}

func (n *node) Link(ctx context.Context, target fs.InodeEmbedder, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	tn, ok := target.(*node)
	if !ok {
		return nil, syscall.EINVAL
	}
	m, err := n.hfs.Link(n.ino, names.FromDisk(name), tn.ino)
	if err != nil {
		return nil, toErrno(err)
	}
	fillAttr(m, &out.Attr)
	return n.newChild(ctx, m), 0
}

func (n *node) Symlink(ctx context.Context, target, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	m, err := n.hfs.Symlink(n.ino, names.FromDisk(name), names.FromDisk(target))
	if err != nil {
		return nil, toErrno(err)
	}
	fillAttr(m, &out.Attr)
	return n.newChild(ctx, m), 0
}

func (n *node) Readlink(ctx context.Context) ([]byte, syscall.Errno) {
	m, err := n.hfs.GetAttr(n.ino)
	if err != nil {
		return nil, toErrno(err)
	}
	return []byte(names.ToDisk(m.Target)), 0
}

func (n *node) Setattr(ctx context.Context, f fs.FileHandle, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	if sz, ok := in.GetSize(); ok {
		if fh, isFH := f.(*fileHandle); isFH && fh != nil {
			if sz == 0 && fh.isLazy() { // nothing of it has to be downloaded
				if err := n.hfs.Truncate(ctx, n.ino, 0); err != nil {
					return toErrno(err)
				}
			}
			wh, err := fh.ensureWrite(ctx)
			if err != nil {
				return toErrno(err)
			}
			if wh != nil {
				if err := wh.Truncate(int64(sz)); err != nil {
					return toErrno(err)
				}
			} else if err := n.hfs.Truncate(ctx, n.ino, int64(sz)); err != nil {
				return toErrno(err)
			}
		} else if err := n.hfs.Truncate(ctx, n.ino, int64(sz)); err != nil {
			return toErrno(err)
		}
	}
	var modePtr *uint32
	if m, ok := in.GetMode(); ok {
		v := m & 0o7777
		modePtr = &v
	}
	var mtimePtr *int64
	if mt, ok := in.GetMTime(); ok {
		v := mt.UnixNano()
		mtimePtr = &v
	}
	if modePtr != nil || mtimePtr != nil {
		if err := n.hfs.SetAttr(n.ino, modePtr, mtimePtr); err != nil {
			return toErrno(err)
		}
	}
	m, err := n.hfs.GetAttr(n.ino)
	if err != nil {
		return toErrno(err)
	}
	fillAttr(m, &out.Attr)
	return 0
}

func (n *node) Statfs(ctx context.Context, out *fuse.StatfsOut) syscall.Errno {
	const blockSize = 65536
	const totalBytes = 30 * 1024 * 1024 * 1024 * 1024 // 30 TiB virtual capacity
	out.Bsize = blockSize
	out.Frsize = blockSize
	out.Blocks = totalBytes / blockSize
	out.Bfree = (26 * 1024 * 1024 * 1024 * 1024) / blockSize
	out.Bavail = out.Bfree
	out.Files = 1_000_000_000
	out.Ffree = 999_000_000
	out.NameLen = 255
	return 0
}

type fileHandle struct {
	mu        sync.Mutex
	hfs       *vfs.FS
	ino       int64
	writable  bool
	lazyWrite bool
	wh        *vfs.WriteHandle
}

func (fh *fileHandle) isLazy() bool {
	fh.mu.Lock()
	defer fh.mu.Unlock()
	return fh.lazyWrite
}

func (fh *fileHandle) ensureWrite(ctx context.Context) (*vfs.WriteHandle, error) {
	fh.mu.Lock()
	defer fh.mu.Unlock()
	if fh.wh != nil {
		return fh.wh, nil
	}
	if !fh.lazyWrite {
		return nil, nil
	}
	wh, err := fh.hfs.OpenWrite(ctx, fh.ino)
	if err != nil {
		return nil, err
	}
	fh.wh = wh
	fh.lazyWrite = false
	return wh, nil
}

var (
	_ fs.FileReader   = (*fileHandle)(nil)
	_ fs.FileWriter   = (*fileHandle)(nil)
	_ fs.FileFlusher  = (*fileHandle)(nil)
	_ fs.FileFsyncer  = (*fileHandle)(nil)
	_ fs.FileReleaser = (*fileHandle)(nil)
)

func (fh *fileHandle) Read(ctx context.Context, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	fh.mu.Lock()
	wh := fh.wh
	fh.mu.Unlock()
	if wh != nil {
		n, err := wh.ReadAt(dest, off)
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, toErrno(err)
		}
		return fuse.ReadResultData(dest[:n]), 0
	}
	n, err := fh.hfs.ReadAt(ctx, fh.ino, dest, off)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, toErrno(err)
	}
	return fuse.ReadResultData(dest[:n]), 0
}

func (fh *fileHandle) Write(ctx context.Context, data []byte, off int64) (uint32, syscall.Errno) {
	wh, err := fh.ensureWrite(ctx)
	if err != nil {
		return 0, toErrno(err)
	}
	if wh != nil {
		n, err := wh.WriteAtContext(ctx, data, off)
		if err != nil {
			return uint32(n), toErrno(err)
		}
		return uint32(n), 0
	}
	n, err := fh.hfs.WriteAt(ctx, fh.ino, data, off)
	if err != nil {
		return uint32(n), toErrno(err)
	}
	return uint32(n), 0
}

func DriverName() string { return "fuse3" }

func (fh *fileHandle) Flush(ctx context.Context) syscall.Errno {
	fh.mu.Lock()
	wh := fh.wh
	fh.mu.Unlock()
	if wh != nil {
		return toErrno(wh.Flush())
	}
	return 0
}

func (fh *fileHandle) Fsync(ctx context.Context, flags uint32) syscall.Errno {
	fh.mu.Lock()
	wh := fh.wh
	fh.mu.Unlock()
	if wh != nil {
		return toErrno(wh.Sync())
	}
	return toErrno(fh.hfs.SyncFile(fh.ino))
}

func (fh *fileHandle) Release(ctx context.Context) syscall.Errno {
	fh.mu.Lock()
	wh := fh.wh
	fh.wh = nil
	fh.mu.Unlock()
	if wh != nil {
		return toErrno(wh.Close())
	}
	return 0
}
