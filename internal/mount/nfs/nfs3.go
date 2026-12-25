package nfsmount

import (
	"context"
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"io"
	"log"
	"math"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/wspl/hollow/internal/durable"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/names"
	"github.com/wspl/hollow/internal/vfs"
)

// This file is NFS version 3 (RFC 1813): its procedures, carried out on a vfs.FS.

const (
	progNFS   = 100003
	progMount = 100005

	rootIno = 1

	nfsOK          = 0
	nfsPerm        = 1
	nfsNoEnt       = 2
	nfsIO          = 5
	nfsAccess      = 13
	nfsExist       = 17
	nfsNotDir      = 20
	nfsIsDir       = 21
	nfsInval       = 22
	nfsFBig        = 27
	nfsNoSpace     = 28
	nfsReadOnly    = 30
	nfsNameTooLong = 63
	nfsNotEmpty    = 66
	nfsStale       = 70
	nfsBadHandle   = 10001
	nfsNotSync     = 10002
	nfsBadCookie   = 10003
	nfsNotSupp     = 10004
	nfsTooSmall    = 10005

	maxNameLen = 255
	maxPathLen = 4096
)

type status uint32

// statusOf is the answer to a call that failed with err. A handle stays valid until its file is gone, a
// name can be missing at any time; byHandle tells the two apart.
func statusOf(err error, byHandle bool) status {
	var st status
	switch {
	case err == nil:
		return nfsOK
	case errors.As(err, &st):
		return st
	case errors.Is(err, meta.ErrNotFound), errors.Is(err, os.ErrNotExist):
		if byHandle {
			return nfsStale
		}
		return nfsNoEnt
	case errors.Is(err, meta.ErrExists), errors.Is(err, os.ErrExist):
		return nfsExist
	case errors.Is(err, meta.ErrNotEmpty):
		return nfsNotEmpty
	case errors.Is(err, meta.ErrNotDir):
		return nfsNotDir
	case errors.Is(err, meta.ErrIsDir):
		return nfsIsDir
	case errors.Is(err, meta.ErrReadOnly):
		return nfsReadOnly
	case durable.NoSpace(err):
		return nfsNoSpace
	}
	return nfsIO
}

func (s status) Error() string { return "nfs status" }

// nfs3 answers NFS calls.
type nfs3 struct {
	fs         *vfs.FS
	uid, gid   uint32
	allowOther bool
	secret     [8]byte // in every file handle, so that nobody can make one up
	verifier   [8]byte // changes when unsynced writes may have been lost, which is when this process ends

	writers writers
	listing listing

	mu        sync.Mutex
	exclusive map[int64][8]byte // files created exclusively, to recognize a repeated call
}

func (s *nfs3) handle(ino int64) []byte {
	h := make([]byte, 0, 16)
	h = binary.BigEndian.AppendUint64(h, uint64(ino))
	return append(h, s.secret[:]...)
}

func (s *nfs3) inode(r *xdrReader) (int64, error) {
	h := r.opaque(64)
	if len(h) != 16 || subtle.ConstantTimeCompare(h[8:], s.secret[:]) != 1 {
		return 0, status(nfsBadHandle)
	}
	return int64(binary.BigEndian.Uint64(h)), nil
}

func (s *nfs3) node(r *xdrReader) (*meta.Inode, error) {
	ino, err := s.inode(r)
	if err != nil {
		return nil, err
	}
	n, err := s.fs.GetAttr(ino)
	if err != nil {
		return nil, status(statusOf(err, true))
	}
	return n, nil
}

func name(r *xdrReader) (string, error) {
	b := r.opaque(maxPathLen)
	switch {
	case r.bad:
		return "", nil // the caller checks that
	case len(b) == 0:
		return "", status(nfsInval)
	case len(b) > maxNameLen:
		return "", status(nfsNameTooLong)
	}
	return names.FromDisk(string(b)), nil
}

const (
	mayRead  = 4
	mayWrite = 2
	mayExec  = 1
)

func (s *nfs3) owns(c caller) bool { return c.known && (c.uid == s.uid || c.uid == 0) }

// allowed returns what c may do with n, as the permission bits of one class.
func (s *nfs3) allowed(c caller, n *meta.Inode) uint32 {
	mode := n.Mode
	switch {
	case c.known && c.uid == 0:
		bits := uint32(mayRead | mayWrite)
		if n.Kind == meta.KindDir || mode&0o111 != 0 {
			bits |= mayExec
		}
		return bits
	case s.owns(c):
		return mode >> 6 & 7
	case !s.allowOther:
		return 0
	case c.known && c.inGroup(s.gid):
		return mode >> 3 & 7
	}
	return mode & 7
}

// check lets the owner through whatever the permissions are: the kernel looked at them when the file was
// opened, and they may have changed since.
func (s *nfs3) check(c caller, n *meta.Inode, want uint32) error {
	if s.owns(c) || s.allowed(c, n)&want == want {
		return nil
	}
	return status(nfsAccess)
}

func putTime(w *xdrWriter, ns int64) {
	ns = max(ns, 0)
	w.u32(uint32(min(ns/1e9, math.MaxUint32)))
	w.u32(uint32(ns % 1e9))
}

func getTime(r *xdrReader) int64 {
	sec, nsec := int64(r.u32()), int64(r.u32())
	return sec*1e9 + min(nsec, 999_999_999)
}

func (s *nfs3) putAttr(w *xdrWriter, n *meta.Inode) {
	kind, mode, links := uint32(1), n.Mode&0o7777, max(uint32(n.Nlink), 1)
	switch n.Kind {
	case meta.KindDir:
		kind, links = 2, 2
	case meta.KindSymlink:
		kind, mode = 5, 0o777
	}
	w.u32(kind)
	w.u32(mode)
	w.u32(links)
	w.u32(s.uid)
	w.u32(s.gid)
	w.u64(uint64(n.Size))
	w.u64(uint64(n.Size+511) &^ 511) // used
	w.u64(0)                         // device numbers
	w.u64(0x686f6c6c6f77)            // file system
	w.u64(uint64(n.Ino))
	putTime(w, n.MtimeNS) // there is no access time
	putTime(w, n.MtimeNS)
	putTime(w, n.CtimeNS)
}

func (s *nfs3) putPostAttr(w *xdrWriter, n *meta.Inode) {
	w.bool(n != nil)
	if n != nil {
		s.putAttr(w, n)
	}
}

// putChange tells the state of a file or directory before and after a call, which spares the client from
// taking its own change for someone else's.
func (s *nfs3) putChange(w *xdrWriter, before *meta.Inode, ino int64) {
	w.bool(before != nil)
	if before != nil {
		w.u64(uint64(before.Size))
		putTime(w, before.MtimeNS)
		putTime(w, before.CtimeNS)
	}
	after, err := s.fs.GetAttr(ino)
	if err != nil {
		after = nil
	}
	s.putPostAttr(w, after)
}

type newAttr struct {
	mode  *uint32
	size  *int64
	mtime *int64
}

func readNewAttr(r *xdrReader) (a newAttr) {
	if r.bool() {
		mode := r.u32() & 0o7777
		a.mode = &mode
	}
	if r.bool() { // Everything belongs to the user who has mounted the drive.
		r.u32()
	}
	if r.bool() {
		r.u32()
	}
	if r.bool() {
		size := int64(min(r.u64(), math.MaxInt64))
		a.size = &size
	}
	if r.u32() == 2 {
		getTime(r)
	}
	switch r.u32() {
	case 1:
		now := time.Now().UnixNano()
		a.mtime = &now
	case 2:
		t := getTime(r)
		a.mtime = &t
	}
	return a
}

func (s *nfs3) apply(ctx context.Context, n *meta.Inode, a newAttr) error {
	if a.size != nil {
		if n.Kind != meta.KindFile {
			return meta.ErrIsDir
		}
		if err := s.writers.truncate(ctx, n.Ino, *a.size); err != nil {
			return err
		}
	}
	return s.fs.SetAttr(n.Ino, a.mode, a.mtime)
}

// serve carries out one call and writes its result to w.
func (s *nfs3) serve(ctx context.Context, call *rpcCall, w *xdrWriter) uint32 {
	r, start := &call.args, len(w.b)
	procedures := [...]func(context.Context, caller, *xdrReader, *xdrWriter) error{
		1: s.getAttr, 2: s.setAttr, 3: s.lookup, 4: s.access, 5: s.readLink, 6: s.read, 7: s.write,
		8: s.create, 9: s.mkdir, 10: s.symlink, 11: s.mknod, 12: s.remove, 13: s.rmdir, 14: s.rename,
		15: s.link, 16: s.readDir, 17: s.readDirPlus, 18: s.fsStat, 19: s.fsInfo, 20: s.pathConf, 21: s.commit,
	}
	if call.proc == 0 {
		return acceptSuccess
	}
	if int(call.proc) >= len(procedures) {
		return acceptProcUnavail
	}
	w.u32(nfsOK)
	err := procedures[call.proc](ctx, call.from, r, w)
	if r.bad {
		return acceptGarbageArgs
	}
	if err != nil {
		st := statusOf(err, false)
		if st == nfsIO {
			log.Printf("nfs: procedure %d: %v", call.proc, err)
		}
		// What follows the status of a failed call is optional: attributes that are left out.
		w.b = w.b[:start]
		w.u32(uint32(st))
		empty := map[uint32]int{1: 0, 2: 2, 7: 2, 8: 2, 9: 2, 10: 2, 11: 2, 12: 2, 13: 2, 14: 4, 15: 3, 21: 2}
		n, ok := empty[call.proc]
		if !ok {
			n = 1
		}
		for range n {
			w.bool(false)
		}
	}
	return acceptSuccess
}

func (s *nfs3) getAttr(_ context.Context, c caller, r *xdrReader, w *xdrWriter) error {
	n, err := s.node(r)
	if err != nil {
		return err
	}
	if !s.owns(c) && !s.allowOther && n.Ino != rootIno {
		return status(nfsAccess)
	}
	s.putAttr(w, n)
	return nil
}

func (s *nfs3) setAttr(ctx context.Context, c caller, r *xdrReader, w *xdrWriter) error {
	n, err := s.node(r)
	a := readNewAttr(r)
	guarded := r.bool()
	var ctime int64
	if guarded {
		ctime = getTime(r)
	}
	if err != nil || r.bad {
		return err
	}
	if !s.owns(c) {
		// Whoever may write may also truncate, and set the time to now.
		if a.mode != nil {
			return status(nfsPerm)
		}
		if err := s.check(c, n, mayWrite); err != nil {
			return err
		}
	}
	if guarded && ctime != n.CtimeNS {
		return status(nfsNotSync)
	}
	if err := s.apply(ctx, n, a); err != nil {
		return status(statusOf(err, true))
	}
	s.putChange(w, n, n.Ino)
	return nil
}

func (s *nfs3) lookup(_ context.Context, c caller, r *xdrReader, w *xdrWriter) error {
	dir, err := s.node(r)
	file, nerr := name(r)
	if err = errors.Join(err, nerr); err != nil || r.bad {
		return err
	}
	if dir.Kind != meta.KindDir {
		return meta.ErrNotDir
	}
	if err := s.check(c, dir, mayExec); err != nil {
		return err
	}
	n := dir
	switch file {
	case ".":
	case "..":
		n, err = s.fs.GetAttr(s.parent(dir.Ino))
	default:
		n, err = s.fs.Lookup(dir.Ino, file)
	}
	if err != nil {
		return err
	}
	w.opaque(s.handle(n.Ino))
	s.putPostAttr(w, n)
	s.putPostAttr(w, dir)
	return nil
}

func (s *nfs3) parent(ino int64) int64 {
	if p, _, err := s.fs.Meta().LookupParentOf(ino); err == nil && ino != rootIno && p > 0 {
		return p
	}
	return rootIno
}

func (s *nfs3) access(_ context.Context, c caller, r *xdrReader, w *xdrWriter) error {
	n, err := s.node(r)
	asked := r.u32()
	if err != nil {
		return err
	}
	const (
		read, lookup, modify, extend, remove, execute = 1, 2, 4, 8, 16, 32
	)
	var may uint32
	bits := s.allowed(c, n)
	if bits&mayRead != 0 {
		may |= read
	}
	if bits&mayWrite != 0 && !s.fs.IsReadOnlyIno(n.Ino) {
		may |= modify | extend
		if n.Kind == meta.KindDir {
			may |= remove
		}
	}
	if bits&mayExec != 0 {
		if n.Kind == meta.KindDir {
			may |= lookup
		} else {
			may |= execute
		}
	}
	s.putPostAttr(w, n)
	w.u32(asked & may)
	return nil
}

func (s *nfs3) readLink(_ context.Context, c caller, r *xdrReader, w *xdrWriter) error {
	n, err := s.node(r)
	if err != nil {
		return err
	}
	if n.Kind != meta.KindSymlink {
		return status(nfsInval)
	}
	if err := s.check(c, n, mayRead); err != nil {
		return err
	}
	s.putPostAttr(w, n)
	w.opaque([]byte(names.ToDisk(n.Target)))
	return nil
}

func (s *nfs3) read(ctx context.Context, c caller, r *xdrReader, w *xdrWriter) error {
	n, err := s.node(r)
	off, count := r.u64(), min(r.u32(), transferSize)
	if err != nil || r.bad {
		return err
	}
	if n.Kind != meta.KindFile {
		return meta.ErrIsDir
	}
	// A program can be read by running it.
	if err := s.check(c, n, mayRead); err != nil {
		if err := s.check(c, n, mayExec); err != nil {
			return err
		}
	}
	if off >= uint64(n.Size) {
		count = 0
	} else {
		count = uint32(min(uint64(count), uint64(n.Size)-off))
	}
	if off == 0 {
		s.fs.RecordOpenAccess(n.Ino)
	}
	s.putPostAttr(w, n)
	at := len(w.b)
	head := at + 12
	if need := head + int(count) + 3; cap(w.b) < need {
		w.b = append(make([]byte, 0, need), w.b...)
	}
	got := 0
	for data := w.b[head : head+int(count)]; got < len(data); {
		m, err := s.fs.ReadAt(ctx, n.Ino, data[got:], int64(off)+int64(got))
		got += m
		if errors.Is(err, io.EOF) || err == nil && m == 0 {
			break
		}
		if err != nil {
			return status(statusOf(err, true))
		}
	}
	w.u32(uint32(got))
	w.bool(off+uint64(got) >= uint64(n.Size))
	w.u32(uint32(got))
	w.b = w.b[:head+got]
	w.pad(got)
	return nil
}

func (s *nfs3) write(ctx context.Context, c caller, r *xdrReader, w *xdrWriter) error {
	n, err := s.node(r)
	off, count, stable := r.u64(), r.u32(), r.u32()
	data := r.opaque(transferSize)
	if err != nil || r.bad {
		return err
	}
	if n.Kind != meta.KindFile {
		return status(nfsInval)
	}
	if err := s.check(c, n, mayWrite); err != nil {
		return err
	}
	data = data[:min(len(data), int(count))]
	if off > math.MaxInt64-transferSize {
		return status(nfsFBig)
	}
	if err := s.writers.write(ctx, n.Ino, data, int64(off)); err != nil {
		return status(statusOf(err, true))
	}
	if stable != 0 {
		if err := s.fs.HandOverFile(n.Ino); err != nil {
			return status(statusOf(err, true))
		}
		stable = 2
	}
	s.putChange(w, n, n.Ino)
	w.u32(uint32(len(data)))
	w.u32(stable)
	w.fixed(s.verifier[:])
	return nil
}

// commit makes what has been written durable. The client sends it for fsync, and macOS also whenever a file
// is closed. The two look the same, so this must not cost more than fsync does on a local disk.
func (s *nfs3) commit(_ context.Context, c caller, r *xdrReader, w *xdrWriter) error {
	n, err := s.node(r)
	r.u64()
	r.u32()
	if err != nil {
		return err
	}
	if err := s.check(c, n, mayWrite); err != nil {
		return err
	}
	if err := s.fs.HandOverFile(n.Ino); err != nil {
		return status(statusOf(err, true))
	}
	s.putChange(w, n, n.Ino)
	w.fixed(s.verifier[:])
	return nil
}

// where reads the directory and name that a call wants to change.
func (s *nfs3) where(c caller, r *xdrReader) (*meta.Inode, string, error) {
	dir, err := s.node(r)
	file, nerr := name(r)
	if err = errors.Join(err, nerr); err != nil || r.bad {
		return dir, "", err
	}
	switch {
	case dir.Kind != meta.KindDir:
		return nil, "", meta.ErrNotDir
	case file == "." || file == "..":
		return nil, "", status(nfsInval)
	}
	return dir, file, s.check(c, dir, mayWrite|mayExec)
}

func (s *nfs3) putCreated(w *xdrWriter, dir, n *meta.Inode) {
	w.bool(true)
	w.opaque(s.handle(n.Ino))
	if fresh, err := s.fs.GetAttr(n.Ino); err == nil {
		n = fresh
	}
	s.putPostAttr(w, n)
	s.putChange(w, dir, dir.Ino)
}

func (s *nfs3) create(ctx context.Context, c caller, r *xdrReader, w *xdrWriter) error {
	dir, file, err := s.where(c, r)
	const unchecked, exclusive = 0, 2
	how := r.u32()
	var a newAttr
	var token [8]byte
	if how == exclusive {
		copy(token[:], r.fixed(8))
	} else {
		a = readNewAttr(r)
	}
	if err != nil || r.bad {
		return err
	}
	mode := uint32(0o644)
	if a.mode != nil {
		mode = *a.mode
	}
	n, err := s.fs.CreateFile(dir.Ino, file, mode)
	switch {
	case err == nil && how == exclusive:
		s.mu.Lock()
		if len(s.exclusive) >= 1024 {
			clear(s.exclusive)
		}
		s.exclusive[n.Ino] = token
		s.mu.Unlock()
	case errors.Is(err, meta.ErrExists) && how != 1:
		if n, err = s.fs.Lookup(dir.Ino, file); err != nil {
			return err
		}
		s.mu.Lock()
		earlier, repeated := s.exclusive[n.Ino]
		s.mu.Unlock()
		if n.Kind != meta.KindFile || how == exclusive && !(repeated && earlier == token) {
			return meta.ErrExists
		}
		if how == unchecked {
			if err := s.check(c, n, mayWrite); err != nil {
				return err
			}
			a.mode = nil // open(2) sets it only for a new file
		}
	}
	if err != nil {
		return err
	}
	if a.size != nil && *a.size == n.Size {
		a.size = nil
	}
	if a.size != nil || a.mtime != nil {
		if err := s.apply(ctx, n, newAttr{size: a.size, mtime: a.mtime}); err != nil {
			return err
		}
	}
	s.putCreated(w, dir, n)
	return nil
}

func (s *nfs3) mkdir(_ context.Context, c caller, r *xdrReader, w *xdrWriter) error {
	dir, file, err := s.where(c, r)
	a := readNewAttr(r)
	if err != nil || r.bad {
		return err
	}
	mode := uint32(0o755)
	if a.mode != nil {
		mode = *a.mode
	}
	n, err := s.fs.Mkdir(dir.Ino, file, mode)
	if err != nil {
		return err
	}
	s.putCreated(w, dir, n)
	return nil
}

func (s *nfs3) symlink(_ context.Context, c caller, r *xdrReader, w *xdrWriter) error {
	dir, file, err := s.where(c, r)
	readNewAttr(r)
	target := names.FromDisk(string(r.opaque(maxPathLen)))
	if err != nil || r.bad {
		return err
	}
	n, err := s.fs.Symlink(dir.Ino, file, target)
	if err != nil {
		return err
	}
	s.putCreated(w, dir, n)
	return nil
}

func (s *nfs3) mknod(context.Context, caller, *xdrReader, *xdrWriter) error {
	return status(nfsNotSupp) // no devices, pipes, or sockets
}

func (s *nfs3) remove(_ context.Context, c caller, r *xdrReader, w *xdrWriter) error {
	return s.unlink(c, r, w, s.fs.Unlink)
}

func (s *nfs3) rmdir(_ context.Context, c caller, r *xdrReader, w *xdrWriter) error {
	return s.unlink(c, r, w, s.fs.Rmdir)
}

func (s *nfs3) unlink(c caller, r *xdrReader, w *xdrWriter, remove func(int64, string) error) error {
	dir, file, err := s.where(c, r)
	if err != nil || r.bad {
		return err
	}
	if err := remove(dir.Ino, file); err != nil {
		return err
	}
	s.putChange(w, dir, dir.Ino)
	return nil
}

func (s *nfs3) rename(_ context.Context, c caller, r *xdrReader, w *xdrWriter) error {
	from, oldName, err := s.where(c, r)
	to, newName, terr := s.where(c, r)
	if err = errors.Join(err, terr); err != nil || r.bad {
		return err
	}
	if err := s.fs.Rename(from.Ino, oldName, to.Ino, newName); err != nil {
		return err
	}
	// Programs that replace a file safely go on to fsync its directory. There is no such call in NFS:
	// the answer to this one is the promise.
	if err := s.fs.HandOver(); err != nil {
		return err
	}
	s.putChange(w, from, from.Ino)
	s.putChange(w, to, to.Ino)
	return nil
}

func (s *nfs3) link(_ context.Context, c caller, r *xdrReader, w *xdrWriter) error {
	n, err := s.node(r)
	dir, file, derr := s.where(c, r)
	if err = errors.Join(err, derr); err != nil || r.bad {
		return err
	}
	if _, err = s.fs.Link(dir.Ino, file, n.Ino); err != nil {
		return err
	}
	if n, err = s.fs.GetAttr(n.Ino); err != nil { // with sync, the other name is another file
		return err
	}
	s.putPostAttr(w, n)
	s.putChange(w, dir, dir.Ino)
	return nil
}

func (s *nfs3) readDir(ctx context.Context, c caller, r *xdrReader, w *xdrWriter) error {
	return s.list(c, r, w, false)
}

func (s *nfs3) readDirPlus(ctx context.Context, c caller, r *xdrReader, w *xdrWriter) error {
	return s.list(c, r, w, true)
}

func (s *nfs3) list(c caller, r *xdrReader, w *xdrWriter, plus bool) error {
	dir, err := s.node(r)
	cookie, verifier := r.u64(), r.fixed(8)
	limit := r.u32()
	if plus {
		limit = r.u32() // the first one is about names only
	}
	if err != nil || r.bad {
		return err
	}
	if dir.Kind != meta.KindDir {
		return meta.ErrNotDir
	}
	if err := s.check(c, dir, mayRead); err != nil {
		return err
	}
	if cookie != 0 && [8]byte(verifier) != s.verifier {
		return status(nfsBadCookie)
	}
	after, known := "", true
	if cookie > 2 {
		if after, known = s.listing.name(dir.Ino, cookie); !known {
			return status(nfsBadCookie)
		}
	}
	s.putPostAttr(w, dir)
	w.fixed(s.verifier[:])

	end := len(w.b) + int(min(limit, transferSize)) - 256 // the rest of the reply
	const fixedSize, attrSize = 32, 116                   // of an entry without its name
	put := func(n *meta.Inode, file string, cookie uint64) bool {
		size := fixedSize + len(file)
		if plus {
			size += attrSize
		}
		if len(w.b)+size > end {
			return false
		}
		w.bool(true)
		w.u64(uint64(n.Ino))
		w.opaque([]byte(file))
		w.u64(cookie)
		if plus {
			s.putPostAttr(w, n)
			w.bool(true)
			w.opaque(s.handle(n.Ino))
		}
		return true
	}
	first := len(w.b)
	complete := true
	if cookie < 1 {
		complete = put(dir, ".", 1)
	}
	if complete && cookie < 2 {
		up := dir
		if n, err := s.fs.GetAttr(s.parent(dir.Ino)); err == nil {
			up = n
		}
		complete = put(up, "..", 2)
	}
	for more := true; complete && more; {
		var entries []meta.DirEntry
		page := max(16, (end-len(w.b))/(fixedSize+16))
		if plus {
			page = max(16, (end-len(w.b))/(fixedSize+attrSize+16))
		}
		if entries, more, err = s.fs.ReadDirPage(dir.Ino, after, page); err != nil {
			return err
		}
		more = more && len(entries) > 0
		next := s.listing.reserve(dir.Ino, entries)
		for i := range entries {
			e := &entries[i]
			n := &e.Inode
			if s.writers.has(n.Ino) { // its size is not recorded yet
				if live, err := s.fs.GetAttr(n.Ino); err == nil {
					n = live
				}
			}
			if !put(n, names.ToDisk(e.Name), next+uint64(i)) {
				complete = false
				break
			}
			after = e.Name
		}
	}
	if !complete && len(w.b) == first {
		return status(nfsTooSmall)
	}
	w.bool(false)
	w.bool(complete)
	return nil
}

func (s *nfs3) fsStat(_ context.Context, _ caller, r *xdrReader, w *xdrWriter) error {
	n, err := s.node(r)
	if err != nil {
		return err
	}
	const tib = 1 << 40
	s.putPostAttr(w, n)
	w.u64(30 * tib)
	w.u64(26 * tib)
	w.u64(26 * tib)
	w.u64(1_000_000_000)
	w.u64(999_000_000)
	w.u64(999_000_000)
	w.u32(0)
	return nil
}

func (s *nfs3) fsInfo(_ context.Context, _ caller, r *xdrReader, w *xdrWriter) error {
	n, err := s.node(r)
	if err != nil {
		return err
	}
	s.putPostAttr(w, n)
	for range 2 { // reads, writes
		w.u32(transferSize)
		w.u32(transferSize)
		w.u32(4096)
	}
	w.u32(64 << 10) // directories
	w.u64(math.MaxInt64)
	w.u32(0) // times are exact to the nanosecond
	w.u32(1)
	const hardLinks, symlinks, homogeneous, canSetTime = 1, 2, 8, 16
	w.u32(hardLinks | symlinks | homogeneous | canSetTime)
	return nil
}

func (s *nfs3) pathConf(_ context.Context, _ caller, r *xdrReader, w *xdrWriter) error {
	n, err := s.node(r)
	if err != nil {
		return err
	}
	s.putPostAttr(w, n)
	w.u32(32000) // links
	w.u32(maxNameLen)
	w.bool(true)  // longer names are refused
	w.bool(true)  // only root may give files away
	w.bool(false) // upper and lower case differ
	w.bool(true)  // and are kept
	return nil
}

// writers keeps the files open that are being written. NFS knows no open and close, and opening a file
// for each piece of it would be slow and make each piece a version of its own.
type writers struct {
	fs   *vfs.FS
	mu   sync.Mutex
	open map[int64]*writer
	stop chan struct{}
}

type writer struct {
	ready   chan struct{} // closed once handle and err are set
	handle  *vfs.WriteHandle
	err     error
	users   int
	used    time.Time
	closing chan struct{} // set while the handle is being closed, closed after that
}

const (
	writerIdle = 2 * time.Second // after the last write
	maxWriters = 256
)

func (ws *writers) has(ino int64) bool {
	ws.mu.Lock()
	defer ws.mu.Unlock()
	return ws.open[ino] != nil
}

// use calls fn with a handle for writing ino.
func (ws *writers) use(ctx context.Context, ino int64, fn func(*vfs.WriteHandle) error) error {
	ws.mu.Lock()
	wr := ws.open[ino]
	for wr != nil && wr.closing != nil {
		closing := wr.closing
		ws.mu.Unlock()
		<-closing
		ws.mu.Lock()
		wr = ws.open[ino]
	}
	if wr != nil {
		wr.users++
		ws.mu.Unlock()
		<-wr.ready
	} else {
		wr = &writer{ready: make(chan struct{}), users: 1}
		ws.open[ino] = wr
		ws.mu.Unlock()
		wr.handle, wr.err = ws.fs.OpenWrite(ctx, ino)
		close(wr.ready)
	}
	err := wr.err
	if err == nil {
		err = fn(wr.handle)
	}
	ws.mu.Lock()
	wr.users--
	wr.used = time.Now()
	if wr.err != nil && ws.open[ino] == wr {
		delete(ws.open, ino)
	}
	crowded := len(ws.open) > maxWriters
	ws.mu.Unlock()
	if crowded {
		ws.closeIdle(0)
	}
	return err
}

func (ws *writers) write(ctx context.Context, ino int64, data []byte, off int64) error {
	return ws.use(ctx, ino, func(h *vfs.WriteHandle) error {
		n, err := h.WriteAtContext(ctx, data, off)
		if err == nil && n < len(data) {
			err = io.ErrShortWrite
		}
		return err
	})
}

func (ws *writers) truncate(ctx context.Context, ino, size int64) error {
	if !ws.has(ino) {
		return ws.fs.Truncate(ctx, ino, size) // needs none of the old content if size is 0
	}
	return ws.use(ctx, ino, func(h *vfs.WriteHandle) error { return h.Truncate(size) })
}

// closeIdle closes files that have not been written for a while, which releases them for the upload.
// Until that is done, only the open handle knows their size, so they stay in the map.
func (ws *writers) closeIdle(idle time.Duration) {
	ws.mu.Lock()
	done := make(map[int64]*writer)
	for ino, wr := range ws.open {
		if wr.users == 0 && wr.closing == nil && time.Since(wr.used) >= idle {
			wr.closing = make(chan struct{})
			done[ino] = wr
		}
	}
	ws.mu.Unlock()
	for ino, wr := range done {
		if err := wr.handle.Close(); err != nil {
			log.Printf("nfs: close: %v", err)
		}
		ws.mu.Lock()
		delete(ws.open, ino)
		ws.mu.Unlock()
		close(wr.closing)
	}
}

func (ws *writers) run() {
	t := time.NewTicker(writerIdle / 4)
	defer t.Stop()
	for {
		select {
		case <-ws.stop:
			ws.closeIdle(0)
			return
		case <-t.C:
			ws.closeIdle(writerIdle)
		}
	}
}

// listing remembers which name each directory position stands for. A program that deletes the files it
// is listing takes away the name it has to go on from, so looking the position up would not do.
type listing struct {
	mu    sync.Mutex
	next  uint64
	names int
	pages []listedPage // in the order of their first position
}

type listedPage struct {
	first uint64
	dir   int64
	names []string
}

const maxListedNames = 200_000

func (l *listing) reserve(dir int64, entries []meta.DirEntry) (first uint64) {
	names := make([]string, len(entries))
	for i := range entries {
		names[i] = entries[i].Name
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.next = max(l.next, 16) // the first ones are . and ..
	first = l.next
	if len(names) == 0 {
		return first
	}
	l.next += uint64(len(names))
	l.names += len(names)
	l.pages = append(l.pages, listedPage{first, dir, names})
	drop := 0
	for l.names > maxListedNames && drop < len(l.pages)-1 {
		l.names -= len(l.pages[drop].names)
		drop++
	}
	if drop > 0 {
		l.pages = append([]listedPage(nil), l.pages[drop:]...)
	}
	return first
}

func (l *listing) name(dir int64, position uint64) (string, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	i := sort.Search(len(l.pages), func(i int) bool { return l.pages[i].first > position }) - 1
	if i < 0 || l.pages[i].dir != dir || position-l.pages[i].first >= uint64(len(l.pages[i].names)) {
		return "", false
	}
	return l.pages[i].names[position-l.pages[i].first], true
}
