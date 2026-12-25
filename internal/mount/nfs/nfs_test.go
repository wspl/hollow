package nfsmount

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/durable"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
	"github.com/wspl/hollow/internal/vfs"
)

// slowStore holds back downloads while it is told to.
type slowStore struct {
	store.Backend
	hold atomic.Pointer[chan struct{}]
}

func (s *slowStore) GetRange(ctx context.Context, id string, off, n int64) ([]byte, error) {
	if ch := s.hold.Load(); ch != nil {
		<-*ch
	}
	return s.Backend.GetRange(ctx, id, off, n)
}

func newDrive(t *testing.T) (*vfs.FS, *slowStore) {
	t.Helper()
	base := t.TempDir()
	m, err := meta.Open(filepath.Join(base, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	c, err := cache.New(filepath.Join(base, "staging"), filepath.Join(base, "cache"), 4<<20)
	if err != nil {
		t.Fatal(err)
	}
	c.SetMinFreeBytes(0)
	l, err := store.NewLocalDir(filepath.Join(base, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	b := &slowStore{Backend: l}
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence, pcfg.TinyQuiescence = 50*time.Millisecond, 50*time.Millisecond
	pcfg.KeepInCache = false
	fs := vfs.New(vfs.DefaultConfig(), pcfg, [32]byte{1}, m, c, b)
	t.Cleanup(fs.Stop)
	return fs, b
}

// client speaks NFS as the kernel does, for the user uid.
type client struct {
	t    *testing.T
	c    net.Conn
	in   *bufio.Reader
	uid  uint32
	gid  uint32
	xid  uint32
	root []byte
}

func dial(t *testing.T, s *Server, uid uint32) *client {
	t.Helper()
	c, err := net.Dial("tcp", s.Addr())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	_ = c.SetDeadline(time.Now().Add(time.Minute))
	return &client{t: t, c: c, in: bufio.NewReader(c), uid: uid, gid: 4242}
}

func (c *client) send(prog, proc uint32, args []byte) {
	c.t.Helper()
	c.xid++
	w := &xdrWriter{}
	for _, v := range []uint32{0, c.xid, 0, 2, prog, 3, proc, authSys} {
		w.u32(v)
	}
	cred := &xdrWriter{}
	cred.u32(0)
	cred.opaque([]byte("host"))
	cred.u32(c.uid)
	cred.u32(c.gid)
	cred.u32(0)
	w.opaque(cred.b)
	w.u32(0)
	w.u32(0)
	w.b = append(w.b, args...)
	binary.BigEndian.PutUint32(w.b, 1<<31|uint32(len(w.b)-4))
	if _, err := c.c.Write(w.b); err != nil {
		c.t.Fatal(err)
	}
}

// receive returns the next reply: the number of the call, the status, and what follows it.
func (c *client) receive() (xid, st uint32, body *xdrReader) {
	c.t.Helper()
	record, err := readRecord(c.in, nil)
	if err != nil {
		c.t.Fatal(err)
	}
	r := &xdrReader{b: record}
	xid = r.u32()
	r.fixed(16)
	if accepted := r.u32(); accepted != acceptSuccess {
		c.t.Fatalf("call was not accepted: %d", accepted)
	}
	return xid, r.u32(), r
}

func (c *client) call(proc uint32, args ...any) (uint32, *xdrReader) {
	c.t.Helper()
	c.send(progNFS, proc, encode(args...))
	_, st, body := c.receive()
	return st, body
}

func (c *client) ok(proc uint32, args ...any) *xdrReader {
	c.t.Helper()
	st, body := c.call(proc, args...)
	if st != nfsOK {
		c.t.Fatalf("procedure %d: status %d", proc, st)
	}
	return body
}

func encode(args ...any) []byte {
	w := &xdrWriter{}
	for _, a := range args {
		switch v := a.(type) {
		case int:
			w.u32(uint32(v))
		case uint32:
			w.u32(v)
		case uint64:
			w.u64(v)
		case []byte:
			w.opaque(v)
		case string:
			w.opaque([]byte(v))
		case [8]byte:
			w.fixed(v[:])
		default:
			panic(fmt.Sprintf("%T", a))
		}
	}
	return w.b
}

func (c *client) mount(path string) uint32 {
	c.t.Helper()
	c.send(progMount, 1, encode(path))
	_, st, body := c.receive()
	if st == nfsOK {
		c.root = body.opaque(64)
	}
	return st
}

type attr struct {
	kind, mode, links, uid uint32
	size, ino              uint64
	mtime                  int64
}

func readAttr(r *xdrReader) (a attr) {
	a.kind, a.mode, a.links, a.uid = r.u32(), r.u32(), r.u32(), r.u32()
	r.u32()
	a.size = r.u64()
	r.fixed(24)
	a.ino = r.u64()
	r.fixed(8)
	a.mtime = getTime(r)
	r.fixed(8)
	return a
}

func (c *client) stat(h []byte) attr { c.t.Helper(); return readAttr(c.ok(1, h)) }

var (
	noAttr   = []any{0, 0, 0, 0, 0, 0}
	withMode = func(mode int) []any { return []any{1, mode, 0, 0, 0, 0, 0} }
)

func (c *client) create(dir []byte, name string, mode int) []byte {
	c.t.Helper()
	r := c.ok(8, append([]any{dir, name, 0}, withMode(mode)...)...)
	r.u32()
	return r.opaque(64)
}

func (c *client) write(h []byte, off int, data string, stable int) (committed uint32) {
	c.t.Helper()
	r := c.ok(7, h, uint64(off), len(data), stable, data)
	if r.bool() {
		r.fixed(24)
	}
	if r.bool() {
		readAttr(r)
	}
	if n := r.u32(); n != uint32(len(data)) {
		c.t.Fatalf("wrote %d of %d bytes", n, len(data))
	}
	return r.u32()
}

func (c *client) read(h []byte, off, n int) string {
	c.t.Helper()
	r := c.ok(6, h, uint64(off), n)
	if r.bool() {
		readAttr(r)
	}
	r.u32()
	r.u32()
	return string(r.opaque(transferSize))
}

type listed struct {
	name   string
	cookie uint64
	size   uint64
	handle []byte
}

// page is one READDIRPLUS call.
func (c *client) page(dir []byte, cookie uint64, verifier [8]byte, limit int) (out []listed, next [8]byte, eof bool, st uint32) {
	c.t.Helper()
	st, r := c.call(17, dir, cookie, verifier, limit, limit)
	if st != nfsOK {
		return nil, next, false, st
	}
	if len(r.b) > limit {
		c.t.Fatalf("reply of %d bytes for a limit of %d", len(r.b), limit)
	}
	if r.bool() {
		readAttr(r)
	}
	copy(next[:], r.fixed(8))
	for r.bool() {
		r.u64()
		e := listed{name: string(r.opaque(255))}
		e.cookie = r.u64()
		if r.bool() {
			e.size = readAttr(r).size
		}
		if r.bool() {
			e.handle = r.opaque(64)
		}
		out = append(out, e)
	}
	eof = r.bool()
	if r.bad {
		c.t.Fatal("reply is cut off")
	}
	return out, next, eof, st
}

func serve(t *testing.T, fs *vfs.FS, opt Options) *Server {
	t.Helper()
	s, err := Serve(fs, opt)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Unmount() })
	return s
}

func mounted(t *testing.T, s *Server, uid uint32) *client {
	t.Helper()
	c := dial(t, s, uid)
	if st := c.mount(s.export); st != nfsOK {
		t.Fatalf("mount: status %d", st)
	}
	return c
}

func me() uint32 { return uint32(max(os.Getuid(), 0)) }

const someoneElse = 54321

// Every user of the computer can connect to the port.
func TestOthersCannotGetIn(t *testing.T) {
	fs, _ := newDrive(t)
	s := serve(t, fs, Options{})
	stranger := dial(t, s, someoneElse)
	for _, path := range []string{"/", "", "/Hollow", s.export[:len(s.export)-1], s.export + "/"} {
		if st := stranger.mount(path); st == nfsOK {
			t.Fatalf("mounted %q without knowing the path", path)
		}
	}
	for _, h := range [][]byte{nil, make([]byte, 16), bytes.Repeat([]byte{1}, 16), binary.BigEndian.AppendUint64(nil, 1)} {
		if st, _ := stranger.call(1, h); st != nfsBadHandle {
			t.Fatalf("handle %x: status %d", h, st)
		}
	}

	c := mounted(t, s, me())
	file := c.create(c.root, "private", 0o600)
	c.write(file, 0, "secret", 0)
	// With the handles, another user is still another user.
	other := dial(t, s, someoneElse)
	for proc, args := range map[uint32][]any{
		1: {file}, 3: {c.root, "private"}, 6: {file, uint64(0), 10}, 7: {file, uint64(0), 1, 0, "x"}, 17: {c.root, uint64(0), [8]byte{}, 4096, 4096},
		8: append([]any{c.root, "new", 0}, noAttr...), 12: {c.root, "private"}, 2: append(append([]any{file}, withMode(0o666)...), 0),
	} {
		if st, _ := other.call(proc, args...); st != nfsAccess && st != nfsPerm {
			t.Errorf("procedure %d of another user: status %d", proc, st)
		}
	}
	s.open.Store(false) // as after the mount
	if st := dial(t, s, me()).mount(s.export); st == nfsOK {
		t.Fatal("mounted a second time")
	}
}

func TestAllowOtherFollowsPermissions(t *testing.T) {
	fs, _ := newDrive(t)
	s := serve(t, fs, Options{AllowOther: true})
	c := mounted(t, s, me())
	other := dial(t, s, someoneElse)
	private, public := c.create(c.root, "private", 0o600), c.create(c.root, "public", 0o644)
	c.write(private, 0, "secret", 0)
	c.write(public, 0, "hello", 0)
	if got := other.read(public, 0, 100); got != "hello" {
		t.Fatalf("read %q", got)
	}
	if st, _ := other.call(6, private, uint64(0), 100); st != nfsAccess {
		t.Fatalf("read a private file: status %d", st)
	}
	if st, _ := other.call(7, public, uint64(0), 1, 0, "x"); st != nfsAccess {
		t.Fatalf("wrote to a file of someone else: status %d", st)
	}
	r := other.ok(4, private, 63)
	if r.bool() {
		readAttr(r)
	}
	if may := r.u32(); may != 0 {
		t.Fatalf("access to a private file: %b", may)
	}
	// The owner keeps writing to a file that has been made read-only since it was opened.
	c.ok(2, append(append([]any{public}, withMode(0o444)...), 0)...)
	c.write(public, 5, " again", 0)
}

func TestFilesBehave(t *testing.T) {
	fs, _ := newDrive(t)
	s := serve(t, fs, Options{})
	c := mounted(t, s, me())
	a := c.stat(c.root)
	if a.kind != 2 || a.uid != me() {
		t.Fatalf("root: %+v", a)
	}

	// A file that is renamed while it is written, and deleted while it is read.
	log := c.create(c.root, "log", 0o640)
	c.write(log, 0, "one ", 0)
	if got := c.stat(log); got.size != 4 || got.mode != 0o640 {
		t.Fatalf("right after a write: %+v", got)
	}
	c.ok(14, c.root, "log", c.root, "log.1")
	c.write(log, 4, "two", 0)
	if got := c.read(log, 0, 100); got != "one two" {
		t.Fatalf("read %q", got)
	}
	if st, _ := c.call(3, c.root, "log"); st != nfsNoEnt {
		t.Fatalf("the old name: status %d", st)
	}

	// The time that cp -p sets survives the end of writing.
	c.ok(2, log, 0, 0, 0, 0, 0, 2, 1_000_000_000, 5, 0)
	s.nfs.writers.closeIdle(0)
	if got := c.stat(log); got.mtime != 1_000_000_000*1e9+5 || got.size != 7 {
		t.Fatalf("after setting the time: %+v", got)
	}
	// Truncating, with and without an open file.
	c.ok(2, log, 0, 0, 0, 1, uint64(3), 0, 0, 0)
	c.write(log, 3, "!", 0)
	c.ok(2, log, 0, 0, 0, 1, uint64(6), 0, 0, 0)
	if got := c.read(log, 0, 100); got != "one!\x00\x00" {
		t.Fatalf("read %q", got)
	}

	// Two names for one file.
	c.ok(15, log, c.root, "hard")
	r := c.ok(3, c.root, "hard")
	if h := r.opaque(64); !bytes.Equal(h, log) {
		t.Fatal("a hard link is another file")
	}
	// A call that is repeated because its answer got lost has the same result; another one fails.
	token := [8]byte{1, 2, 3}
	first := c.ok(8, c.root, "once", 2, token)
	again := c.ok(8, c.root, "once", 2, token)
	if first.u32(); true {
		again.u32()
	}
	if !bytes.Equal(first.opaque(64), again.opaque(64)) {
		t.Fatal("the repeated call made another file")
	}
	if st, _ := c.call(8, c.root, "once", 2, [8]byte{9}); st != nfsExist {
		t.Fatalf("exclusive create of an existing file: status %d", st)
	}
	if st, _ := c.call(8, append([]any{c.root, "once", 1}, noAttr...)...); st != nfsExist {
		t.Fatalf("guarded create of an existing file: status %d", st)
	}

	c.ok(9, append([]any{c.root, "dir"}, withMode(0o700)...)...)
	r = c.ok(3, c.root, "dir")
	dir := r.opaque(64)
	r = c.ok(3, dir, "..")
	if up := r.opaque(64); !bytes.Equal(up, c.root) {
		t.Fatal(".. is not the root")
	}
	c.ok(10, append(append([]any{dir, "link"}, noAttr...), "../log.1")...)
	if st, _ := c.call(13, c.root, "dir"); st != nfsNotEmpty {
		t.Fatalf("rmdir of a full directory: status %d", st)
	}
	c.ok(12, dir, "link")
	c.ok(13, c.root, "dir")
	c.ok(12, c.root, "log.1")
	c.ok(12, c.root, "hard")
	s.nfs.writers.closeIdle(0)
	if st, _ := c.call(1, log); st != nfsStale {
		t.Fatalf("a deleted file: status %d", st)
	}
	for _, name := range []string{"", ".", "..", string(bytes.Repeat([]byte{'x'}, 256))} {
		if st, _ := c.call(8, append([]any{c.root, name, 0}, noAttr...)...); st == nfsOK {
			t.Errorf("created %q", name)
		}
	}
	for _, proc := range []uint32{18, 19, 20} {
		c.ok(proc, c.root)
	}
}

func TestCommitFlushes(t *testing.T) {
	fs, _ := newDrive(t)
	s := serve(t, fs, Options{})
	c := mounted(t, s, me())
	var mu sync.Mutex
	var flushed []string
	durable.OnSyncForTest(func(p string) { mu.Lock(); flushed = append(flushed, filepath.Base(p)); mu.Unlock() })
	defer durable.OnSyncForTest(nil)
	take := func() []string { mu.Lock(); defer mu.Unlock(); out := flushed; flushed = nil; return out }
	hasBoth := func(names []string) bool {
		return slices.Contains(names, "meta.db-wal") && slices.ContainsFunc(names, func(n string) bool { return n != "meta.db-wal" })
	}
	for _, closed := range []bool{false, true} {
		h := c.create(c.root, fmt.Sprint("file", closed), 0o644)
		take()
		if committed := c.write(h, 0, "data", 0); committed != 0 {
			t.Fatal("claims that a write is durable which is not")
		}
		if got := take(); len(got) > 0 {
			t.Fatalf("an unstable write flushed %v", got)
		}
		if closed {
			s.nfs.writers.closeIdle(0)
			take()
		}
		c.ok(21, h, uint64(0), 0)
		if got := take(); !hasBoth(got) {
			t.Fatalf("closed=%v: commit flushed only %v", closed, got)
		}
		if committed := c.write(h, 4, "more", 2); committed != 2 {
			t.Fatal("a stable write was not")
		}
		if got := take(); !hasBoth(got) {
			t.Fatalf("closed=%v: a stable write flushed only %v", closed, got)
		}
	}
}

func TestListing(t *testing.T) {
	fs, _ := newDrive(t)
	s := serve(t, fs, Options{})
	c := mounted(t, s, me())
	const files = 1000
	for i := range files {
		if _, err := fs.CreateFile(1, fmt.Sprintf("%05d", i), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	// Deleting while listing, in small steps, must neither skip a file nor see one twice.
	seen := map[string]bool{}
	var cookie uint64
	var verifier [8]byte
	for done := false; !done; {
		var page []listed
		var st uint32
		if page, verifier, done, st = c.page(c.root, cookie, verifier, 2048); st != nfsOK || len(page) == 0 && !done {
			t.Fatalf("status %d, %d entries", st, len(page))
		}
		for _, e := range page {
			if seen[e.name] {
				t.Fatalf("%s twice", e.name)
			}
			seen[e.name] = true
			cookie = e.cookie
			if e.name[0] != '.' {
				c.ok(12, c.root, e.name)
			}
		}
	}
	if len(seen) != files+2 {
		t.Fatalf("listed %d of %d", len(seen), files+2)
	}
	if all, _, _, _ := c.page(c.root, 0, [8]byte{}, 4096); len(all) != 2 {
		t.Fatalf("left over: %v", all)
	}

	// Going on from any entry of a page, and the size of a file that is being written.
	for i := range 20 {
		c.write(c.create(c.root, fmt.Sprint("f", i), 0o644), 0, "12345", 0)
	}
	all, verifier, _, _ := c.page(c.root, 0, [8]byte{}, 32768)
	for i, e := range all {
		if i > 1 && e.size != 5 {
			t.Fatalf("%s: size %d", e.name, e.size)
		}
		rest, _, _, st := c.page(c.root, e.cookie, verifier, 32768)
		if st != nfsOK || len(rest) != len(all)-i-1 || len(rest) > 0 && rest[0].name != all[i+1].name {
			t.Fatalf("after %s: status %d, %d entries, want %d", e.name, st, len(rest), len(all)-i-1)
		}
	}
	if _, _, _, st := c.page(c.root, 999_999, verifier, 32768); st != nfsBadCookie {
		t.Fatalf("made-up position: status %d", st)
	}
	if _, _, _, st := c.page(c.root, 0, [8]byte{}, 300); st != nfsTooSmall {
		t.Fatalf("no room: status %d", st)
	}
}

// A read that waits for the cloud must not hold up anything else.
func TestSlowReadsDoNotBlock(t *testing.T) {
	fs, cloud := newDrive(t)
	s := serve(t, fs, Options{})
	c := mounted(t, s, me())
	fs.Start(context.Background())
	h := c.create(c.root, "cold", 0o644)
	data := make([]byte, 300_000)
	for i := range data {
		data[i] = byte(rand.Uint32())
	}
	c.write(h, 0, string(data), 0)
	s.nfs.writers.closeIdle(0)
	if err := fs.FlushAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, _, err := fs.Evict("/cold"); err != nil {
		t.Fatal(err)
	}
	hold := make(chan struct{})
	cloud.hold.Store(&hold)
	c.send(progNFS, 6, encode(h, uint64(0), len(data)))
	slow := c.xid
	for range 50 {
		c.send(progNFS, 1, encode(h))
		if xid, st, _ := c.receive(); xid != c.xid || st != nfsOK {
			t.Fatalf("got the answer to %d (slow one: %d) with status %d", xid, slow, st)
		}
	}
	cloud.hold.Store(nil)
	close(hold)
	xid, st, r := c.receive()
	if xid != slow || st != nfsOK {
		t.Fatalf("answer to %d, status %d", xid, st)
	}
	r.u32()
	readAttr(r)
	r.fixed(8)
	if got := r.opaque(transferSize); !bytes.Equal(got, data) {
		t.Fatalf("read %d wrong bytes", len(got))
	}
}

func TestParallelWrites(t *testing.T) {
	fs, _ := newDrive(t)
	s := serve(t, fs, Options{})
	c := mounted(t, s, me())
	h := c.create(c.root, "big", 0o644)
	want := make([]byte, 4<<20)
	for i := range want {
		want[i] = byte(rand.Uint32())
	}
	stop := make(chan struct{})
	var closing sync.WaitGroup
	closing.Go(func() { // files are closed at the worst moments
		for {
			select {
			case <-stop:
				return
			default:
				s.nfs.writers.closeIdle(0)
			}
		}
	})
	var wg sync.WaitGroup
	const piece = 16 << 10
	for w := range 4 {
		wg.Go(func() {
			c := dial(t, s, me())
			for off := w * piece; off < len(want); off += 4 * piece {
				c.write(h, off, string(want[off:off+piece]), 0)
			}
		})
	}
	wg.Wait()
	close(stop)
	closing.Wait()
	var got []byte
	for off := 0; off < len(want); off += transferSize {
		got = append(got, c.read(h, off, transferSize)...)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("content differs")
	}
}

// Whoever connects may send anything.
func TestGarbageIsHarmless(t *testing.T) {
	fs, _ := newDrive(t)
	s := serve(t, fs, Options{})
	c := mounted(t, s, me())
	h := c.create(c.root, "file", 0o644)
	r := rand.New(rand.NewPCG(1, 2))
	for i := range 3000 {
		args := encode(h, uint64(r.Uint64()), int(r.Uint32()), "name", int(r.Uint32()), h)
		if i%3 == 0 {
			args = encode([]byte(c.root), "x", int(r.Uint32()%4))
		}
		args = args[:r.IntN(len(args)+1)]
		for range r.IntN(4) {
			if len(args) > 24 {
				args[24+r.IntN(len(args)-24)] = byte(r.Uint32())
			}
		}
		g := dial(t, s, me())
		w := &xdrWriter{}
		for _, v := range []uint32{0, 7, 0, 2, progNFS, 3, uint32(r.IntN(24)), 0, 0, 0, 0} {
			w.u32(v)
		}
		w.b = append(w.b, args...)
		binary.BigEndian.PutUint32(w.b, 1<<31|uint32(len(w.b)-4))
		if i%5 == 0 {
			for j := range w.b {
				w.b[j] = byte(r.Uint32())
			}
		}
		_, _ = g.c.Write(w.b)
		_ = g.c.(*net.TCPConn).CloseWrite()
		_, _ = readRecord(g.in, nil)
		_ = g.c.Close()
	}
	if got := c.stat(c.root); got.kind != 2 {
		t.Fatalf("root: %+v", got)
	}
}

// The client that is part of macOS.
func TestLiveMount(t *testing.T) {
	if runtime.GOOS != "darwin" || testing.Short() {
		t.Skip("needs the NFS client of macOS")
	}
	fs, _ := newDrive(t)
	dir := filepath.Join(t.TempDir(), "mnt")
	s, err := Mount(dir, fs, Options{VolName: "Test"})
	if err != nil {
		t.Skip(err)
	}
	defer func() { _ = s.Detach() }()
	p := func(name string) string { return filepath.Join(dir, name) }
	content := bytes.Repeat([]byte("0123456789abcdef"), 300_000)
	if err := os.WriteFile(p("big"), content, 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(p("big")); err != nil || !bytes.Equal(got, content) {
		t.Fatalf("%d bytes, %v", len(got), err)
	}
	f, err := os.Create(p("log"))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.WriteString("one ")
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(p("log"), p("log.1")); err != nil {
		t.Fatal(err)
	}
	_, _ = f.WriteString("two")
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(p("log.1")); string(got) != "one two" {
		t.Fatalf("%q, %v", got, err)
	}
	if err := os.Link(p("log.1"), p("hard")); err != nil {
		t.Fatal(err)
	}
	old := time.Unix(1_000_000_000, 0)
	if err := os.Chtimes(p("hard"), old, old); err != nil {
		t.Fatal(err)
	}
	if fi, err := os.Stat(p("log.1")); err != nil || !fi.ModTime().Equal(old) {
		t.Fatalf("%v, %v", fi.ModTime(), err)
	}
	if err := os.MkdirAll(p("a/b/c"), 0o755); err != nil {
		t.Fatal(err)
	}
	for i := range 500 {
		if err := os.WriteFile(p(fmt.Sprintf("a/b/c/%d", i)), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.RemoveAll(p("a")); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command("umount", s.mountPoint).CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	ended := make(chan struct{})
	go func() { s.Wait(); close(ended) }()
	select {
	case <-ended:
	case <-time.After(10 * time.Second):
		t.Fatal("the server goes on after the unmount")
	}
}
