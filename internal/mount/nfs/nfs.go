// Package nfsmount mounts a drive without a driver: it serves NFS version 3 on the loopback interface to
// the client that is part of the system.
package nfsmount

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wspl/hollow/internal/vfs"
)

type Options struct {
	AllowOther bool   // let other users of this computer in, as far as the permissions of the files do
	VolName    string // shown by Finder (default "Hollow")
}

type Server struct {
	ln         net.Listener
	export     string // the path to mount; whoever knows it gets the handle of the root
	open       atomic.Bool
	nfs        *nfs3
	mountPoint string
	mounted    bool

	mu    sync.Mutex
	conns map[net.Conn]bool

	stopping   context.CancelFunc
	stopOnce   sync.Once
	doneCh     chan struct{}
	background sync.WaitGroup
}

// Serve starts a server that nothing is mounted from yet.
func Serve(hfs *vfs.FS, opt Options) (*Server, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	name := strings.ReplaceAll(opt.VolName, "/", "-")
	if name == "" {
		name = "Hollow"
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{
		ln: ln,
		// Any user can connect to the port. The path keeps the others out, together with the secret in the
		// file handles.
		export:   "/" + randomHex(16) + "/" + name,
		conns:    make(map[net.Conn]bool),
		stopping: cancel,
		doneCh:   make(chan struct{}),
		nfs: &nfs3{
			fs: hfs, uid: uint32(max(os.Getuid(), 0)), gid: uint32(max(os.Getgid(), 0)), allowOther: opt.AllowOther,
			writers:   writers{fs: hfs, open: make(map[int64]*writer), stop: make(chan struct{})},
			exclusive: make(map[int64][8]byte),
		},
	}
	_, _ = rand.Read(s.nfs.secret[:])
	_, _ = rand.Read(s.nfs.verifier[:])
	s.open.Store(true)
	s.background.Go(s.nfs.writers.run)
	go s.accept(ctx)
	return s, nil
}

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func (s *Server) accept(ctx context.Context) {
	for {
		c, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.mu.Lock()
		if ctx.Err() != nil {
			s.mu.Unlock()
			_ = c.Close()
			return
		}
		s.conns[c] = true
		s.background.Go(func() {
			serveConn(c, func(call *rpcCall, w *xdrWriter) uint32 { return s.answer(ctx, call, w) })
			s.mu.Lock()
			delete(s.conns, c)
			left := len(s.conns)
			s.mu.Unlock()
			if left == 0 {
				go s.checkUnmounted(ctx)
			}
		})
		s.mu.Unlock()
	}
}

func (s *Server) answer(ctx context.Context, call *rpcCall, w *xdrWriter) uint32 {
	switch call.prog {
	case progNFS:
		if call.vers != 3 {
			return acceptProgMismatch
		}
		return s.nfs.serve(ctx, call, w)
	case progMount:
		if call.vers != 3 {
			return acceptProgMismatch
		}
		return s.answerMount(call, w)
	}
	return acceptProgUnavail
}

// answerMount is the protocol that hands out the handle of the root (RFC 1813, appendix I).
func (s *Server) answerMount(call *rpcCall, w *xdrWriter) uint32 {
	switch call.proc {
	case 0, 3, 4: // nothing, and unmount
	case 1:
		asked := string(call.args.opaque(1024))
		if call.args.bad {
			return acceptGarbageArgs
		}
		if !s.open.Load() || asked != s.export {
			w.u32(nfsAccess)
			break
		}
		w.u32(nfsOK)
		w.opaque(s.nfs.handle(rootIno))
		w.u32(1)
		w.u32(authSys)
	case 2, 5: // who has mounted what, and what there is to mount: nothing to tell
		w.bool(false)
	default:
		return acceptProcUnavail
	}
	return acceptSuccess
}

// Mount serves hfs and, on macOS, mounts it at mountPoint.
func Mount(mountPoint string, hfs *vfs.FS, opt Options) (*Server, error) {
	mountPoint, err := filepath.Abs(mountPoint)
	if err != nil {
		return nil, err
	}
	if runtime.GOOS == "darwin" {
		detachDead(mountPoint)
	}
	if err := os.MkdirAll(mountPoint, 0o755); err != nil {
		return nil, err
	}
	if real, err := filepath.EvalSymlinks(mountPoint); err == nil {
		mountPoint = real
	}
	s, err := Serve(hfs, opt)
	if err != nil {
		return nil, err
	}
	s.mountPoint = mountPoint
	if runtime.GOOS == "darwin" {
		hfs.FlushSoon() // completes what fsync leaves to the drive here
	}
	port := s.ln.Addr().(*net.TCPAddr).Port
	source := "localhost:" + s.export
	if runtime.GOOS != "darwin" {
		fmt.Printf("hollow serves NFS; mount it with:\n  mount -t nfs -o vers=3,tcp,nolock,port=%d,mountport=%d '%s' '%s'\n", port, port, source, mountPoint)
		return s, nil
	}
	options := fmt.Sprintf("vers=3,tcp,locallocks,rdirplus,intr,rsize=%d,wsize=%d,port=%d,mountport=%d", transferSize, transferSize, port, port)
	out, err := exec.Command("mount_nfs", "-o", options, source, mountPoint).CombinedOutput()
	if err != nil {
		s.stop()
		return nil, fmt.Errorf("mount_nfs failed: %w: %s", err, strings.TrimSpace(string(out)))
	}
	s.open.Store(false) // the path is in the list of mounts now, for everyone to see
	s.mounted = true
	return s, nil
}

func (s *Server) Addr() string { return s.ln.Addr().String() }

// Wait returns once the drive is not mounted any more, or after Detach.
func (s *Server) Wait() { <-s.doneCh }

// stop answers what is under way, and nothing after that.
func (s *Server) stop() {
	s.stopOnce.Do(func() {
		s.stopping()
		_ = s.ln.Close()
		s.mu.Lock()
		for c := range s.conns {
			_ = c.Close()
		}
		s.mu.Unlock()
		close(s.nfs.writers.stop)
		s.background.Wait()
		close(s.doneCh)
	})
}

// checkUnmounted is called when the last connection has ended, which is how an unmount from Finder or a
// terminal shows.
func (s *Server) checkUnmounted(ctx context.Context) {
	for range 20 {
		if !s.mounted || ctx.Err() != nil {
			return
		}
		if gone, err := isGone(s.export); err == nil && gone {
			s.stop()
			return
		}
		time.Sleep(250 * time.Millisecond)
	}
}

func (s *Server) Unmount() error {
	if s.mounted {
		if out, err := exec.Command("umount", s.mountPoint).CombinedOutput(); err != nil {
			if gone, gerr := isGone(s.export); gerr != nil || !gone {
				return fmt.Errorf("%w: %s", err, strings.TrimSpace(string(out)))
			}
		}
	}
	s.stop()
	return nil
}

// Detach takes the mount away even when programs still use it. A mount without its server would make
// every program hang that comes near it.
func (s *Server) Detach() error {
	var err error
	if s.mounted {
		var out []byte
		if out, err = exec.Command("umount", "-f", s.mountPoint).CombinedOutput(); err != nil {
			err = fmt.Errorf("%w: %s", err, strings.TrimSpace(string(out)))
		}
	}
	s.stop()
	return err
}
