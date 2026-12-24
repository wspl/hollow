//go:build !linux && !windows && !(darwin && cgo && cgofuse)

package fusemount

import (
	"errors"

	"github.com/wspl/hollow/internal/vfs"
)

type Server struct{}

func Available() bool    { return false }
func DriverName() string { return "nfs-only" }

func Mount(mountPoint string, hfs *vfs.FS, opt Options) (*Server, error) {
	return nil, errors.New("macOS FUSE support requires building with '-tags cgofuse' after installing macFUSE 5.5+ (FSKit) or FUSE-T; or use '--mode nfs' for zero-dependency loopback NFSv3")
}

func (s *Server) Wait()          {}
func (s *Server) Unmount() error { return nil }
func (s *Server) Detach() error  { return nil }
