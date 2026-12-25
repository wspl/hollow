//go:build !windows

package dirsync

import (
	"errors"
	"os"
	"syscall"
)

func getFileIdentity(_ string, fi os.FileInfo) (dev uint64, ino uint64) {
	if fi == nil {
		return 0, 0
	}
	if st, ok := fi.Sys().(*syscall.Stat_t); ok && st != nil {
		return uint64(st.Dev), uint64(st.Ino)
	}
	return 0, 0
}

func openShared(path string) (*os.File, error) { return os.Open(path) }

func hideTempDir(_ string) {}

// clearReadOnly does nothing here: only Windows refuses to move, replace, or delete read-only files.
func clearReadOnly(string) {}

func isLockedFileErr(_ error) bool { return false }

// isPathErr reports that something cannot be written because of where it goes, or of what is there:
// permissions, files that nobody may change, or names that the filesystem does not take. Everything
// else in the folder can still be.
func isPathErr(err error) bool {
	var errno syscall.Errno
	if !errors.As(err, &errno) {
		return false
	}
	switch errno {
	case syscall.EACCES, syscall.EPERM, syscall.EBUSY, syscall.ETXTBSY, syscall.EINVAL, syscall.EILSEQ,
		syscall.ENAMETOOLONG, syscall.ELOOP, syscall.EFBIG, syscall.ENOTSUP:
		return true
	}
	return errno == syscall.EOPNOTSUPP // the same as ENOTSUP on some systems
}

func isSymlinkPrivilegeErr(_ error) bool { return false }

// replaceFileInBatch is replaceFileAtomic for callers that make the rename durable themselves.
func replaceFileInBatch(tmpPath, dstPath string) error { return replaceFileAtomic(tmpPath, dstPath) }

func replaceFileAtomic(tmpPath, dstPath string) error {
	return os.Rename(tmpPath, dstPath)
}
