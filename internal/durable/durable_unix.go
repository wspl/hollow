//go:build !windows && !linux

package durable

import (
	"context"
	"os"
	"runtime"

	"golang.org/x/sys/unix"
)

const RenameWorkers = workers

// files makes the content of all files durable. fsync hands each file to the drive, and one
// full flush at the end empties the drive's own cache for all of them. On macOS (*os.File).Sync is
// that full flush, and repeating it per file is what makes many small files slow.
func files(ctx context.Context, paths []string) error {
	return syncBatch(ctx, paths, withFile)
}

// Renames makes the renames that put the given files in place durable.
func Renames(ctx context.Context, tmpDir string, placed []string) error {
	renamed(placed)
	return syncBatch(ctx, parentDirs(placed), func(dir string, fn func(f *os.File) error) error {
		return syncDir(dir, tmpDir, func(path string) error { return withFile(path, fn) })
	})
}

func syncBatch(ctx context.Context, paths []string, with func(path string, fn func(f *os.File) error) error) error {
	if len(paths) == 0 {
		return nil
	}
	if err := each(ctx, workers, len(paths)-1, func(i int) error {
		return with(paths[i], fsync)
	}); err != nil {
		return err
	}
	return with(paths[len(paths)-1], (*os.File).Sync)
}

// fsync gives a file to the drive, which may still write it after what it gets later.
func fsync(f *os.File) error { return unix.Fsync(int(f.Fd())) }

const barrierFsync = 85 // F_BARRIERFSYNC

// writeOut makes the drive write a file before anything it gets later. On macOS, that takes a tenth of
// the time of a full flush.
func writeOut(f *os.File) error {
	if runtime.GOOS == "darwin" {
		if _, err := unix.FcntlInt(f.Fd(), barrierFsync, 0); err == nil {
			return nil
		}
	}
	return f.Sync()
}

func withFile(path string, fn func(f *os.File) error) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	err = fn(f)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}
