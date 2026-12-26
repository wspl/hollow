// Package durable makes files survive a power cut. Until a file is flushed, its content, its name, and
// its removal reach the disk whenever the system likes, in any order.
package durable

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
)

const workers = 8

// TempPrefix starts the names of files that Renames makes for a moment on Windows. A crash can leave one.
const TempPrefix = ".tmp_flush_"

var onSync func(path string)

// OnSyncForTest calls fn after each flush of the content of a file.
func OnSyncForTest(fn func(path string)) { onSync = fn }

var onRenames func(placed []string)

// OnRenamesForTest calls fn when files have been put in place and that is not durable yet.
func OnRenamesForTest(fn func(placed []string)) { onRenames = fn }

func renamed(placed []string) {
	if onRenames != nil {
		onRenames(placed)
	}
}

func synced(path string, err error) error {
	if err == nil && onSync != nil {
		onSync(path)
	}
	return err
}

// File makes the content of f durable.
func File(f *os.File) error { return synced(f.Name(), f.Sync()) }

// HandOver does with f what fsync(2) does. On macOS, that gives it to the drive, which can still lose it
// if its power fails, and does not wait for the drive as File does. Everywhere else it is the same as File.
func HandOver(f *os.File) error { return synced(f.Name(), fsync(f)) }

// WriteOut makes sure that the content and the name of the file at path reach the disk before anything
// that is written later, such as a commit that relies on it. Where the system can keep that order
// without a full flush, which is on macOS, the file may not be durable yet on return.
func WriteOut(path string) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	err = synced(path, writeOut(f))
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}

// Files makes the content of all files durable.
func Files(ctx context.Context, paths []string) error {
	err := files(ctx, paths)
	for _, p := range paths {
		_ = synced(p, err)
	}
	return err
}

// FilesLeft is Files for files that may be deleted at any time, and then do not matter any more.
func FilesLeft(ctx context.Context, paths []string) error {
	var err error
	for range 10 {
		var left []string
		for _, p := range paths {
			if _, err := os.Lstat(p); err == nil {
				left = append(left, p)
			}
		}
		if len(left) == 0 {
			return nil
		}
		if err = Files(ctx, left); !errors.Is(err, os.ErrNotExist) {
			return err
		}
		paths = left
	}
	return err
}

// WriteFile replaces the file at path. After a power cut, it has either the old content or the new.
func WriteFile(path string, data []byte, perm os.FileMode) error {
	f, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err == nil {
		err = f.Chmod(perm)
	}
	if err == nil {
		err = File(f)
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(f.Name(), path)
	}
	if err == nil {
		err = Names(filepath.Dir(path))
	}
	return err
}

// Names makes what was created, renamed, and removed in dir durable.
func Names(dir string) error {
	return Renames(context.Background(), dir, []string{filepath.Join(dir, "x")})
}

// each calls fn for 0 to n-1 and returns the first error, after which it starts no more.
func each(ctx context.Context, workers, n int, fn func(i int) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var next atomic.Int64
	var wg sync.WaitGroup
	for range min(workers, n) {
		wg.Go(func() {
			for ctx.Err() == nil {
				i := int(next.Add(1)) - 1
				if i >= n {
					return
				}
				if err := fn(i); err != nil {
					cancel(err)
				}
			}
		})
	}
	wg.Wait()
	return context.Cause(ctx)
}

// syncDir makes the renames into a directory durable. Somebody can have deleted it since. Then the deletion
// is what has to last, in the directory that is left. If the disk is gone, which tmpDir is on, too, it is not
// known what will be there when it comes back.
func syncDir(dir, tmpDir string, sync func(path string) error) error {
	err := sync(dir)
	for errors.Is(err, fs.ErrNotExist) && filepath.Dir(dir) != dir {
		if _, gone := os.Stat(tmpDir); gone != nil {
			break
		}
		dir = filepath.Dir(dir)
		err = sync(dir)
	}
	return err
}

func parentDirs(paths []string) []string {
	seen := make(map[string]bool)
	var out []string
	for _, p := range paths {
		if d := filepath.Dir(p); !seen[d] {
			seen[d] = true
			out = append(out, d)
		}
	}
	return out
}
