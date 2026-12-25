package vfs

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/durable"
	"github.com/wspl/hollow/internal/meta"
)

// Several names for one file
//
// Machines that share a drive know every file at one place. With sync, a second name is therefore a copy.
// That is what programs need that make a link to put a finished file in its place, as git does, and content
// that is in the cloud is not copied there.

const copyPrefix = "copy_" // of files in the staging directory

// copyFile makes parent/name a copy of ino. With instead, that is another name of ino now.
func (f *FS) copyFile(ino, parent int64, name string, instead bool) (*meta.Inode, error) {
	mu := f.inoLock(ino)
	mu.Lock()
	defer mu.Unlock()
	src, err := f.stagedPath(ino)
	if err != nil {
		return nil, err
	}
	f.writersMu.Lock()
	if w := f.writers[ino]; w != nil {
		src = w.localPath
	}
	f.writersMu.Unlock()

	staged, size := "", int64(0)
	if src != "" {
		if staged, size, err = f.copyStaged(src); err != nil {
			return nil, err
		}
	}
	n, err := f.meta.CopyFile(ino, parent, name, staged, size, instead)
	if err != nil && staged != "" {
		f.cache.RemoveStagingFile(0, staged)
	}
	return n, err
}

// copyStaged copies a staged file, and returns the name of the copy in the staging directory.
func (f *FS) copyStaged(src string) (name string, size int64, err error) {
	var random [12]byte
	_, _ = rand.Read(random[:])
	name = copyPrefix + hex.EncodeToString(random[:])
	in, err := cache.OpenStaged(src, os.O_RDONLY)
	if errors.Is(err, os.ErrNotExist) {
		return "", 0, fmt.Errorf("the content of a file that is not in the cloud yet is missing: %w", err)
	}
	if err != nil {
		return "", 0, err
	}
	defer in.Close()
	fi, err := in.Stat()
	if err != nil {
		return "", 0, err
	}
	if _, full := f.cache.StagingSpace(fi.Size()); full {
		f.packer.TriggerUrgent()
		return "", 0, f.errDiskFull()
	}
	dst := f.cache.StagingFilePath(0, name)
	out, err := cache.OpenStaged(dst, os.O_CREATE|os.O_EXCL|os.O_RDWR)
	if err != nil {
		return "", 0, err
	}
	size, err = io.Copy(out, in)
	if err = errors.Join(err, out.Close()); err == nil {
		err = durable.WriteOut(dst) // the original may be written out already, and go
	}
	if err != nil {
		_ = os.Remove(dst)
		return "", 0, err
	}
	f.cache.AddStagingBytes(size)
	return name, size, nil
}

// separateNames gives every name a file of its own, for a drive that was used without sync before. This is
// done before anybody can remove one of the names. If it fails, there is no sync until it works.
func (f *FS) separateNames() error {
	if f.syncState.separate {
		return nil
	}
	names, err := f.meta.SecondNames()
	if err != nil {
		return err
	}
	for _, e := range names {
		_, err := f.copyFile(e.Ino, e.Parent, e.Name, true)
		if err != nil && !errors.Is(err, meta.ErrNotFound) && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("copy %q, which is another name of a file: %w", e.Name, err)
		}
	}
	f.syncState.separate = true
	if len(names) > 0 {
		log.Printf("sync: %d files that had several names are files of their own now", len(names))
		f.invalidateAllCaches()
	}
	return nil
}

// removeUnusedCopies removes copies that were made just before the program ended.
func (f *FS) removeUnusedCopies() int {
	entries, _ := filepath.Glob(filepath.Join(f.cache.StagingDir(), copyPrefix+"*"))
	if len(entries) == 0 {
		return 0
	}
	used, err := f.meta.StagedNames(copyPrefix)
	if err != nil {
		return 0
	}
	removed := 0
	for _, p := range entries {
		if name := filepath.Base(p); !used[name] && strings.HasPrefix(name, copyPrefix) {
			f.cache.RemoveStagingFile(0, name)
			removed++
		}
	}
	return removed
}
