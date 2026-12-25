package vfs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/wspl/hollow/internal/durable"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/names"
	hsync "github.com/wspl/hollow/internal/sync"
)

// restorePatience is how long a restore waits for programs that write into the directory.
var restorePatience = 10 * time.Second

// RestoreLocalDir reverses OffloadLocalDir: hydrates every file in the offloaded subtree
// back into a real local directory, verifies sizes, and atomically replaces the symlink/junction.
func (f *FS) RestoreLocalDir(ctx context.Context, origPath string) (fileCount int, totalBytes int64, err error) {
	absOrig, err := canonicalizePath(origPath)
	if err != nil {
		return 0, 0, err
	}
	rec, err := f.meta.GetOffload(absOrig)
	if err != nil {
		// Fallback to uncanonicalized Abs for records created prior to canonicalization.
		if alt, aerr := filepath.Abs(origPath); aerr == nil && alt != absOrig {
			if rec2, err2 := f.meta.GetOffload(alt); err2 == nil {
				absOrig, rec, err = alt, rec2, nil
			}
		}
		if err != nil {
			return 0, 0, fmt.Errorf("no offload record for %s: %w", absOrig, err)
		}
	}
	// Stop scheduling any new uploads for this offload immediately.
	canceled, fresh := f.cancelJobsForOrigPath(absOrig, rec.RootIno)
	done := false
	defer func() {
		if !done { // everything stays in the vault, and has to be uploaded
			f.clearCanceledInos(nil, fresh...)
			f.packer.TriggerUrgent()
		}
	}()
	fi, err := os.Lstat(absOrig)
	if err != nil && !os.IsNotExist(err) { // a restore that was interrupted may have removed the link
		return 0, 0, err
	}
	// Ensure origPath is still a link/reparse point before replacing it.
	if err == nil && fi.Mode()&os.ModeSymlink == 0 && fi.Mode().IsDir() {
		// On Windows, NTFS Junctions report ModeSymlink or ModeIrregular; if it's a normal real dir, abort safely!
		if _, rerr := os.Readlink(absOrig); rerr != nil {
			return 0, 0, fmt.Errorf("%s appears to be a real directory already, refusing to overwrite", absOrig)
		}
	}

	// Next to the folder, but without its name, which may be as long as a name can be.
	r := &restored{f: f, dir: filepath.Join(filepath.Dir(absOrig), fmt.Sprintf(".hollow-restore-%d", time.Now().UnixNano()))}
	defer func() {
		if err != nil {
			_ = os.RemoveAll(r.dir)
		}
	}()
	var state map[int64]inodeState
	for attempt := 1; ; attempt++ {
		if state, err = f.subtreeAtRest(ctx, rec.RootIno); err != nil {
			return 0, 0, fmt.Errorf("restore %s: %w", absOrig, err)
		}
		if err = r.fill(ctx, rec.RootIno); err != nil {
			return 0, 0, fmt.Errorf("hydrate restore %s: %w", absOrig, err)
		}
		if f.subtreeIs(rec.RootIno, state) {
			break
		}
		if attempt == 3 {
			err = errors.New("files in it are being changed all the time. Close the programs that use them, and try again")
			return 0, 0, fmt.Errorf("restore %s: %w", absOrig, err)
		}
		if err = os.RemoveAll(r.dir); err != nil {
			return 0, 0, err
		}
	}

	// Swap symlink/junction -> real restored directory.
	if err = os.Remove(absOrig); err != nil && !os.IsNotExist(err) {
		return 0, 0, fmt.Errorf("remove link %s: %w", absOrig, err)
	}
	if err = os.Rename(r.dir, absOrig); err != nil {
		return 0, 0, fmt.Errorf("rename restored dir into %s: %w", absOrig, err)
	}
	if r.renamed > 0 {
		log.Printf("restore: %d files in %s have other names now, because this system does not allow theirs", r.renamed, absOrig)
	}
	if err := durable.Names(filepath.Dir(absOrig)); err != nil {
		return 0, 0, fmt.Errorf("%s is restored, but its copy in the vault stays: %w", absOrig, err)
	}
	if !f.subtreeIs(rec.RootIno, state) { // by a program that has not noticed the change
		_ = f.meta.RemoveOffload(absOrig)
		return 0, 0, fmt.Errorf("%s is restored, but a program has just changed something in the vault, which therefore stays there as %s", absOrig, rec.VaultPath)
	}
	done = true
	_ = f.meta.RemoveOffload(absOrig)
	if refs, derr := f.meta.DeleteSubtreeWithRefs(rec.RootIno); derr == nil {
		for _, ref := range refs {
			f.unstage(ref.Ino, -1, ref.LocalPath)
		}
		f.finishUnstaging()
		f.clearCanceledInos(refs, canceled...)
	} else {
		f.clearCanceledInos(nil, canceled...)
	}
	f.invalidateAllCaches()
	return r.files, r.bytes, nil
}

// inodeState changes when a file or what is in a directory does, but not with an upload.
type inodeState struct{ size, mtime, ctime, gen int64 }

func (f *FS) subtreeState(root int64) (state map[int64]inodeState, open bool, err error) {
	nodes, err := f.meta.ListSubtreeInodes(root)
	if err != nil {
		return nil, false, err
	}
	state = make(map[int64]inodeState, len(nodes))
	for _, n := range nodes {
		state[n.Ino] = inodeState{n.Size, n.MtimeNS, n.CtimeNS, n.DirtyGen}
		open = open || f.isOpenForWrite(n.Ino)
	}
	return state, open, nil
}

// subtreeAtRest waits until no file is open for writing.
func (f *FS) subtreeAtRest(ctx context.Context, root int64) (map[int64]inodeState, error) {
	for deadline := time.Now().Add(restorePatience); ; {
		state, open, err := f.subtreeState(root)
		if err != nil || !open {
			return state, err
		}
		if time.Now().After(deadline) {
			return nil, errors.New("a program has a file in it open for writing. Close it, and try again")
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (f *FS) subtreeIs(root int64, state map[int64]inodeState) bool {
	now, open, err := f.subtreeState(root)
	if err != nil || open || len(now) != len(state) {
		return false
	}
	for ino, s := range now {
		if state[ino] != s {
			return false
		}
	}
	return true
}

// restored is a directory on the disk that is made from one in the vault.
type restored struct {
	f       *FS
	dir     string
	files   int
	bytes   int64
	renamed int

	insensitive bool // the disk takes "a" and "A" for the same name
	permissions []permission
}

type permission struct {
	path string
	mode os.FileMode
}

func (r *restored) fill(ctx context.Context, root int64) error {
	r.files, r.bytes, r.renamed, r.permissions = 0, 0, 0, nil
	if err := os.MkdirAll(r.dir, 0o755); err != nil {
		return err
	}
	_, err := os.Lstat(filepath.Join(filepath.Dir(r.dir), strings.ToUpper(filepath.Base(r.dir))))
	r.insensitive = err == nil
	if err := r.walk(ctx, root, r.dir); err != nil {
		return err
	}
	if err := makeRestoredDurable(ctx, r.dir); err != nil {
		return fmt.Errorf("flush %s: %w", r.dir, err)
	}
	// Permissions come last. Before, a directory must be writable, and a file has to be flushed.
	if runtime.GOOS != "windows" {
		for _, p := range slices.Backward(r.permissions) { // a directory after what is in it
			if err := os.Chmod(p.path, p.mode); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *restored) walk(ctx context.Context, ino int64, dstDir string) error {
	entries, err := r.f.meta.ListDir(ino)
	if err != nil {
		return err
	}
	slices.SortFunc(entries, func(a, b meta.DirEntry) int { return strings.Compare(a.Name, b.Name) })
	taken := make(map[string]bool)
	for _, e := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		id := fmt.Sprintf("%016x", e.Inode.Ino)
		name := hsync.LocalName(e.Name, id, runtime.GOOS == "windows")
		if r.insensitive {
			if taken[names.Fold(name)] {
				name = hsync.CaseConflictName(name, id)
			}
			taken[names.Fold(name)] = true
		}
		if name != e.Name {
			r.renamed++
		}
		dst := filepath.Join(dstDir, names.ToDisk(name))
		mode := fileMode(e.Inode.Mode)
		switch e.Inode.Kind {
		case meta.KindDir:
			if err := os.Mkdir(dst, mode|0o700); err != nil {
				return err
			}
			r.permissions = append(r.permissions, permission{dst, mode})
			if err := r.walk(ctx, e.Inode.Ino, dst); err != nil {
				return err
			}
		case meta.KindSymlink:
			if err := os.Symlink(names.ToDisk(e.Inode.Target), dst); err != nil {
				return err
			}
		case meta.KindFile:
			if err := r.file(ctx, e.Inode, dst, mode); err != nil {
				return fmt.Errorf("%s: %w", e.Name, err)
			}
		}
	}
	return nil
}

func (r *restored) file(ctx context.Context, n meta.Inode, dst string, mode os.FileMode) error {
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_EXCL, mode|0o600)
	if err != nil {
		return err
	}
	buf := make([]byte, min(1<<20, max(n.Size, 1)))
	var off int64
	for off < n.Size {
		k, rerr := r.f.ReadAt(ctx, n.Ino, buf[:min(int64(len(buf)), n.Size-off)], off)
		if k > 0 {
			if _, err := out.Write(buf[:k]); err != nil {
				_ = out.Close()
				return err
			}
			off += int64(k)
		}
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			_ = out.Close()
			return rerr
		}
	}
	if err := out.Close(); err != nil {
		return err
	}
	if off != n.Size {
		return fmt.Errorf("got %d of %d bytes", off, n.Size)
	}
	mt := time.Unix(0, n.MtimeNS)
	_ = os.Chtimes(dst, mt, mt)
	r.permissions = append(r.permissions, permission{dst, mode})
	r.files++
	r.bytes += off
	return nil
}

// fileMode returns the permissions in the form of Go, which has other bits for the first three.
func fileMode(mode uint32) os.FileMode {
	m := os.FileMode(mode & 0o777)
	for bit, flag := range map[uint32]os.FileMode{0o4000: os.ModeSetuid, 0o2000: os.ModeSetgid, 0o1000: os.ModeSticky} {
		if mode&bit != 0 {
			m |= flag
		}
	}
	return m
}
