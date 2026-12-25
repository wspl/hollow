package vfs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"

	"github.com/wspl/hollow/internal/durable"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/names"
)

const importIntentSuffix = ".offload.json"

// importIntent tells the next start how to end an offload that was interrupted. It lies next to the
// staged folder from before that is moved there until its link is in place.
type importIntent struct {
	Folder string   `json:"folder"`         // where the folder was, and where the link to the vault goes
	Staged string   `json:"staged"`         // where the folder is, below the staging directory
	Vault  string   `json:"vault"`          // where it shows in the vault
	Link   string   `json:"link"`           // what the link points to
	Drop   []string `json:"drop,omitempty"` // below Staged: what is not uploaded, or only the metadata has
}

// convert applies fn to every path. JSON can only hold names in the form of the vault.
func (in importIntent) convert(fn func(string) string) *importIntent {
	in.Folder, in.Staged, in.Link = fn(in.Folder), fn(in.Staged), fn(in.Link) // Vault is in that form already
	drop := make([]string, len(in.Drop))
	for i, rel := range in.Drop {
		drop[i] = fn(rel)
	}
	in.Drop = drop
	return &in
}

// imports are the offloads that can still be undone. Their files must not be uploaded yet, because that
// removes them from the staged folder.
type imports struct {
	mu   sync.Mutex
	held map[string]bool // by importIntent.Staged
}

func (im *imports) hold(staged string) {
	im.mu.Lock()
	defer im.mu.Unlock()
	if im.held == nil {
		im.held = make(map[string]bool)
	}
	im.held[staged] = true
}

func (im *imports) release(staged string) {
	im.mu.Lock()
	defer im.mu.Unlock()
	delete(im.held, staged)
}

func (im *imports) has(localPath string) bool {
	im.mu.Lock()
	defer im.mu.Unlock()
	if len(im.held) == 0 || localPath == "" {
		return false
	}
	first, _, _ := strings.Cut(filepath.ToSlash(localPath), "/")
	return im.held[first]
}

func (f *FS) isUploadHeld(n meta.Inode) bool {
	return f.isInodeUploadSkipped(n.Ino) || f.imports.has(n.LocalPath)
}

func (f *FS) importIntentPath(staged string) string {
	return filepath.Join(f.cache.StagingDir(), staged+importIntentSuffix)
}

func (f *FS) saveImport(in *importIntent) error {
	raw, err := json.Marshal(in.convert(names.FromDisk))
	if err != nil {
		return err
	}
	return durable.WriteFile(f.importIntentPath(in.Staged), raw, 0o600)
}

// forgetImport must be durable: found again later, the intent could undo something else.
func (f *FS) forgetImport(in *importIntent) error {
	if err := os.Remove(f.importIntentPath(in.Staged)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return durable.Names(f.cache.StagingDir())
}

func isLink(path string) bool {
	_, err := os.Readlink(path) // also reads junctions on Windows
	return err == nil
}

// finishImport puts the link in place once the metadata has everything about the folder. After an error,
// the offload can still be undone.
func (f *FS) finishImport(in *importIntent) error {
	if !isLink(in.Folder) {
		if err := createDirLink(in.Folder, in.Link); err != nil {
			return fmt.Errorf("create link %s -> %s: %w", in.Folder, in.Link, err)
		}
	}
	if err := durable.Names(filepath.Dir(in.Folder)); err != nil {
		return err
	}
	root := filepath.Join(f.cache.StagingDir(), in.Staged)
	for _, rel := range in.Drop {
		if filepath.IsLocal(rel) {
			removeAllForce(filepath.Join(root, rel))
			f.cache.PruneStagingParents(filepath.Dir(filepath.Join(root, rel)))
		}
	}
	if err := f.forgetImport(in); err != nil {
		log.Printf("warning: offload of %s: %v", in.Folder, err) // the next start does this step again
	}
	return nil
}

// undoImport puts the folder back. It is complete, because nothing of it has been uploaded.
func (f *FS) undoImport(in *importIntent) error {
	root := filepath.Join(f.cache.StagingDir(), in.Staged)
	if _, err := os.Lstat(root); err == nil {
		if isLink(in.Folder) {
			if err := os.Remove(in.Folder); err != nil {
				return err
			}
		}
		if _, err := os.Lstat(in.Folder); !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%s cannot be put back, because something else is there; it is in %s", in.Folder, root)
		}
		if err := os.Rename(root, in.Folder); err != nil {
			return err
		}
	}
	if err := durable.Names(filepath.Dir(in.Folder)); err != nil {
		return err
	}
	// The place in the vault was free when the offload began, and may only belong to someone else now if
	// the intent could not be removed long ago.
	recs, err := f.meta.ListOffloads()
	if err != nil {
		return err
	}
	ours := true
	for _, rec := range recs {
		if rec.VaultPath != in.Vault {
			continue
		}
		if rec.OrigPath != in.Folder {
			ours = false
		} else if err := f.meta.RemoveOffload(in.Folder); err != nil {
			return err
		}
	}
	if n, err := f.meta.LookupPath(in.Vault); err == nil && ours {
		parent, name, err := f.meta.LookupParentOf(n.Ino)
		if err != nil {
			return err
		}
		if err := f.meta.DeleteSubtree(n.Ino); err != nil {
			return err
		}
		f.syncOnRemoveDir(parent, name, n.ObjID, n.MergedObjs)
	} else if err != nil && !errors.Is(err, meta.ErrNotFound) {
		return err
	}
	if err := f.meta.Flush(); err != nil {
		return err
	}
	f.invalidateAllCaches()
	return f.forgetImport(in)
}

// recoverImports ends the offloads that a crash or a power cut has interrupted. It runs before anything
// is uploaded.
func (f *FS) recoverImports() {
	paths, _ := filepath.Glob(filepath.Join(f.cache.StagingDir(), "import_*"+importIntentSuffix))
	for _, p := range paths {
		var in importIntent
		raw, err := os.ReadFile(p)
		if err == nil {
			err = json.Unmarshal(raw, &in)
			in = *in.convert(names.ToDisk)
		}
		if err != nil || in.Staged+importIntentSuffix != filepath.Base(p) {
			log.Printf("recovery: cannot read %s: %v", p, err)
			continue
		}
		_, serr := os.Lstat(filepath.Join(f.cache.StagingDir(), in.Staged))
		moved := serr == nil || isLink(in.Folder) // else a power cut has undone the move
		rec, err := f.meta.GetOffload(in.Folder)
		if err == nil && rec.VaultPath == in.Vault && moved {
			if err = f.finishImport(&in); err == nil {
				log.Printf("recovery: finished the offload of %s", in.Folder)
			}
		} else if err = f.undoImport(&in); err == nil {
			log.Printf("recovery: the offload of %s was interrupted; the folder is back in its place", in.Folder)
		}
		if err != nil {
			log.Printf("recovery: WARNING offload of %s: %v", in.Folder, err)
			f.imports.hold(in.Staged)
		}
	}
}

// makeRestoredDurable flushes a restored folder before its copy in the vault is given up.
func makeRestoredDurable(ctx context.Context, root string) error {
	var files, names []string
	if err := filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		names = append(names, p)
		if d.Type().IsRegular() {
			files = append(files, p)
		}
		return nil
	}); err != nil {
		return err
	}
	if runtime.GOOS == "windows" { // flushing needs write access
		for _, p := range files {
			if fi, err := os.Stat(p); err == nil && fi.Mode()&0o200 == 0 {
				_ = os.Chmod(p, 0o600)
				defer os.Chmod(p, fi.Mode())
			}
		}
	}
	if err := durable.Files(ctx, files); err != nil {
		return err
	}
	return durable.Renames(ctx, root, names)
}
