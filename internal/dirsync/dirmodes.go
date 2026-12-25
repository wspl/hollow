package dirsync

import (
	"os"
	"runtime"
	"slices"
	"strconv"

	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/names"
)

// Permissions of directories
//
// A directory that arrives gets the permissions that it has elsewhere, like files. After that, changes are
// synced, and only changes: what differs already when two folders are joined stays different. For that, the
// baseline has the permissions on disk (Mode) and, in HeadRev, those that the vault had when they were last
// put into effect here.

// dirRevPending is the HeadRev of a directory that does not have its permissions yet.
const dirRevPending = "mode pending"

// dirRev is the HeadRev of a directory.
func dirRev(mode uint32) string { return "mode " + strconv.FormatUint(uint64(mode&0o777), 8) }

// sharedDirMode returns the permissions of a directory that are told to other machines. If its owner
// cannot read it, that is a matter of this machine: elsewhere, nobody could sync it anymore.
func sharedDirMode(mode uint32) (uint32, bool) {
	mode &= 0o777
	if mode&0o500 != 0o500 {
		return 0o755, false
	}
	return mode, true
}

// openedDir is a read-only directory that is writable for as long as a pass changes what is in it.
type openedDir struct {
	RelPath string `json:"path"`
	InoID   uint64 `json:"ino"`
	Mode    uint32 `json:"mode"` // to give back; 0: it is about to be deleted, and another may get its number
}

// dirOpener makes read-only directories writable. They are read-only to protect what is in them from
// mistakes, and files that are read-only are replaced as well. A directory that its owner cannot read is
// left alone, and so is the root of the folder.
type dirOpener struct {
	root   string
	plan   func(applyLog) error
	seen   map[string]bool
	opened []openedDir
}

func newDirOpener(root string, plan func(applyLog) error) *dirOpener {
	return &dirOpener{root: root, plan: plan, seen: make(map[string]bool)}
}

// allow prepares changes in the directory rel or, if it does not exist yet, in the one above it that does.
func (o *dirOpener) allow(rel string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	for ; rel != "" && !o.seen[rel]; rel = parentRel(rel) {
		o.seen[rel] = true
		abs := names.Join(o.root, rel)
		fi, err := os.Lstat(abs)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil || !fi.IsDir() || fi.Mode()&0o700 != 0o500 {
			return nil
		}
		_, ino := getFileIdentity(abs, fi)
		d := openedDir{RelPath: rel, InoID: ino, Mode: uint32(fi.Mode().Perm())}
		if err := o.plan(applyLog{Opened: []openedDir{d}}); err != nil {
			return err
		}
		if os.Chmod(abs, fi.Mode().Perm()|0o200) == nil { // otherwise it belongs to someone else, and the change will fail
			o.opened = append(o.opened, d)
		}
		return nil
	}
	return nil
}

// allowIn is allow for the directories of many paths.
func (o *dirOpener) allowIn(rels ...string) error {
	for _, rel := range rels {
		if err := o.allow(parentRel(rel)); err != nil {
			return err
		}
	}
	return nil
}

// moved follows a directory to its new path.
func (o *dirOpener) moved(from, to string) {
	for i, d := range o.opened {
		if d.RelPath == from {
			o.opened[i].RelPath = to
		} else if len(d.RelPath) > len(from) && d.RelPath[:len(from)+1] == from+"/" {
			o.opened[i].RelPath = to + d.RelPath[len(from):]
		}
	}
	clear(o.seen)
}

// removing prepares deleting an empty directory.
func (o *dirOpener) removing(rel string) error {
	if err := o.allowIn(rel); err != nil {
		return err
	}
	i := slices.IndexFunc(o.opened, func(d openedDir) bool { return d.RelPath == rel })
	if i < 0 {
		return nil
	}
	d := o.opened[i]
	if err := d.giveBack(names.Join(o.root, rel)); err != nil {
		return nil // it is somewhere else
	}
	o.opened = slices.Delete(o.opened, i, i+1)
	clear(o.seen)
	d.Mode = 0
	return o.plan(applyLog{Opened: []openedDir{d}})
}

// was returns the permissions that a directory had before it was opened.
func (o *dirOpener) was(rel string, mode uint32) uint32 {
	for _, d := range o.opened {
		if d.RelPath == rel {
			return d.Mode
		}
	}
	return mode
}

// close gives the directories their permissions back. Those that are not where they were stay in opened:
// the disk is gone, or the user has moved them. The next scan finds them, see closeOpened.
func (o *dirOpener) close() {
	var left []openedDir
	for _, d := range slices.Backward(o.opened) {
		if d.giveBack(names.Join(o.root, d.RelPath)) != nil {
			left = append(left, d)
		}
	}
	o.opened = left
}

func (d openedDir) giveBack(abs string) error {
	fi, err := os.Lstat(abs)
	if err != nil {
		return err
	}
	if _, ino := getFileIdentity(abs, fi); !fi.IsDir() || ino != d.InoID {
		return os.ErrNotExist
	}
	if uint32(fi.Mode().Perm()) != d.Mode|0o200 {
		return nil // the user has changed them since
	}
	return os.Chmod(abs, os.FileMode(d.Mode))
}

// closeOpened does what close could not do, because the process died or the disk went away.
func (fs *folderState) closeOpened(dir string, disk map[string]*diskEntry) error {
	if len(fs.applying.Opened) == 0 {
		return nil
	}
	opened := make(map[uint64]openedDir)
	for _, d := range fs.applying.Opened {
		if d.Mode == 0 {
			delete(opened, d.InoID)
		} else if _, ok := opened[d.InoID]; !ok { // the first one is from before all of this
			opened[d.InoID] = d
		}
	}
	for _, b := range fs.baseline { // the pass has given it these permissions since
		if d, ok := opened[b.InoID]; ok && b.Kind == meta.KindDir && b.Mode == d.Mode|0o200 {
			delete(opened, b.InoID)
		}
	}
	for rel, de := range disk { // it may have moved since
		d, ok := opened[de.InoID]
		if !ok || de.Kind != meta.KindDir {
			continue
		}
		abs := names.Join(dir, rel)
		if err := d.giveBack(abs); err != nil {
			if err := requireMarker(dir); err != nil {
				return err
			}
			continue
		}
		if fi, err := os.Lstat(abs); err == nil && fi.IsDir() {
			de.Mode = uint32(fi.Mode().Perm())
		}
	}
	return nil
}
