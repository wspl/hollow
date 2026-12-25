package dirsync

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"

	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/durable"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/names"
	hsync "github.com/wspl/hollow/internal/sync"
)

// placeTask is one file or symlink whose content must change on disk.
type placeTask struct {
	rel string
	pe  *hsync.ProjectedEntry
}

// placer writes projected files into a bidirectional folder, one durable batch at a time.
type placer struct {
	fc       FolderConfig
	eng      *hsync.Engine
	env      materializeEnv
	baseline map[string]*BaselineEntry
	tmpDir   string
	rep      *FolderReport
	opener   *dirOpener
	matcher  *folderIgnoreMatcher

	uses       map[string]int // blob -> how many extents still to be placed reference it
	sources    map[string]localBlobLoc
	madeDirs   map[string]bool
	needRescan bool
}

func newPlacer(fc FolderConfig, eng *hsync.Engine, env materializeEnv, baseline map[string]*BaselineEntry, tmpDir string, rep *FolderReport, tasks []placeTask) *placer {
	p := &placer{
		fc: fc, eng: eng, env: env, baseline: baseline, tmpDir: tmpDir, rep: rep,
		uses:     make(map[string]int),
		madeDirs: make(map[string]bool),
	}
	wanted := make(map[string]bool)
	for _, t := range tasks {
		for _, ex := range t.pe.Extents {
			p.uses[ex.BlobHash]++
			wanted[ex.BlobHash] = true
		}
	}
	p.sources = make(map[string]localBlobLoc)
	if len(wanted) > 0 {
		for h, loc := range env.localSources(wanted) {
			p.sources[h] = loc
		}
	}
	return p
}

func (p *placer) abs(rel string) string {
	return names.Join(p.fc.LocalDir, rel)
}

type guardVerdict int

const (
	guardClear   guardVerdict = iota // dst is absent, or exactly what the last sync left there
	guardChanged                     // dst holds a local change that is not synced yet
	guardLeft                        // dst cannot be written, which is in the report
)

// checkTarget is the TOCTOU guard: never overwrite an untracked or locally edited file.
func checkTarget(dstAbs string, b *BaselineEntry) (guardVerdict, error) {
	if b == nil {
		_, err := os.Lstat(dstAbs)
		switch {
		case err == nil:
			return guardChanged, nil
		case os.IsNotExist(err) || errors.Is(err, syscall.ENOTDIR):
			return guardClear, nil
		}
		return guardClear, err
	}
	matches, exists, err := diskMatchesBaseline(dstAbs, b)
	switch {
	case err != nil:
		return guardClear, err
	case exists && (!matches || b.Kind == meta.KindDir): // a directory that is still there has something new in it
		return guardChanged, nil
	}
	return guardClear, nil
}

type placement struct {
	placeTask
	dst     string
	tmp     string
	put     *filePut // nil for symlinks
	verdict guardVerdict
	why     error          // of guardLeft
	entry   *BaselineEntry // set once in place
}

const (
	tmpFilePrefix = "put_"
	tmpLinkPrefix = "sym_"
)

// removeStaleDownloads deletes partial downloads. It is called when everything is in place, so
// nobody wants them anymore.
func removeStaleDownloads(root string) {
	dir := filepath.Join(root, stagingDirName)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), tmpFilePrefix) || strings.HasPrefix(e.Name(), tmpLinkPrefix) || strings.HasPrefix(e.Name(), durable.TempPrefix) {
			_ = os.Remove(filepath.Join(dir, e.Name()))
		}
	}
	_ = os.Remove(dir) // only if empty
}

// placeBatch downloads a batch under temporary names, makes it durable, and only then renames it
// into place. Local edits are checked for before the download and again right before each rename.
// If a download fails, the files that are complete are still placed before the error is returned.
func (p *placer) placeBatch(ctx context.Context, tasks []placeTask) (err error) {
	var batch []*placement
	var puts []*filePut
	defer func() {
		for _, pl := range batch {
			// After an error, partial files wait for the next attempt, unless the disk is full.
			if pl.entry == nil && pl.tmp != "" && (err == nil || pl.put == nil || pl.verdict != guardClear || durable.NoSpace(err)) {
				_ = os.Remove(pl.tmp)
			}
		}
	}()

	if err := requireMarker(p.fc.LocalDir); err != nil {
		return err
	}
	for _, t := range tasks {
		if err := ctx.Err(); err != nil {
			return err
		}
		pl := &placement{placeTask: t, dst: p.abs(t.rel)}
		if err := p.opener.allowIn(t.rel); err != nil {
			return err
		}
		if dir := filepath.Dir(pl.dst); !p.madeDirs[dir] {
			if err := mkdirBelow(p.fc.LocalDir, dir, 0o755); err != nil {
				if p.rep.leaveUnplaced(t.rel, err) {
					continue
				}
				return err
			}
			p.madeDirs[dir] = true
		}
		verdict, err := checkTarget(pl.dst, p.baseline[t.rel])
		if err != nil {
			if p.rep.leaveUnplaced(t.rel, err) {
				continue
			}
			return err
		}
		if verdict != guardClear {
			aside, ok := "", false
			if p.baseline[t.rel] == nil {
				aside, ok = clearWay(p.fc.LocalDir, t.rel, p.matcher)
			}
			if !ok {
				if p.baseline[t.rel] != nil || !p.rep.denySpelling(p.fc.LocalDir, t.rel) {
					p.needRescan = true // keep the local change and the old baseline, and look at the file again
				}
				continue
			}
			p.env.touched(t.rel, true)
			p.env.touched(aside, true)
		}
		switch t.pe.Kind {
		case meta.KindSymlink:
			pl.tmp = filepath.Join(p.tmpDir, tmpLinkPrefix+randomHex(6))
			if err := os.Symlink(names.ToDisk(t.pe.Target), pl.tmp); err != nil {
				if isSymlinkPrivilegeErr(err) || isPathErr(err) {
					p.rep.deny(t.rel, noLinks, err)
					continue
				}
				return fmt.Errorf("create symlink %s: %w", t.rel, err)
			}
		case meta.KindFile:
			// The name lets the next attempt recognize it.
			pl.tmp = filepath.Join(p.tmpDir, tmpFilePrefix+crypto.HashHex(crypto.HashBytes([]byte(t.rel + "\x00" + t.pe.ContentHash)))[:24])
			pl.put = &filePut{tmpPath: pl.tmp, extents: t.pe.Extents, size: t.pe.Size, mode: t.pe.Mode, mtimeNS: t.pe.MtimeNS, resume: true}
			puts = append(puts, pl.put)
		default:
			continue
		}
		batch = append(batch, pl)
	}

	fetchErr := p.env.fetcher.writeFiles(ctx, puts, p.eng.LookupLiveBlob, p.sources)
	if err := ctx.Err(); err != nil {
		return err
	}
	ready := batch
	if fetchErr != nil {
		ready = nil
		for _, pl := range batch {
			if pl.put == nil || pl.put.done.Load() {
				ready = append(ready, pl)
			}
		}
	}
	if err := p.install(ctx, ready); err != nil {
		return err
	}
	if fetchErr != nil {
		return fmt.Errorf("materialize: %w", fetchErr)
	}
	return nil
}

func (p *placer) install(ctx context.Context, batch []*placement) error {
	var tmps []string
	for _, pl := range batch {
		if pl.put != nil {
			tmps = append(tmps, pl.tmp)
		}
		p.env.touched(pl.rel, false)
	}
	if err := durable.Files(ctx, tmps); err != nil {
		return fmt.Errorf("sync downloaded files: %w", err)
	}

	intents := make([]*BaselineEntry, len(batch))
	for i, pl := range batch {
		intents[i] = planned(pl.rel, pl.pe)
	}
	if err := p.env.plan(applyLog{Places: intents}); err != nil {
		return err
	}
	// The baseline is only read here; it is updated below, from one goroutine.
	placeErr := parallelEach(ctx, durable.RenameWorkers, len(batch), func(i int) error { return p.rename(batch[i]) })

	var placedRels, placedAbs []string
	for _, pl := range batch {
		switch {
		case pl.entry != nil:
			placedRels = append(placedRels, pl.rel)
			placedAbs = append(placedAbs, pl.dst)
		case pl.verdict == guardChanged:
			p.needRescan = true
		case pl.verdict == guardLeft:
			p.rep.leaveUnplaced(pl.rel, pl.why)
		}
	}
	// The baseline must never claim a file whose rename a power cut can still undo: the next scan
	// would take the missing file for a local deletion and pass that on to every device.
	if err := durable.Renames(ctx, p.tmpDir, placedAbs); err != nil {
		return fmt.Errorf("sync placed files: %w", err)
	}
	for _, pl := range batch {
		if pl.entry == nil {
			continue
		}
		p.baseline[pl.rel] = pl.entry
		p.rep.RemoteApplied++
		for _, ex := range pl.pe.Extents {
			if p.uses[ex.BlobHash]--; p.uses[ex.BlobHash] > 0 {
				p.sources[ex.BlobHash] = localBlobLoc{AbsPath: pl.dst, Offset: ex.FileOffset, Length: ex.Length}
			}
		}
	}
	if len(placedRels) > 0 {
		if err := p.env.placed(placedRels); err != nil {
			return err
		}
	}
	return placeErr
}

func (p *placer) rename(pl *placement) error {
	verdict, err := checkTarget(pl.dst, p.baseline[pl.rel])
	switch {
	case err != nil && isPathErr(err):
		pl.verdict, pl.why = guardLeft, err
		return nil
	case err != nil: // unreadable right now; leave it alone and look again
		pl.verdict = guardChanged
		return nil
	case verdict != guardClear:
		pl.verdict = verdict
		return nil
	}
	// The temporary file was kept writable for its owner; apply the exact mode now.
	if pl.put != nil && runtime.GOOS != "windows" && pl.pe.Mode != 0 && filePerm(pl.pe.Mode)&0o600 != 0o600 {
		_ = os.Chmod(pl.tmp, filePerm(pl.pe.Mode))
	}
	// What is recorded is what is renamed. A look at the target afterwards may find that the user has
	// moved it on, and it would be neither here nor a local change.
	e := planned(pl.rel, pl.pe)
	fi, err := os.Lstat(pl.tmp)
	if err != nil {
		return fmt.Errorf("place %s: %w", pl.rel, err)
	}
	e.DevID, e.InoID = getFileIdentity(pl.tmp, fi)
	e.MtimeNS = fi.ModTime().UnixNano()
	e.Mode = uint32(fi.Mode().Perm())
	if pl.pe.Kind == meta.KindFile {
		e.Size = fi.Size()
	}
	if err := replaceFileInBatch(pl.tmp, pl.dst); err != nil {
		switch {
		case isPathErr(err):
			pl.verdict, pl.why = guardLeft, err
			return nil
		case errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOTDIR):
			pl.verdict = guardChanged // someone removed or replaced its directory just now
			return nil
		}
		return fmt.Errorf("replace %s: %w", pl.rel, err)
	}
	pl.entry = e
	return nil
}
