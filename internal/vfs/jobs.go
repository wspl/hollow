package vfs

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/wspl/hollow/internal/fswalk"
	"github.com/wspl/hollow/internal/ignore"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/names"
	"github.com/wspl/hollow/internal/pack"
)

const offloadBatchSize = 4096

// compactJobThreshold switches huge offload jobs (> 50k files) from per-inode maps
// to O(batches) contiguous inode ranges + SQLite PK range aggregation.
var compactJobThreshold = 50_000

const (
	PolicyUpload      = "upload"
	PolicyDropCaches  = "drop-caches"
	PolicyIgnoreLocal = "ignore-local"
)

type OffloadOptions struct {
	SrcDir           string
	MountPoint       string
	VaultRelPath     string
	Policy           string // upload (default) | drop-caches | ignore-local
	EvictAfterUpload bool   // immediately release staging/local space after each pack commits
	DryRun           bool   // preview files/bytes/dropped caches without moving anything
}

type OffloadResult struct {
	JobID          string   `json:"job_id,omitempty"`
	OrigPath       string   `json:"orig_path"`
	VaultPath      string   `json:"vault_path"`
	Policy         string   `json:"policy"`
	EvictOnSync    bool     `json:"evict_on_sync"`
	DryRun         bool     `json:"dry_run"`
	Files          int      `json:"files"`
	Bytes          int64    `json:"bytes"`
	DroppedFiles   int      `json:"dropped_files,omitempty"`
	DroppedBytes   int64    `json:"dropped_bytes,omitempty"`
	DroppedDirs    []string `json:"dropped_dirs,omitempty"`
	LocalOnlyFiles int      `json:"local_only_files,omitempty"`
	LocalOnlyBytes int64    `json:"local_only_bytes,omitempty"`
}

type JobStatus struct {
	JobID             string     `json:"job_id"`
	OrigPath          string     `json:"orig_path"`
	VaultPath         string     `json:"vault_path"`
	RootIno           int64      `json:"root_ino"`
	Policy            string     `json:"policy"`
	EvictOnSync       bool       `json:"evict_on_sync"`
	State             string     `json:"state"` // running | completed | canceled
	StartedAt         time.Time  `json:"started_at"`
	FinishedAt        *time.Time `json:"finished_at,omitempty"`
	InitialFiles      int        `json:"initial_files"`
	InitialBytes      int64      `json:"initial_bytes"`
	SyncedFiles       int        `json:"synced_files"`
	SyncedBytes       int64      `json:"synced_bytes"`
	DedupedFiles      int        `json:"deduped_files"`
	DedupedBytes      int64      `json:"deduped_bytes"`
	SkippedFiles      int        `json:"skipped_files"`
	SkippedBytes      int64      `json:"skipped_bytes"`
	RemainingFiles    int        `json:"remaining_files"`
	RemainingBytes    int64      `json:"remaining_bytes"`
	SubtreeDirtyFiles int64      `json:"subtree_dirty_files"`
	SubtreeDirtyBytes int64      `json:"subtree_dirty_bytes"`
	ProgressPct       float64    `json:"progress_pct"`
}

type uploadJob struct {
	id          string
	origPath    string
	vaultPath   string
	rootIno     int64
	policy      string
	evictOnSync bool
	state       string // running | completed | canceled
	startedAt   time.Time
	finishedAt  *time.Time

	compact      bool
	inoRanges    []meta.InoRange
	initialFiles int
	initialSizes map[int64]int64 // non-compact only: initial inode -> initial byte size
	initialInos  []int64         // non-compact only
	initialBytes int64

	dedupedFiles int
	dedupedBytes int64
	dedupSeen    map[int64]bool // non-compact only
	canceledInos []int64
}

func appendInoRange(ranges []meta.InoRange, ino int64) []meta.InoRange {
	if n := len(ranges); n > 0 && ranges[n-1].Max+1 == ino {
		ranges[n-1].Max = ino
		return ranges
	}
	return append(ranges, meta.InoRange{Min: ino, Max: ino})
}

func inoInRanges(ranges []meta.InoRange, ino int64) bool {
	if len(ranges) == 0 {
		return false
	}
	i := sort.Search(len(ranges), func(i int) bool {
		return ranges[i].Max >= ino
	})
	return i < len(ranges) && ino >= ranges[i].Min && ino <= ranges[i].Max
}

func newJobID() string {
	var b [6]byte
	_, _ = rand.Read(b[:])
	return "job_" + hex.EncodeToString(b[:])
}

func canonicalizePath(p string) (string, error) {
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", err
	}
	parent := filepath.Dir(abs)
	if realParent, err := filepath.EvalSymlinks(parent); err == nil {
		abs = filepath.Join(realParent, filepath.Base(abs))
	}
	return abs, nil
}

func normalizePolicy(p string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(p)) {
	case "", PolicyUpload:
		return PolicyUpload, nil
	case PolicyDropCaches, "drop":
		return PolicyDropCaches, nil
	case PolicyIgnoreLocal, "local":
		return PolicyIgnoreLocal, nil
	default:
		return "", fmt.Errorf("unknown offload policy %q (want upload|drop-caches|ignore-local)", p)
	}
}

func (f *FS) onPackerFileSynced(events []pack.FileSyncEvent) {
	f.jobsMu.Lock()
	for _, ev := range events {
		if jid, ok := f.inoToJob[ev.Ino]; ok {
			j := f.jobs[jid]
			if j == nil || j.dedupSeen[ev.Ino] {
				continue
			}
			if ev.DedupedBytes > 0 {
				j.dedupSeen[ev.Ino] = true
				j.dedupedBytes += ev.DedupedBytes
				if ev.FullyDeduped {
					j.dedupedFiles++
				}
			}
			continue
		}
		if ev.DedupedBytes > 0 && len(f.compactJobs) > 0 {
			for _, j := range f.compactJobs {
				if j.state != "running" {
					continue
				}
				if inoInRanges(j.inoRanges, ev.Ino) {
					j.dedupedBytes += ev.DedupedBytes
					if ev.FullyDeduped {
						j.dedupedFiles++
					}
					break
				}
			}
		}
	}
	f.jobsMu.Unlock()

	if f.syncEng != nil {
		for _, ev := range events {
			f.syncOnFileCommitted(ev)
		}
	}
}

func (f *FS) isInodeUploadSkipped(ino int64) bool {
	f.jobsMu.Lock()
	skip := f.canceledInos[ino]
	f.jobsMu.Unlock()
	return skip
}

func (f *FS) registerOffloadJob(origPath, vaultPath string, rootIno int64, policy string, evictOnSync bool, tracked map[int64]int64, inoRanges []meta.InoRange, initialFiles int, initialBytes int64, compact bool) string {
	id := newJobID()
	now := time.Now()
	state := "running"
	var fin *time.Time
	if initialFiles == 0 {
		state = "completed"
		t := now
		fin = &t
	}
	j := &uploadJob{
		id:           id,
		origPath:     origPath,
		vaultPath:    vaultPath,
		rootIno:      rootIno,
		policy:       policy,
		evictOnSync:  evictOnSync,
		state:        state,
		startedAt:    now,
		finishedAt:   fin,
		compact:      compact,
		inoRanges:    inoRanges,
		initialFiles: initialFiles,
		initialBytes: initialBytes,
	}
	if !compact {
		inos := make([]int64, 0, len(tracked))
		for ino := range tracked {
			inos = append(inos, ino)
		}
		j.initialSizes = tracked
		j.initialInos = inos
		j.dedupSeen = make(map[int64]bool)
	}
	f.jobsMu.Lock()
	f.jobs[id] = j
	f.jobOrder = append(f.jobOrder, id)
	if compact {
		f.compactJobs = append(f.compactJobs, j)
	} else {
		for _, ino := range j.initialInos {
			f.inoToJob[ino] = id
		}
	}
	f.jobsMu.Unlock()
	return id
}

func (f *FS) buildJobStatus(j *uploadJob) JobStatus {
	f.jobsMu.Lock()
	st := JobStatus{
		JobID:        j.id,
		OrigPath:     j.origPath,
		VaultPath:    j.vaultPath,
		RootIno:      j.rootIno,
		Policy:       j.policy,
		EvictOnSync:  j.evictOnSync,
		State:        j.state,
		StartedAt:    j.startedAt,
		FinishedAt:   j.finishedAt,
		InitialFiles: j.initialFiles,
		InitialBytes: j.initialBytes,
		DedupedFiles: j.dedupedFiles,
		DedupedBytes: j.dedupedBytes,
	}
	compact := j.compact
	inos := j.initialInos
	sizes := j.initialSizes
	ranges := j.inoRanges
	f.jobsMu.Unlock()

	if compact {
		if cnts, err := f.meta.CountInodeRangesStates(ranges); err == nil {
			st.SyncedFiles = cnts.SyncedFiles
			st.SyncedBytes = cnts.SyncedBytes
			st.RemainingFiles = cnts.DirtyFiles
			st.RemainingBytes = cnts.DirtyBytes
			st.SkippedFiles = cnts.OtherFiles
			st.SkippedBytes = cnts.OtherBytes
			// Unlinked/deleted files are absent from inodes; count them as skipped so progress reaches 100%.
			present := cnts.SyncedFiles + cnts.DirtyFiles + cnts.OtherFiles
			if missing := st.InitialFiles - present; missing > 0 {
				st.SkippedFiles += missing
			}
			presentBytes := cnts.SyncedBytes + cnts.DirtyBytes + cnts.OtherBytes
			if missingBytes := st.InitialBytes - presentBytes; missingBytes > 0 {
				st.SkippedBytes += missingBytes
			}
		}
	} else {
		liveMap, err := f.meta.GetInodeStates(inos)
		if err == nil {
			for _, ino := range inos {
				initSz := sizes[ino]
				n, exists := liveMap[ino]
				if !exists {
					// Deleted/unlinked mid-upload -> automatically skipped so progress never stalls at 99%!
					st.SkippedFiles++
					st.SkippedBytes += initSz
					continue
				}
				switch n.State {
				case meta.StateCachedClean, meta.StateCloudOnly:
					st.SyncedFiles++
					st.SyncedBytes += n.Size
				case meta.StateLocalDirty:
					st.RemainingFiles++
					st.RemainingBytes += n.Size
				default:
					st.SkippedFiles++
					st.SkippedBytes += initSz
				}
			}
		}
	}

	if df, db, err := f.meta.CountSubtreeDirty(st.RootIno); err == nil {
		st.SubtreeDirtyFiles = df
		st.SubtreeDirtyBytes = db
	}

	if st.State == "running" && st.RemainingFiles == 0 {
		now := time.Now()
		f.jobsMu.Lock()
		if j.state == "running" {
			j.state = "completed"
			j.finishedAt = &now
		}
		st.State = j.state
		st.FinishedAt = j.finishedAt
		f.jobsMu.Unlock()
	}

	if st.InitialFiles == 0 {
		st.ProgressPct = 100.0
	} else {
		done := st.SyncedFiles + st.SkippedFiles
		st.ProgressPct = float64(done) * 100.0 / float64(st.InitialFiles)
		if st.ProgressPct > 100.0 {
			st.ProgressPct = 100.0
		}
	}
	return st
}

// ListJobs returns all offload upload jobs (newest first) with live self-healing progress.
func (f *FS) ListJobs() []JobStatus {
	f.jobsMu.Lock()
	jobs := make([]*uploadJob, 0, len(f.jobOrder))
	for i := len(f.jobOrder) - 1; i >= 0; i-- {
		if j := f.jobs[f.jobOrder[i]]; j != nil {
			jobs = append(jobs, j)
		}
	}
	f.jobsMu.Unlock()

	out := make([]JobStatus, 0, len(jobs))
	for _, j := range jobs {
		out = append(out, f.buildJobStatus(j))
	}
	return out
}

// GetJob returns live status for a specific job ID.
func (f *FS) GetJob(jobID string) (*JobStatus, error) {
	f.jobsMu.Lock()
	j := f.jobs[jobID]
	f.jobsMu.Unlock()
	if j == nil {
		return nil, fmt.Errorf("job %q not found", jobID)
	}
	st := f.buildJobStatus(j)
	return &st, nil
}

// ActiveJobCount returns the number of currently running upload jobs.
func (f *FS) ActiveJobCount() int {
	cnt := 0
	for _, st := range f.ListJobs() {
		if st.State == "running" {
			cnt++
		}
	}
	return cnt
}

// CancelJob stops scheduling any further uploads for the given job.
// If restore is true, it also restores the offloaded directory back to a normal local directory.
func (f *FS) CancelJob(ctx context.Context, jobID string, restore bool) (*JobStatus, error) {
	f.jobsMu.Lock()
	j := f.jobs[jobID]
	if j == nil {
		f.jobsMu.Unlock()
		return nil, fmt.Errorf("job %q not found", jobID)
	}
	now := time.Now()
	j.state = "canceled"
	j.finishedAt = &now
	rootIno := j.rootIno
	origPath := j.origPath
	f.jobsMu.Unlock()

	// Cancel ONLY files currently residing in the job's subtree (never stale initialInos
	// that were already unlinked or renamed out into another directory in the vault!).
	if nodes, err := f.meta.ListSubtreeInodes(rootIno); err == nil {
		f.jobsMu.Lock()
		for _, n := range nodes {
			if n.Kind == meta.KindFile {
				f.canceledInos[n.Ino] = true
				j.canceledInos = append(j.canceledInos, n.Ino)
			}
		}
		f.jobsMu.Unlock()
	}

	if restore {
		if _, _, err := f.RestoreLocalDir(ctx, origPath); err != nil {
			return nil, fmt.Errorf("canceled job %s, but restore failed: %w", jobID, err)
		}
	}
	st := f.buildJobStatus(j)
	return &st, nil
}

// cancelJobsForOrigPath returns the files that will not be uploaded, and those of them that would have been.
func (f *FS) cancelJobsForOrigPath(origPath string, offloadRootIno int64) (canceled, fresh []int64) {
	f.jobsMu.Lock()
	rootSet := map[int64]bool{}
	if offloadRootIno > 0 {
		rootSet[offloadRootIno] = true
	}
	now := time.Now()
	for _, j := range f.jobs {
		if j.origPath == origPath {
			if j.state == "running" {
				j.state = "canceled"
				j.finishedAt = &now
				if j.rootIno > 0 {
					rootSet[j.rootIno] = true
				}
			}
			// Include any inodes previously canceled by an earlier CancelJob(restore=false)
			// so RestoreLocalDir clears them completely without leaking canceledInos entries.
			canceled = append(canceled, j.canceledInos...)
			j.canceledInos = nil
		}
	}
	f.jobsMu.Unlock()

	// Mark ONLY files currently inside the offloaded subtree so files previously moved
	// out of the offloaded directory are never permanently poisoned in canceledInos.
	for r := range rootSet {
		if nodes, err := f.meta.ListSubtreeInodes(r); err == nil {
			f.jobsMu.Lock()
			for _, n := range nodes {
				if n.Kind == meta.KindFile {
					if !f.canceledInos[n.Ino] {
						fresh = append(fresh, n.Ino)
					}
					f.canceledInos[n.Ino] = true
					canceled = append(canceled, n.Ino)
				}
			}
			f.jobsMu.Unlock()
		}
	}
	return canceled, fresh
}

func (f *FS) clearCanceledInos(refs []meta.StagedRef, extraInos ...int64) {
	if len(refs) == 0 && len(extraInos) == 0 {
		return
	}
	f.jobsMu.Lock()
	for _, r := range refs {
		delete(f.canceledInos, r.Ino)
		delete(f.inoToJob, r.Ino)
	}
	for _, ino := range extraInos {
		delete(f.canceledInos, ino)
		delete(f.inoToJob, ino)
	}
	f.jobsMu.Unlock()
}

func (f *FS) clearCanceledIno(ino int64) {
	if ino <= 0 {
		return
	}
	f.jobsMu.Lock()
	delete(f.canceledInos, ino)
	delete(f.inoToJob, ino)
	f.jobsMu.Unlock()
}

// ListOffloadSummaries returns rich status for every offloaded directory.
func (f *FS) ListOffloadSummaries() ([]meta.OffloadSummary, error) {
	return f.meta.ListOffloadSummaries()
}

// OffloadLocalDirWithOptions offloads a real local directory into Hollow with configurable
// build-cache policy (upload | drop-caches | ignore-local), per-file evict-on-sync, and dry-run preview.
func (f *FS) OffloadLocalDirWithOptions(opt OffloadOptions) (*OffloadResult, error) {
	policy, err := normalizePolicy(opt.Policy)
	if err != nil {
		return nil, err
	}
	absSrc, err := canonicalizePath(opt.SrcDir)
	if err != nil {
		return nil, err
	}
	fi, err := os.Lstat(absSrc)
	if err != nil {
		return nil, err
	}
	if !fi.IsDir() {
		return nil, fmt.Errorf("%s is not a real directory (symlink or file)", absSrc)
	}
	vaultRelPath := opt.VaultRelPath
	if vaultRelPath == "" {
		vaultRelPath = path.Join("offloads", names.FromDisk(filepath.Base(absSrc)))
	}
	vaultRelPath = path.Clean("/" + vaultRelPath)
	if err := f.awaitIndex(); err != nil {
		return nil, err
	}
	if _, err := f.meta.LookupPath(vaultRelPath); err == nil {
		return nil, fmt.Errorf("vault path %q already exists", vaultRelPath)
	}

	res := &OffloadResult{
		OrigPath:    absSrc,
		VaultPath:   vaultRelPath,
		Policy:      policy,
		EvictOnSync: opt.EvictAfterUpload,
		DryRun:      opt.DryRun,
	}

	// Only load build-cache / .hollowignore matcher for drop-caches or ignore-local.
	// PolicyUpload (default) NEVER ignores or drops user files (and never reads .gitignore).
	var matcher *ignore.Matcher
	if policy == PolicyDropCaches || policy == PolicyIgnoreLocal {
		if matcher, err = ignore.LoadFromDir(absSrc); err != nil {
			return nil, err
		}
	}

	if opt.DryRun {
		ignoredDirs := make(map[string]bool)
		err = fswalk.WalkDirChunked(absSrc, fswalk.DefaultChunkSize, func(p string, d os.DirEntry, werr error) error {
			if werr != nil || p == absSrc {
				return werr
			}
			rel, err := filepath.Rel(absSrc, p)
			if err != nil {
				return err
			}
			parentRel := filepath.Dir(rel)
			isIgnored := ignoredDirs[parentRel] || (matcher != nil && matcher.Match(d.Name(), rel))
			if d.IsDir() {
				if isIgnored && !ignoredDirs[parentRel] && policy == PolicyDropCaches {
					res.DroppedDirs = append(res.DroppedDirs, filepath.ToSlash(rel))
				}
				if isIgnored {
					ignoredDirs[rel] = true
				}
				return nil
			}
			info, err := d.Info()
			if err != nil || !info.Mode().IsRegular() {
				return nil
			}
			if isIgnored {
				if policy == PolicyDropCaches {
					res.DroppedFiles++
					res.DroppedBytes += info.Size()
				} else {
					res.LocalOnlyFiles++
					res.LocalOnlyBytes += info.Size()
				}
				return nil
			}
			res.Files++
			res.Bytes += info.Size()
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("dry-run scan %s: %w", absSrc, err)
		}
		sort.Strings(res.DroppedDirs)
		return res, nil
	}

	hint := names.FromDisk(filepath.Base(absSrc)) // for whoever looks into the staging directory
	for len(hint) > 60 {
		_, n := utf8.DecodeLastRuneInString(hint)
		hint = hint[:len(hint)-n]
	}
	importRel := fmt.Sprintf("import_%d_%s", time.Now().UnixNano(), hint)
	stagedRoot := filepath.Join(f.cache.StagingDir(), importRel)

	mpBase := opt.MountPoint
	if len(mpBase) == 2 && mpBase[1] == ':' {
		// On Windows, filepath.Join("H:", "offloads") returns drive-relative "H:offloads";
		// append separator so it resolves to absolute "H:\offloads".
		mpBase += string(os.PathSeparator)
	}
	intent := &importIntent{
		Folder: absSrc,
		Staged: importRel,
		Vault:  vaultRelPath,
		Link:   names.Join(mpBase, strings.TrimPrefix(vaultRelPath, "/")),
	}
	f.imports.hold(importRel)
	if err := f.saveImport(intent); err != nil {
		f.imports.release(importRel)
		return nil, fmt.Errorf("prepare the offload of %s: %w", absSrc, err)
	}

	// Atomic zero-copy same-volume move!
	if err := os.Rename(absSrc, stagedRoot); err != nil {
		_ = f.forgetImport(intent)
		f.imports.release(importRel)
		return nil, fmt.Errorf("atomic move %s -> %s (cross-device?): %w", absSrc, stagedRoot, err)
	}

	var rootDir *meta.Inode
	undo := func(err error) error {
		if uerr := f.undoImport(intent); uerr != nil {
			return errors.Join(err, uerr) // the next start tries again, and until then nothing is uploaded
		}
		f.imports.release(importRel)
		return err
	}

	rootDir, err = f.meta.MkdirAll(strings.TrimPrefix(vaultRelPath, "/"), uint32(fi.Mode().Perm()))
	if err != nil {
		return nil, undo(err)
	}

	if matcher != nil {
		if matcher, err = ignore.LoadFromDir(stagedRoot); err != nil {
			return nil, undo(err)
		}
	}
	ignoredDirs := make(map[string]bool)
	dirInos := map[string]int64{".": rootDir.Ino}
	trackedInos := make(map[int64]int64)
	var inoRanges []meta.InoRange
	compactJob := false
	var pendingBatch []meta.OffloadNodeSpec

	flushBatch := func() error {
		if len(pendingBatch) == 0 {
			return nil
		}
		created, berr := f.meta.BatchCreateOffloadNodes(pendingBatch)
		pendingBatch = pendingBatch[:0]
		if berr != nil {
			return berr
		}
		for _, cn := range created {
			if cn.State != meta.StateLocalDirty {
				continue
			}
			inoRanges = appendInoRange(inoRanges, cn.Ino)
			if !compactJob {
				if res.Files > compactJobThreshold {
					compactJob = true
					trackedInos = nil
				} else {
					trackedInos[cn.Ino] = cn.Size
				}
			}
		}
		return nil
	}

	err = fswalk.WalkDirChunked(stagedRoot, fswalk.DefaultChunkSize, func(p string, d os.DirEntry, werr error) error {
		if werr != nil || p == stagedRoot {
			return werr
		}
		rel, err := filepath.Rel(stagedRoot, p)
		if err != nil {
			return err
		}
		parentRel := filepath.Dir(rel)
		name := names.FromDisk(d.Name())
		isIgnored := ignoredDirs[parentRel] || (matcher != nil && matcher.Match(name, rel))

		if isIgnored && policy == PolicyDropCaches {
			if d.IsDir() {
				if !ignoredDirs[parentRel] {
					res.DroppedDirs = append(res.DroppedDirs, filepath.ToSlash(rel))
					intent.Drop = append(intent.Drop, rel)
				}
				ignoredDirs[rel] = true
				return nil
			}
			info, err := d.Info()
			if err == nil && info.Mode().IsRegular() {
				res.DroppedFiles++
				res.DroppedBytes += info.Size()
			}
			if !ignoredDirs[parentRel] {
				intent.Drop = append(intent.Drop, rel)
			}
			return nil
		}

		parentIno, ok := dirInos[parentRel]
		if !ok {
			return fmt.Errorf("missing parent dir %q", parentRel)
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			target, err := os.Readlink(p)
			if err != nil {
				return err
			}
			pendingBatch = append(pendingBatch, meta.OffloadNodeSpec{
				ParentIno: parentIno,
				Name:      name,
				Kind:      meta.KindSymlink,
				Mode:      0o777,
				State:     meta.StateCachedClean,
				Size:      int64(len(target)),
				Target:    names.FromDisk(target),
			})
			intent.Drop = append(intent.Drop, rel)
			if len(pendingBatch) >= offloadBatchSize {
				return flushBatch()
			}
			return nil
		}
		if d.IsDir() {
			n, err := f.meta.Mkdir(parentIno, name, modeBits(info.Mode()))
			if err != nil {
				return err
			}
			dirInos[rel] = n.Ino
			if isIgnored {
				ignoredDirs[rel] = true
			}
			return nil
		}
		if info.Mode().IsRegular() {
			stgRel := filepath.Join(importRel, rel)
			state := meta.StateLocalDirty
			evictFlag := opt.EvictAfterUpload
			if isIgnored && policy == PolicyIgnoreLocal {
				state = meta.StateLocalOnly
				evictFlag = false
			}
			pendingBatch = append(pendingBatch, meta.OffloadNodeSpec{
				ParentIno:   parentIno,
				Name:        name,
				Kind:        meta.KindFile,
				Mode:        modeBits(info.Mode()),
				State:       state,
				Size:        info.Size(),
				MtimeNS:     info.ModTime().UnixNano(),
				LocalPath:   stgRel,
				EvictOnSync: evictFlag,
			})
			if state == meta.StateLocalDirty {
				res.Files++
				res.Bytes += info.Size()
			} else {
				res.LocalOnlyFiles++
				res.LocalOnlyBytes += info.Size()
			}
			if len(pendingBatch) >= offloadBatchSize {
				return flushBatch()
			}
		}
		return nil
	})
	if err == nil {
		err = flushBatch()
	}
	if err == nil {
		// Of an earlier offload of the same path, if any: that folder is no longer there.
		err = f.meta.RemoveOffload(absSrc)
	}
	if err == nil {
		err = f.meta.AddOffloadEx(absSrc, vaultRelPath, rootDir.Ino, policy, opt.EvictAfterUpload)
	}
	if err == nil {
		err = f.saveImport(intent)
	}
	if err == nil {
		err = f.meta.Flush()
	}
	if err != nil {
		return nil, undo(fmt.Errorf("index offloaded dir: %w", err))
	}
	sort.Strings(res.DroppedDirs)

	if err := f.finishImport(intent); err != nil {
		return nil, undo(err)
	}
	if res.Files == 0 && res.LocalOnlyFiles == 0 {
		removeAllForce(stagedRoot)
	}

	f.syncEnsureDirChain(vaultRelPath)
	f.syncEnsureSubtreeStructure(rootDir.Ino)
	res.JobID = f.registerOffloadJob(absSrc, vaultRelPath, rootDir.Ino, policy, opt.EvictAfterUpload, trackedInos, inoRanges, res.Files, res.Bytes, compactJob)
	f.imports.release(importRel)
	f.packer.Notify()
	return res, nil
}

// modeBits is the reverse of fileMode.
func modeBits(m os.FileMode) uint32 {
	bits := uint32(m.Perm())
	for flag, bit := range map[os.FileMode]uint32{os.ModeSetuid: 0o4000, os.ModeSetgid: 0o2000, os.ModeSticky: 0o1000} {
		if m&flag != 0 {
			bits |= bit
		}
	}
	return bits
}

// removeAllForce removes a path or subtree even when Windows FILE_ATTRIBUTE_READONLY bits are set
// (e.g., .git/objects or read-only build artifacts under dropped directories).
func removeAllForce(root string) {
	if err := os.RemoveAll(root); err == nil || runtime.GOOS != "windows" {
		return
	}
	_ = filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			_ = os.Chmod(p, 0o700)
		} else {
			_ = os.Chmod(p, 0o600)
		}
		return nil
	})
	_ = os.RemoveAll(root)
}
