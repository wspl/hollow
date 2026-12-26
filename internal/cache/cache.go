package cache

import (
	"errors"
	"bytes"
	"container/heap"
	"container/list"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wspl/hollow/internal/crypto"
)

// PutKind classifies an incoming clean cache object so the admission filter and
// S3-GDSF evictor can treat high-RTT tiny files, media head/tail metadata frames,
// and sequential streaming chunks according to their real cloud-latency cost.
type PutKind uint8

const (
	KindNormal    PutKind = iota // standard small/medium blob or random frame
	KindHeadTail                 // first/last 128 KiB of a large file (MP4 moov, EXIF, PDF xref, ZIP dir)
	KindSeqStream                // sequential streaming chunk (4 MiB movie/archive stream -> DRAM ring bypass)
	KindWriteBack                // freshly uploaded local file retained via KeepInCache
	KindPrefetch                 // speculatively unpacked neighbor blob from a whole-pack pull (does not enter Ghost unless actually read!)
	KindAhead                    // fetched on purpose before anybody reads it: more than fits into memory, so it goes to the disk
)

// Calibrated to high-RTT cloud storage (Google Drive: ~1.5s RTT, ~15 MiB/s downlink).
const (
	cloudAlphaSec         = 1.50
	cloudBetaSecPerByte   = 0.065 / (1024 * 1024)
	bigAdmissionThreshold = 1024 * 1024 // >= 1 MiB blobs use Ghost-First + DRAM admission on 1st touch
	ramMirrorMaxBytes     = 256 * 1024  // small blobs/frames <= 256 KiB mirror into hot RAM tier
	defaultMaxRAMBytes    = 192 * 1024 * 1024

	// Hollow V3 S3-GDSF aging parameters (validated across 12 workloads W01-W12):
	// sublinear size-density + capped log frequency + Main-eviction-driven aging prevents
	// stale tiny-file immortality on phase shifts without degrading scan resistance.
	gdsfMaxFreq        = 16.0
	gdsfSizeExp        = 0.40
	gdsfAgeFactor      = 0.15
	gdsfAgeTriggerFrac = 0.25
)

type CacheStats struct {
	Policy        string `json:"policy"`
	SSDBytes      int64  `json:"ssd_bytes"`
	SSDMaxBytes   int64  `json:"ssd_max_bytes"`
	RAMBytes      int64  `json:"ram_bytes"`
	RAMMaxBytes   int64  `json:"ram_max_bytes"`
	SmallBytes    int64  `json:"small_bytes"`
	MainBytes     int64  `json:"main_bytes"`
	GhostBytes    int64  `json:"ghost_bytes"`
	SmallCount    int    `json:"small_count"`
	MainCount     int    `json:"main_count"`
	GhostCount    int    `json:"ghost_count"`
	RAMCount      int    `json:"ram_count"`
	RAMHits       int64  `json:"ram_hits"`
	SSDHits       int64  `json:"ssd_hits"`
	SmallEvicts   int64  `json:"small_evicts"`
	MainEvicts    int64  `json:"main_evicts"`
	GhostPromotes int64  `json:"ghost_promotes"`
	SeqBypasses   int64  `json:"seq_bypasses"`
	SSDWriteBytes int64  `json:"ssd_write_bytes"`
}

type smallEntry struct {
	key         string
	size        int64
	cost        float64
	freq        int
	speculative bool // true for unread KindPrefetch neighbors -> never pushed to Ghost if evicted unread
}

type ghostEntry struct {
	key  string
	size int64
}

type ramEntry struct {
	key         string
	data        []byte
	bypassed    bool // true for 1st-touch sequential/large DRAM-only entries (never promote to SSD during 1st linear pass)
	specPrefetch bool // true for unread KindPrefetch neighbors held in DRAM until actually read by user!
}

type gdsfItem struct {
	key   string
	size  int64
	freq  float64
	cost  float64
	prio  float64
	epoch uint64 // last Main aging epoch in which this item was accessed
	index int
}

type gdsfHeap []*gdsfItem

func (h gdsfHeap) Len() int           { return len(h) }
func (h gdsfHeap) Less(i, j int) bool { return h[i].prio < h[j].prio }
func (h gdsfHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}
func (h *gdsfHeap) Push(x any) {
	it := x.(*gdsfItem)
	it.index = len(*h)
	*h = append(*h, it)
}
func (h *gdsfHeap) Pop() any {
	old := *h
	n := len(old)
	it := old[n-1]
	old[n-1] = nil
	it.index = -1
	*h = old[:n-1]
	return it
}

// Store manages local staging (dirty, never evicted) and clean read cache
// using Hollow S3-GDSF + Ghost-First Big Admission + DRAM Ring Bypass:
//   - DRAM Ring Buffer: holds sequential streaming chunks (0 SSD writes!) and hot small blobs/frames (0 syscalls!).
//   - Small FIFO (S, 10% SSD): probation filter that blocks one-hit wonders and scan storms (even 50k tiny-file greps).
//   - Main GDSF Pool (M, 90% SSD): ranks hot resident objects by L + (freq * cloudLatency(o)) / size(o).
//   - Ghost Queue (G, metadata-only): remembers evicted keys from S and DRAM-bypassed large blobs so reused objects promote to M.
type Store struct {
	stagingDir   string
	cacheDir     string
	maxBytes        int64
	smallCap        int64
	ghostCap        int64
	ramCap          int64
	stagingMaxBytes int64
	minFreeBytes    int64
	isPinned        func(blobHash string) bool

	mu sync.Mutex
	// SSD S3-GDSF state
	small  *list.List
	mSmall map[string]*list.Element
	smallB int64

	mainH             gdsfHeap
	mMain             map[string]*gdsfItem
	mainB             int64
	L                 float64
	mainEvictSinceAge int64
	ageEpoch          uint64

	ghost  *list.List
	mGhost map[string]*list.Element
	ghostB int64

	// Hot RAM + Sequential Stream Ring Buffer
	dram  *list.List
	mDram map[string]*list.Element
	dramB int64

	indexDirty     bool
	lastFreeCheck  time.Time
	cachedFreeByte int64
	staging        stagingDisk
	diskSpace      func(dir string) (free, total int64, err error)

	// Telemetry
	ramHits       atomic.Int64
	ssdHits       atomic.Int64
	smallEvicts   atomic.Int64
	mainEvicts    atomic.Int64
	ghostPromotes atomic.Int64
	seqBypasses   atomic.Int64
	ssdWriteBytes atomic.Int64
	evictedBytes  atomic.Int64
	stagingBytes  atomic.Int64
}

func New(stagingDir, cacheDir string, maxBytes int64) (*Store, error) {
	for _, d := range []string{
		stagingDir,
		filepath.Join(cacheDir, "blobs"),
		filepath.Join(cacheDir, "frames"),
	} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			return nil, err
		}
	}
	if maxBytes <= 0 {
		maxBytes = 20 * 1024 * 1024 * 1024 // 20 GiB default
	}
	ramCap := maxBytes / 4
	if ramCap > defaultMaxRAMBytes {
		ramCap = defaultMaxRAMBytes
	}
	stagingMax := max(maxBytes*2, 16*1024*1024)
	s := &Store{
		diskSpace:       diskSpaceBytes,
		stagingDir:      stagingDir,
		cacheDir:        cacheDir,
		maxBytes:        maxBytes,
		smallCap:        max(int64(1), maxBytes/10),
		ghostCap:        max(int64(1), maxBytes*2),
		ramCap:          ramCap,
		stagingMaxBytes: stagingMax,
		small:           list.New(),
		mSmall:          make(map[string]*list.Element),
		mMain:           make(map[string]*gdsfItem),
		ghost:           list.New(),
		mGhost:          make(map[string]*list.Element),
		dram:            list.New(),
		mDram:           make(map[string]*list.Element),
	}
	_ = s.loadAndScanExisting()
	s.SyncStagingBytes()
	return s, nil
}

// SetRAMCap overrides the in-memory hot/sequential ring buffer capacity (0 disables RAM caching).
func (s *Store) SetRAMCap(ramBytes int64) {
	if ramBytes < 0 {
		ramBytes = 0
	}
	s.mu.Lock()
	s.ramCap = ramBytes
	s.trimDRAMLocked()
	s.mu.Unlock()
}

func (s *Store) RAMCap() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ramCap
}

func (s *Store) MaxBytes() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.maxBytes
}

// EvictedBytes returns the monotonic count of bytes evicted from DRAM or SSD caches.
func (s *Store) EvictedBytes() int64 {
	return s.evictedBytes.Load()
}

// SetPinChecker installs a callback that protects pinned blob hashes from eviction.
func (s *Store) SetPinChecker(fn func(blobHash string) bool) {
	s.mu.Lock()
	s.isPinned = fn
	s.mu.Unlock()
}

// SetStagingMaxBytes configures the soft backpressure quota for dirty staging files (0 disables backpressure).
func (s *Store) SetStagingMaxBytes(limit int64) {
	if limit < 0 {
		limit = 0
	}
	s.mu.Lock()
	s.stagingMaxBytes = limit
	s.mu.Unlock()
}

func (s *Store) StagingMaxBytes() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stagingMaxBytes
}

func (s *Store) StagingBytes() int64 {
	return s.stagingBytes.Load()
}

func (s *Store) AddStagingBytes(delta int64) {
	if delta == 0 {
		return
	}
	for {
		cur := s.stagingBytes.Load()
		next := cur + delta
		if next < 0 {
			next = 0
		}
		if s.stagingBytes.CompareAndSwap(cur, next) {
			return
		}
	}
}

// SyncStagingBytes walks stagingDir to recompute exact on-disk dirty staging usage.
func (s *Store) SyncStagingBytes() int64 {
	var total int64
	_ = filepath.WalkDir(s.stagingDir, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if fi, serr := d.Info(); serr == nil {
			total += fi.Size()
		}
		return nil
	})
	s.stagingBytes.Store(total)
	return total
}

// AvailableBytes returns the currently available free bytes on the filesystem hosting dir (0 on error).
func AvailableBytes(dir string) int64 {
	avail, err := diskAvailableBytes(dir)
	if err != nil || avail < 0 {
		return 0
	}
	return avail
}

// AutoMinFreeBytes computes a sensible volume-aware emergency free-space floor for dir:
// 5% of total volume capacity, capped at 1 GiB (1024 MiB), floored at 64 MiB on volumes >= 512 MiB
// (or 1/8 of volume capacity on smaller volumes/tmpfs). This prevents OS ENOSPC without disabling
// clean caching on small VPS disks, containers, tmpfs mounts, or nearly-full drives.
func AutoMinFreeBytes(dir string) int64 {
	_, total, err := diskSpaceBytes(dir)
	if err != nil || total <= 0 {
		return 1024 * 1024 * 1024
	}
	return autoMinFreeForTotal(total)
}

func autoMinFreeForTotal(total int64) int64 {
	const (
		oneGiB = int64(1024) * 1024 * 1024
		minVol = int64(512) * 1024 * 1024
		minFlr = int64(64) * 1024 * 1024
	)
	if total <= 0 {
		return oneGiB
	}
	if total < minVol {
		return max(total/8, int64(1))
	}
	floor := total / 20 // 5% of total volume capacity
	if floor > oneGiB {
		floor = oneGiB
	}
	if floor < minFlr {
		floor = minFlr
	}
	return floor
}

// IsLowDisk reports whether the cache volume or that of the staging directory is currently below the
// configured minFreeBytes floor.
func (s *Store) IsLowDisk() bool {
	low, _ := s.StagingSpace(0)
	s.mu.Lock()
	defer s.mu.Unlock()
	return low || s.needsFreeSpaceLocked()
}

// stagingDisk is what is known about the disk of the staging directory.
type stagingDisk struct {
	checked time.Time
	free    int64
	total   int64
	written int64 // since then
}

// Nothing is staged in the last part of the disk. An upload has to be written into the metadata before
// its staged files can be removed, so a disk that is full of them would stay full.
const maxStagingReserve = 64 << 20

// SetDiskSpace replaces how the store finds out how much is free on the disk of a directory, and how much
// there is in all, for tests.
func (s *Store) SetDiskSpace(ask func(dir string) (free, total int64, err error)) {
	s.mu.Lock()
	s.diskSpace = ask
	s.staging, s.lastFreeCheck = stagingDisk{}, time.Time{}
	s.mu.Unlock()
}

// StagingSpace is called before incoming bytes are staged. low means that writers should wait until
// something has been uploaded, and full that there is no space for these bytes.
func (s *Store) StagingSpace(incoming int64) (low, full bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d := &s.staging
	reserve := func() int64 { return min(maxStagingReserve, d.total/20) }
	look := func() bool {
		free, total, err := s.diskSpace(s.stagingDir)
		if err != nil || total <= 0 {
			return false
		}
		*d = stagingDisk{checked: time.Now(), free: free, total: total, written: incoming}
		return true
	}
	// A fast disk can be filled within the two seconds, unless what is written is counted.
	d.written += incoming
	if time.Since(d.checked) > 2*time.Second || d.free-d.written < 2*max(s.minFreeBytes, reserve()) {
		if !look() {
			return false, false
		}
	}
	low = d.free-d.written < max(s.minFreeBytes, reserve())
	if low && s.small.Len()+len(s.mainH) > 0 {
		s.lastFreeCheck = time.Time{}
		s.evictSSDLocked()
		look()
		low = d.free-d.written < max(s.minFreeBytes, reserve())
	}
	return low, d.free-d.written < reserve()
}

// SetMinFreeBytes configures the minimum free disk space floor on the cache volume
// and immediately sheds unpinned clean cache if free space is already below the floor.
func (s *Store) SetMinFreeBytes(minFree int64) {
	s.mu.Lock()
	s.minFreeBytes = minFree
	s.lastFreeCheck = time.Time{}
	s.evictSSDLocked()
	s.mu.Unlock()
}

// CleanTempFiles removes leftover .tmp* / .cow partial files after an unclean shutdown.
func (s *Store) CleanTempFiles() int {
	removed := 0
	for _, root := range []string{s.stagingDir, s.cacheDir} {
		_ = filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return nil
			}
			name := d.Name()
			if strings.HasPrefix(name, ".tmp_") || strings.HasSuffix(name, ".cow") {
				if os.Remove(p) == nil {
					removed++
				}
			}
			return nil
		})
	}
	return removed
}

func (s *Store) StagingDir() string { return s.stagingDir }
func (s *Store) CacheDir() string   { return s.cacheDir }

func (s *Store) StagingFilePath(ino int64, customLocalPath string) string {
	if customLocalPath != "" {
		if filepath.IsAbs(customLocalPath) {
			return customLocalPath
		}
		return filepath.Join(s.stagingDir, customLocalPath)
	}
	return filepath.Join(s.stagingDir, fmt.Sprintf("ino_%d", ino))
}

func (s *Store) RemoveStagingFile(ino int64, customLocalPath string) int64 {
	freed, _ := s.RemoveStagingFileStatus(ino, customLocalPath)
	return freed
}

// OpenStaged opens a staged file for reading or writing. Offloaded files still have the permissions that
// they had in their folder, and these may not let this user in, although the files are theirs. What the
// drive tells about permissions is in its metadata; those on the disk do not matter anymore.
func OpenStaged(path string, flag int) (*os.File, error) {
	f, err := os.OpenFile(path, flag, 0o600)
	if errors.Is(err, os.ErrPermission) && LetOwnerIn(path) {
		f, err = os.OpenFile(path, flag, 0o600)
	}
	return f, err
}

// ReadStaged returns the content of a staged file.
func ReadStaged(path string) ([]byte, error) {
	f, err := OpenStaged(path, os.O_RDONLY)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	buf := bytes.NewBuffer(make([]byte, 0, fi.Size()+bytes.MinRead))
	_, err = buf.ReadFrom(f)
	return buf.Bytes(), err
}

// LetOwnerIn gives the owner of a staged file the permission to do anything with it, and to delete it
// from its directory. It reports whether that has changed anything.
func LetOwnerIn(path string) bool {
	changed := false
	for p, want := range map[string]os.FileMode{path: 0o600, filepath.Dir(path): 0o700} {
		if fi, err := os.Lstat(p); err == nil && fi.Mode()&os.ModeSymlink == 0 && fi.Mode()&want != want {
			changed = os.Chmod(p, fi.Mode().Perm()|want) == nil || changed
		}
	}
	return changed
}

// RemoveStagingFileStatus removes a staging file and returns (freedBytes, removedOrAbsent).
// On Windows, transient sharing violations (concurrent reader/packer handle) are retried briefly;
// if still locked, removedOrAbsent is false so the caller can defer safe re-check cleanup.
func (s *Store) RemoveStagingFileStatus(ino int64, customLocalPath string) (freed int64, done bool) {
	p := s.StagingFilePath(ino, customLocalPath)
	fi, err := os.Stat(p)
	if err != nil {
		if os.IsNotExist(err) {
			if customLocalPath != "" {
				s.PruneStagingParents(filepath.Dir(p))
			}
			return 0, true
		}
	}
	var sz int64
	if fi != nil {
		sz = fi.Size()
	}
	rerr := os.Remove(p)
	if errors.Is(rerr, os.ErrPermission) && LetOwnerIn(p) {
		rerr = os.Remove(p)
	}
	if rerr != nil && !os.IsNotExist(rerr) && runtime.GOOS == "windows" {
		// On Windows, read-only files (such as .git/objects/*) fail os.Remove with ERROR_ACCESS_DENIED;
		// clear FILE_ATTRIBUTE_READONLY first, then retry transient sharing violations.
		_ = os.Chmod(p, 0o600)
		rerr = os.Remove(p)
		if rerr != nil && !os.IsNotExist(rerr) {
			for _, delay := range []time.Duration{2 * time.Millisecond, 5 * time.Millisecond, 10 * time.Millisecond, 20 * time.Millisecond} {
				time.Sleep(delay)
				rerr = os.Remove(p)
				if rerr == nil || os.IsNotExist(rerr) {
					break
				}
			}
		}
	}
	if rerr != nil && !os.IsNotExist(rerr) {
		return 0, false
	}
	if rerr == nil && sz > 0 {
		s.AddStagingBytes(-sz)
		freed = sz
	}
	// Prune empty parent directories left under staging/import_* trees after offload upload/restore.
	if customLocalPath != "" {
		s.PruneStagingParents(filepath.Dir(p))
	}
	return freed, true
}

// PruneStagingParents removes empty subdirectories walking upward until reaching stagingDir.
func (s *Store) PruneStagingParents(dir string) {
	root := filepath.Clean(s.stagingDir)
	cur := filepath.Clean(dir)
	for cur != root && strings.HasPrefix(cur, root+string(filepath.Separator)) {
		err := os.Remove(cur)
		if errors.Is(err, os.ErrPermission) && LetOwnerIn(cur) {
			err = os.Remove(cur)
		}
		if err != nil && runtime.GOOS == "windows" {
			_ = os.Chmod(cur, 0o700)
			err = os.Remove(cur)
		}
		if err != nil {
			break // non-empty or already removed
		}
		cur = filepath.Dir(cur)
	}
}

func cloudCost(size int64, kind PutKind) float64 {
	c := cloudAlphaSec + float64(size)*cloudBetaSecPerByte
	if kind == KindHeadTail {
		c *= 2.0
	}
	return c
}

func gdsfScore(cost, freq float64, size int64) float64 {
	f := min(max(1.0, freq), gdsfMaxFreq)
	fEff := 1.0 + math.Log2(f)
	szMiB := float64(max(int64(4096), size)) / (1024.0 * 1024.0)
	return (fEff * cost) / math.Pow(szMiB, gdsfSizeExp)
}

type persistedIndex struct {
	Version int             `json:"version"`
	L       float64         `json:"L"`
	Small   []persistedItem `json:"small"`
	Main    []persistedItem `json:"main"`
	Ghost   []persistedItem `json:"ghost"`
}

type persistedItem struct {
	Key  string  `json:"k"`
	Size int64   `json:"s"`
	Cost float64 `json:"c,omitempty"`
	Freq float64 `json:"f,omitempty"`
}

func (s *Store) indexPath() string {
	return filepath.Join(s.cacheDir, "cache_index.json")
}

// SaveIndex atomically persists S3-GDSF queue hotness and Ghost history across daemon restarts.
func (s *Store) SaveIndex() error {
	s.mu.Lock()
	if !s.indexDirty {
		s.mu.Unlock()
		return nil
	}
	idx := persistedIndex{
		Version: 1,
		L:       s.L,
		Small:   make([]persistedItem, 0, s.small.Len()),
		Main:    make([]persistedItem, 0, len(s.mainH)),
		Ghost:   make([]persistedItem, 0, s.ghost.Len()),
	}
	// Save oldest-to-newest so PushFront on reload restores exact FIFO order.
	for el := s.small.Back(); el != nil; el = el.Prev() {
		it := el.Value.(*smallEntry)
		idx.Small = append(idx.Small, persistedItem{Key: it.key, Size: it.size, Cost: it.cost, Freq: float64(it.freq)})
	}
	for _, it := range s.mainH {
		idx.Main = append(idx.Main, persistedItem{Key: it.key, Size: it.size, Cost: it.cost, Freq: it.freq})
	}
	for el := s.ghost.Back(); el != nil; el = el.Prev() {
		it := el.Value.(*ghostEntry)
		idx.Ghost = append(idx.Ghost, persistedItem{Key: it.key, Size: it.size})
	}
	s.indexDirty = false
	s.mu.Unlock()

	raw, err := json.Marshal(idx)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(s.cacheDir, ".tmp_idx_*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	_, werr := f.Write(raw)
	cerr := f.Close()
	if werr != nil || cerr != nil {
		_ = os.Remove(tmp)
		if werr != nil {
			return werr
		}
		return cerr
	}
	return os.Rename(tmp, s.indexPath())
}

func (s *Store) loadAndScanExisting() error {
	type diskFile struct {
		rel   string
		size  int64
		mtime int64
	}
	onDisk := make(map[string]diskFile)
	for _, sub := range []string{"blobs", "frames"} {
		base := filepath.Join(s.cacheDir, sub)
		_ = filepath.WalkDir(base, func(p string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() || strings.HasPrefix(d.Name(), ".tmp_") {
				return nil
			}
			fi, err := d.Info()
			if err != nil {
				return nil
			}
			rel, err := filepath.Rel(s.cacheDir, p)
			if err != nil {
				return nil
			}
			onDisk[rel] = diskFile{rel: rel, size: fi.Size(), mtime: fi.ModTime().UnixNano()}
			return nil
		})
	}

	cached := make(map[string]time.Time, len(onDisk))
	for rel, df := range onDisk {
		cached[rel] = time.Unix(0, df.mtime)
	}
	for _, rel := range s.lostInPowerCut(cached) {
		_ = os.Remove(filepath.Join(s.cacheDir, rel))
		delete(onDisk, rel)
		s.indexDirty = true
	}

	seen := make(map[string]bool, len(onDisk))
	if raw, err := os.ReadFile(s.indexPath()); err == nil {
		var idx persistedIndex
		if json.Unmarshal(raw, &idx) == nil && idx.Version == 1 {
			s.L = idx.L
			for _, it := range idx.Main {
				df, ok := onDisk[it.Key]
				if !ok || seen[it.Key] {
					continue
				}
				cost := it.Cost
				if cost <= 0 {
					cost = cloudCost(df.size, KindNormal)
				}
				freq := it.Freq
				if freq < 1 {
					freq = 1
				}
				s.insertMainLocked(it.Key, df.size, cost, freq)
				seen[it.Key] = true
			}
			for _, it := range idx.Small {
				df, ok := onDisk[it.Key]
				if !ok || seen[it.Key] {
					continue
				}
				cost := it.Cost
				if cost <= 0 {
					cost = cloudCost(df.size, KindNormal)
				}
				el := s.small.PushFront(&smallEntry{key: it.Key, size: df.size, cost: cost, freq: int(it.Freq)})
				s.mSmall[it.Key] = el
				s.smallB += df.size
				seen[it.Key] = true
			}
			for _, it := range idx.Ghost {
				if !seen[it.Key] {
					s.pushGhostLocked(it.Key, it.Size)
				}
			}
		}
	}

	// Reconcile any untracked files on disk (e.g. after kill -9) sorted oldest -> newest by ModTime.
	var extras []diskFile
	for rel, df := range onDisk {
		if !seen[rel] {
			extras = append(extras, df)
		}
	}
	sort.Slice(extras, func(i, j int) bool { return extras[i].mtime < extras[j].mtime })
	for _, df := range extras {
		el := s.small.PushFront(&smallEntry{key: df.rel, size: df.size, cost: cloudCost(df.size, KindNormal), freq: 0})
		s.mSmall[df.rel] = el
		s.smallB += df.size
	}
	s.evictSSDLocked()
	return nil
}

// flushedBySystem is how long cached files take at most to reach the disk, with a wide margin: nothing
// here flushes them, and Linux, macOS, and Windows all do it within a minute.
const flushedBySystem = 10 * time.Minute

var bootTime = systemBootTime

// lostInPowerCut returns the files that were cached right before the system stopped, if it has been
// started since the cache was last opened. After a power cut they can be cut off or contain zeros.
func (s *Store) lostInPowerCut(cached map[string]time.Time) []string {
	boot, err := bootTime()
	if err != nil {
		boot = time.Now()
	}
	if fi, err := os.Stat(s.indexPath()); err == nil && fi.ModTime().After(boot) {
		return nil
	}
	var newest time.Time
	for _, t := range cached {
		if t.Before(boot) && t.After(newest) {
			newest = t
		}
	}
	var out []string
	for rel, t := range cached {
		if t.Before(boot) && newest.Sub(t) < flushedBySystem {
			out = append(out, rel)
		}
	}
	return out
}

func (s *Store) blobRel(hash string) string {
	shard := "00"
	if len(hash) >= 2 {
		shard = hash[:2]
	}
	return filepath.Join("blobs", shard, hash)
}

func (s *Store) frameRel(hash string, frameIdx uint64) string {
	shard := "00"
	if len(hash) >= 2 {
		shard = hash[:2]
	}
	return filepath.Join("frames", shard, fmt.Sprintf("%s.%d", hash, frameIdx))
}

// HasBlob returns true if hash is currently resident in RAM ring or SSD cache (O(1), zero syscalls).
func (s *Store) HasBlob(hash string) bool {
	rel := s.blobRel(hash)
	s.mu.Lock()
	_, ok := s.mDram[rel]
	if !ok {
		_, ok = s.mMain[rel]
	}
	if !ok {
		_, ok = s.mSmall[rel]
	}
	s.mu.Unlock()
	return ok
}

// OnDisk reports whether a whole blob is on the disk, where it stays longer than in memory.
func (s *Store) OnDisk(hash string) bool {
	rel := s.blobRel(hash)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.mMain[rel] != nil || s.mSmall[rel] != nil
}

// HasBlobOrRefreshDRAM returns true if hash is resident in DRAM or SSD, and moves DRAM-only entries
// to the MRU front so unpacking sibling blobs from the same pack cannot evict already-resident siblings.
func (s *Store) HasBlobOrRefreshDRAM(hash string) bool {
	rel := s.blobRel(hash)
	s.mu.Lock()
	defer s.mu.Unlock()
	if el, ok := s.mDram[rel]; ok {
		s.dram.MoveToFront(el)
		return true
	}
	if _, ok := s.mMain[rel]; ok {
		return true
	}
	if _, ok := s.mSmall[rel]; ok {
		return true
	}
	return false
}

// ReadBlob reads [off, off+len(dest)) from RAM ring or SSD cache. Returns (n, true, nil) on hit.
func (s *Store) ReadBlob(hash string, off int64, dest []byte) (int, bool, error) {
	rel := s.blobRel(hash)

	s.mu.Lock()
	// 1. Check hot/sequential DRAM ring first (zero syscalls!).
	if el, ok := s.mDram[rel]; ok {
		s.dram.MoveToFront(el)
		re := el.Value.(*ramEntry)
		data := re.data
		_, onSSD := s.touchSSDIfPresentLocked(rel)
		var promoteData []byte
		promoteToMain := false
		if !onSSD && !re.bypassed {
			// Either (a) first user read of a speculatively prefetched neighbor, or
			// (b) a DRAM-mirrored small blob evicted from SSD that is being read again ->
			// re-admit to SSD (Main if in Ghost, else Small) so it persists across restarts and drives Main aging!
			re.specPrefetch = false
			promoteData = data
			if gel, inG := s.mGhost[rel]; inG {
				git := gel.Value.(*ghostEntry)
				s.ghost.Remove(gel)
				delete(s.mGhost, git.key)
				s.ghostB -= git.size
				s.ghostPromotes.Add(1)
				promoteToMain = true
			}
		}
		s.mu.Unlock()
		s.ramHits.Add(1)
		if promoteData != nil {
			_ = s.admitDRAMToSSD(rel, promoteData, promoteToMain)
		}
		if off >= int64(len(data)) {
			return 0, true, io.EOF
		}
		return copy(dest, data[off:]), true, nil
	}
	// 2. Check SSD S3-GDSF index (avoids ENOENT open syscalls on cold misses!).
	entrySize, onSSD := s.touchSSDIfPresentLocked(rel)
	s.mu.Unlock()
	if !onSSD {
		return 0, false, nil
	}

	p := filepath.Join(s.cacheDir, rel)
	f, err := os.Open(p)
	if err != nil {
		if os.IsNotExist(err) {
			s.removeFromSSDIndex(rel)
			return 0, false, nil
		}
		return 0, false, err
	}
	n, err := f.ReadAt(dest, off)
	_ = f.Close()
	if err != nil && err != io.EOF {
		return 0, false, err
	}
	s.ssdHits.Add(1)

	// Mirror small hot blobs read in full into DRAM so repeated hits skip even SSD pread!
	if off == 0 && int64(n) == entrySize && entrySize > 0 && entrySize <= ramMirrorMaxBytes {
		cp := append([]byte(nil), dest[:n]...)
		s.mu.Lock()
		s.putDRAMLocked(rel, cp)
		s.mu.Unlock()
	}
	return n, true, nil
}

// PutBlob stores a full decrypted blob using KindNormal admission policy.
// ReadFullBlob reads the complete plaintext bytes of a cached blob from DRAM or SSD (without mutating eviction policy).
func (s *Store) ReadFullBlob(hash string) ([]byte, bool, error) {
	rel := s.blobRel(hash)
	s.mu.Lock()
	if el, ok := s.mDram[rel]; ok {
		re := el.Value.(*ramEntry)
		cp := make([]byte, len(re.data))
		copy(cp, re.data)
		s.mu.Unlock()
		return cp, true, nil
	}
	_, onSSD := s.mSmall[rel]
	if !onSSD {
		_, onSSD = s.mMain[rel]
	}
	s.mu.Unlock()
	if !onSSD {
		return nil, false, nil
	}
	b, err := os.ReadFile(filepath.Join(s.cacheDir, rel))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return b, true, nil
}

func (s *Store) PutBlob(hash string, data []byte) error {
	return s.PutBlobWithKind(hash, data, KindNormal)
}

// PutBlobWithKind stores a full decrypted blob according to its Hollow S3-GDSF admission class.
func (s *Store) PutBlobWithKind(hash string, data []byte, kind PutKind) error {
	return s.putEntry(s.blobRel(hash), hash, data, kind)
}

// ReadFrames tries to satisfy [off, off+len(dest)) purely from cached 64 KiB frames (RAM or SSD).
func (s *Store) ReadFrames(hash string, off int64, dest []byte) (int, bool, error) {
	if len(dest) == 0 {
		return 0, true, nil
	}
	sf := uint64(off / crypto.FramePlainSize)
	ef := uint64((off + int64(len(dest)) - 1) / crypto.FramePlainSize)
	written := 0
	curOff := off
	for fidx := sf; fidx <= ef; fidx++ {
		rel := s.frameRel(hash, fidx)
		var b []byte

		s.mu.Lock()
		if el, ok := s.mDram[rel]; ok {
			s.dram.MoveToFront(el)
			b = el.Value.(*ramEntry).data
			s.touchSSDIfPresentLocked(rel)
			s.mu.Unlock()
			s.ramHits.Add(1)
		} else {
			_, onSSD := s.touchSSDIfPresentLocked(rel)
			s.mu.Unlock()
			if !onSSD {
				return 0, false, nil
			}
			var err error
			b, err = os.ReadFile(filepath.Join(s.cacheDir, rel))
			if err != nil {
				if os.IsNotExist(err) {
					s.removeFromSSDIndex(rel)
					return 0, false, nil
				}
				return 0, false, err
			}
			s.ssdHits.Add(1)
			// Mirror hot 64 KiB frame into DRAM!
			if int64(len(b)) <= ramMirrorMaxBytes {
				s.mu.Lock()
				s.putDRAMLocked(rel, b)
				s.mu.Unlock()
			}
		}

		inFrameOff := int(curOff - int64(fidx)*crypto.FramePlainSize)
		if inFrameOff >= len(b) {
			break
		}
		n := copy(dest[written:], b[inFrameOff:])
		written += n
		curOff += int64(n)
		if written >= len(dest) || curOff%crypto.FramePlainSize != 0 { // the file is cut off
			break
		}
	}
	return written, true, nil
}

// PutFrames stores one or more consecutive decrypted 64 KiB frames using KindNormal.
func (s *Store) PutFrames(hash string, startFrame uint64, plain []byte) error {
	return s.PutFramesWithKind(hash, startFrame, plain, KindNormal)
}

// PutFramesWithKind stores consecutive decrypted 64 KiB frames with an explicit PutKind
// (e.g. KindHeadTail for frame 0 / tail frame of large media/documents).
func (s *Store) PutFramesWithKind(hash string, startFrame uint64, plain []byte, kind PutKind) error {
	idx := startFrame
	for pos := 0; pos < len(plain); pos += crypto.FramePlainSize {
		end := pos + crypto.FramePlainSize
		if end > len(plain) {
			end = len(plain)
		}
		if err := s.putEntry(s.frameRel(hash, idx), hash, plain[pos:end], kind); err != nil {
			return err
		}
		idx++
	}
	return nil
}

// EvictBlob removes cached blob and any cached frames for hash from RAM, SSD, and Ghost.
func (s *Store) EvictBlob(hash string) int64 {
	var freed int64
	rel := s.blobRel(hash)
	freed += s.removeRel(rel)

	// Remove any frames for this hash in RAM or on disk.
	shard := "00"
	if len(hash) >= 2 {
		shard = hash[:2]
	}
	prefix := filepath.Join("frames", shard, hash+".")
	s.mu.Lock()
	var frameRels []string
	for k := range s.mDram {
		if strings.HasPrefix(k, prefix) {
			frameRels = append(frameRels, k)
		}
	}
	for k := range s.mSmall {
		if strings.HasPrefix(k, prefix) {
			frameRels = append(frameRels, k)
		}
	}
	for k := range s.mMain {
		if strings.HasPrefix(k, prefix) {
			frameRels = append(frameRels, k)
		}
	}
	s.mu.Unlock()

	seen := make(map[string]bool, len(frameRels))
	for _, r := range frameRels {
		if !seen[r] {
			seen[r] = true
			freed += s.removeRel(r)
		}
	}
	dir := filepath.Join(s.cacheDir, "frames", shard)
	matches, _ := filepath.Glob(filepath.Join(dir, hash+".*"))
	for _, m := range matches {
		if r, err := filepath.Rel(s.cacheDir, m); err == nil && !seen[r] {
			freed += s.removeRel(r)
		}
	}
	return freed
}

// ClearCleanCache removes all clean cached blobs and frames from RAM, SSD, Ghost, and disk (never touches staging).
func (s *Store) ClearCleanCache() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sub := range []string{"blobs", "frames"} {
		d := filepath.Join(s.cacheDir, sub)
		_ = os.RemoveAll(d)
		if err := os.MkdirAll(d, 0o700); err != nil {
			return err
		}
	}
	_ = os.Remove(s.indexPath())
	s.small.Init()
	s.mSmall = make(map[string]*list.Element)
	s.smallB = 0
	s.mainH = nil
	s.mMain = make(map[string]*gdsfItem)
	s.mainB = 0
	s.L = 0
	s.ghost.Init()
	s.mGhost = make(map[string]*list.Element)
	s.ghostB = 0
	s.dram.Init()
	s.mDram = make(map[string]*list.Element)
	s.dramB = 0
	s.indexDirty = false
	return nil
}

// RoomAhead returns how much can be fetched ahead without evicting what is in use, or what was fetched
// ahead a moment before.
func (s *Store) RoomAhead() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.needsFreeSpaceLocked() {
		return 0
	}
	room := max(s.maxBytes-s.smallB-s.mainB, s.smallCap/2)
	if s.minFreeBytes > 0 && s.cachedFreeByte > 0 {
		room = min(room, s.cachedFreeByte-s.minFreeBytes)
	}
	return max(room, 0)
}

// MakeRoom evicts until n bytes fit, for somebody who asks for them, and returns how many do.
func (s *Store) MakeRoom(n int64) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	room := func() int64 {
		r := s.maxBytes - s.smallB - s.mainB
		if s.needsFreeSpaceLocked() {
			return 0
		}
		if s.minFreeBytes > 0 && s.cachedFreeByte > 0 {
			r = min(r, s.cachedFreeByte-s.minFreeBytes)
		}
		return r
	}
	n = min(n, s.maxBytes)
	for room() < n && s.small.Len()+len(s.mainH) > 0 {
		freed := s.evictSmallOneLocked()
		if freed == 0 && s.small.Len() == 0 { // all that is left is pinned
			break
		}
		s.cachedFreeByte += freed
	}
	return min(n, max(room(), 0))
}

// CacheBytes returns total clean cache bytes currently held on SSD + RAM.
func (s *Store) CacheBytes() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.smallB + s.mainB + s.dramB
}

func (s *Store) Stats() CacheStats {
	s.mu.Lock()
	st := CacheStats{
		Policy:        "s3-gdsf+ghostbig+seqbypass",
		SSDBytes:      s.smallB + s.mainB,
		SSDMaxBytes:   s.maxBytes,
		RAMBytes:      s.dramB,
		RAMMaxBytes:   s.ramCap,
		SmallBytes:    s.smallB,
		MainBytes:     s.mainB,
		GhostBytes:    s.ghostB,
		SmallCount:    s.small.Len(),
		MainCount:     len(s.mainH),
		GhostCount:    s.ghost.Len(),
		RAMCount:      s.dram.Len(),
		RAMHits:       s.ramHits.Load(),
		SSDHits:       s.ssdHits.Load(),
		SmallEvicts:   s.smallEvicts.Load(),
		MainEvicts:    s.mainEvicts.Load(),
		GhostPromotes: s.ghostPromotes.Load(),
		SeqBypasses:   s.seqBypasses.Load(),
		SSDWriteBytes: s.ssdWriteBytes.Load(),
	}
	s.mu.Unlock()
	return st
}

func (s *Store) putEntry(rel, hash string, data []byte, kind PutKind) error {
	sz := int64(len(data))

	s.mu.Lock()
	pinned := s.isPinned != nil && s.isPinned(hash)

	// Already on SSD -> just refresh hotness (and RAM mirror if small).
	if _, exists := s.mMain[rel]; exists {
		s.touchSSDIfPresentLocked(rel)
		if sz <= ramMirrorMaxBytes {
			s.putDRAMLocked(rel, append([]byte(nil), data...))
		}
		s.mu.Unlock()
		return nil
	}
	if _, exists := s.mSmall[rel]; exists {
		s.touchSSDIfPresentLocked(rel)
		if sz <= ramMirrorMaxBytes {
			s.putDRAMLocked(rel, append([]byte(nil), data...))
		}
		s.mu.Unlock()
		return nil
	}

	// Admission Filter 0: Sequential streaming chunks (KindSeqStream) ALWAYS bypass SSD and Ghost
	// when they fit in the DRAM ring (0 SSD writes, 0 Ghost ping-pong thrashing even under multi-stream chaos!).
	if kind == KindSeqStream && !pinned && s.ramCap >= sz {
		s.putDRAMEntryLocked(rel, append([]byte(nil), data...), true, false)
		s.mu.Unlock()
		s.seqBypasses.Add(1)
		return nil
	}

	// Already sitting in DRAM as a bypassed large blob (e.g. concurrent single-blob + whole-pack fetch):
	// refresh its DRAM position and return without falsely treating its fresh Ghost entry as a 2nd-touch promotion!
	if el, inDRAM := s.mDram[rel]; inDRAM {
		re := el.Value.(*ramEntry)
		if re.bypassed && sz >= bigAdmissionThreshold && !pinned && kind != KindAhead {
			s.dram.MoveToFront(el)
			s.mu.Unlock()
			return nil
		}
	}

	inGhost := false
	if kind != KindPrefetch && kind != KindAhead {
		if gel, ok := s.mGhost[rel]; ok {
			inGhost = true
			git := gel.Value.(*ghostEntry)
			s.ghost.Remove(gel)
			delete(s.mGhost, git.key)
			s.ghostB -= git.size
			s.ghostPromotes.Add(1)
		}
	}

	// Admission Filter 1: Speculatively unpacked pack neighbors (KindPrefetch) live in DRAM FIRST
	// with ZERO SSD writes until the user actually reads them (prevents unread neighbors in a 32 MiB pack
	// from overflowing SSD Small and evicting genuinely hot files!).
	if kind == KindPrefetch && !pinned && s.ramCap >= sz {
		s.putDRAMEntryLocked(rel, append([]byte(nil), data...), false, true)
		s.mu.Unlock()
		return nil
	}

	// Admission Filter 2: Non-sequential >= 1 MiB blobs on 1st touch bypass SSD and live in DRAM + Ghost.
	// On 2nd access (Ghost hit!) or if explicitly pinned, promote to SSD Main pool!
	shouldBypassSSD := !pinned && !inGhost && sz >= bigAdmissionThreshold && s.ramCap >= sz && kind != KindAhead
	if shouldBypassSSD {
		s.putDRAMEntryLocked(rel, append([]byte(nil), data...), true, false)
		s.pushGhostLocked(rel, sz)
		s.indexDirty = true
		s.mu.Unlock()
		s.seqBypasses.Add(1)
		return nil
	}
	// Low-disk emergency guard: skip writing unpinned blobs to SSD when the volume is already
	// below minFreeBytes (avoids writing to disk only to immediately delete in evictSSDLocked),
	// while still mirroring small blobs in DRAM so active hot reads remain fast.
	if !pinned && s.needsFreeSpaceLocked() {
		if sz <= ramMirrorMaxBytes && s.ramCap >= sz {
			s.putDRAMLocked(rel, append([]byte(nil), data...))
		}
		s.evictSSDLocked()
		s.mu.Unlock()
		return nil
	}
	s.mu.Unlock()

	// Write atomically to SSD cache directory.
	if err := s.writeFileAtomic(rel, data); err != nil {
		return err
	}
	s.ssdWriteBytes.Add(sz)

	cost := cloudCost(sz, kind)
	s.mu.Lock()
	// Recheck in case a concurrent goroutine inserted rel while we wrote to disk.
	if _, ok := s.mMain[rel]; !ok {
		if _, ok2 := s.mSmall[rel]; !ok2 {
			if pinned || inGhost || kind == KindHeadTail {
				initFreq := 2.0
				if kind == KindHeadTail && !inGhost && !pinned {
					initFreq = 1.5
				}
				s.insertMainLocked(rel, sz, cost, initFreq)
			} else {
				el := s.small.PushFront(&smallEntry{
					key:         rel,
					size:        sz,
					cost:        cost,
					freq:        0,
					speculative: kind == KindPrefetch || kind == KindAhead,
				})
				s.mSmall[rel] = el
				s.smallB += sz
			}
		}
	}
	if sz <= ramMirrorMaxBytes && kind != KindAhead {
		s.putDRAMLocked(rel, append([]byte(nil), data...))
	}
	s.indexDirty = true
	s.evictSSDLocked()
	s.mu.Unlock()
	return nil
}

// TouchBlob records a file-level open/access signal (e.g. when the OS kernel page cache serves
// repeated reads without invoking FUSE Read) so hot files still promote from Small -> Main!
func (s *Store) TouchBlob(hash string) {
	rel := s.blobRel(hash)
	s.mu.Lock()
	_, onSSD := s.touchSSDIfPresentLocked(rel)
	var promoteData []byte
	promoteToMain := false
	if !onSSD {
		if el, ok := s.mDram[rel]; ok {
			s.dram.MoveToFront(el)
			re := el.Value.(*ramEntry)
			if !re.bypassed {
				re.specPrefetch = false
				promoteData = re.data
				if gel, inG := s.mGhost[rel]; inG {
					git := gel.Value.(*ghostEntry)
					s.ghost.Remove(gel)
					delete(s.mGhost, git.key)
					s.ghostB -= git.size
					s.ghostPromotes.Add(1)
					promoteToMain = true
				}
			}
		}
	}
	s.mu.Unlock()
	if promoteData != nil {
		_ = s.admitDRAMToSSD(rel, promoteData, promoteToMain)
	}
}

func (s *Store) admitDRAMToSSD(rel string, data []byte, toMain bool) error {
	s.mu.Lock()
	pinned := s.isPinned != nil && s.isPinned(blobHashFromRel(rel))
	if !pinned && s.needsFreeSpaceLocked() {
		s.evictSSDLocked()
		s.mu.Unlock()
		return nil
	}
	s.mu.Unlock()
	if err := s.writeFileAtomic(rel, data); err != nil {
		return err
	}
	sz := int64(len(data))
	s.ssdWriteBytes.Add(sz)
	cost := cloudCost(sz, KindNormal)
	s.mu.Lock()
	if _, ok := s.mMain[rel]; !ok {
		if _, ok2 := s.mSmall[rel]; !ok2 {
			if toMain {
				s.insertMainLocked(rel, sz, cost, 2.0)
			} else {
				el := s.small.PushFront(&smallEntry{key: rel, size: sz, cost: cost, freq: 0})
				s.mSmall[rel] = el
				s.smallB += sz
			}
			s.indexDirty = true
			s.evictSSDLocked()
		}
	}
	s.mu.Unlock()
	return nil
}

func (s *Store) writeFileAtomic(rel string, data []byte) error {
	p := filepath.Join(s.cacheDir, rel)
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(p), ".tmp_*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	_, werr := f.Write(data)
	cerr := f.Close()
	if werr != nil {
		_ = os.Remove(tmp)
		return werr
	}
	if cerr != nil {
		_ = os.Remove(tmp)
		return cerr
	}
	if err := os.Rename(tmp, p); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

func (s *Store) touchSSDIfPresentLocked(rel string) (size int64, present bool) {
	if it, ok := s.mMain[rel]; ok {
		if it.freq < gdsfMaxFreq {
			it.freq++
		}
		it.epoch = s.ageEpoch
		it.prio = s.L + gdsfScore(it.cost, it.freq, it.size)
		heap.Fix(&s.mainH, it.index)
		s.indexDirty = true
		return it.size, true
	}
	if el, ok := s.mSmall[rel]; ok {
		it := el.Value.(*smallEntry)
		if it.speculative {
			// First real user read of a speculatively prefetched neighbor -> graduate to real 1-hit item!
			it.speculative = false
			s.indexDirty = true
		} else if it.freq < 4 {
			it.freq++
			s.indexDirty = true
		}
		return it.size, true
	}
	return 0, false
}

func (s *Store) insertMainLocked(key string, size int64, cost, freq float64) {
	f := min(max(1.0, freq), gdsfMaxFreq)
	it := &gdsfItem{
		key:   key,
		size:  size,
		freq:  f,
		cost:  cost,
		epoch: s.ageEpoch,
		prio:  s.L + gdsfScore(cost, f, size),
	}
	heap.Push(&s.mainH, it)
	s.mMain[key] = it
	s.mainB += size
}

// maybeAgeMainLocked decays untouched Main items every 25% of Main capacity evicted.
// Because one-hit scans and movie streams are absorbed by Small FIFO and DRAM (0 Main evictions),
// aging ONLY triggers during genuine working-set shifts, curing GDSF stale-frequency immortality!
func (s *Store) maybeAgeMainLocked() {
	mainCap := max(int64(1), s.maxBytes-s.smallCap)
	trigger := max(int64(1), int64(float64(mainCap)*gdsfAgeTriggerFrac))
	if s.mainEvictSinceAge < trigger {
		return
	}
	s.mainEvictSinceAge = 0
	s.ageEpoch++
	// W-TinyLFU-style Main-turnover decay: halve frequency & compress excess priority toward L
	// for all Main items; actively used items immediately re-earn priority on next hit while
	// abandoned working sets sink exponentially toward L within 1-2 turnovers!
	for _, it := range s.mainH {
		it.freq = max(1.0, it.freq*0.5)
		if it.prio > s.L {
			it.prio = s.L + (it.prio-s.L)*gdsfAgeFactor
		}
	}
	heap.Init(&s.mainH)
}

func (s *Store) pushGhostLocked(key string, size int64) {
	if _, ok := s.mGhost[key]; ok {
		return
	}
	s.mGhost[key] = s.ghost.PushFront(&ghostEntry{key: key, size: size})
	s.ghostB += size
	for s.ghostB > s.ghostCap && s.ghost.Len() > 0 {
		back := s.ghost.Back()
		it := back.Value.(*ghostEntry)
		s.ghost.Remove(back)
		delete(s.mGhost, it.key)
		s.ghostB -= it.size
	}
}

func (s *Store) putDRAMLocked(key string, data []byte) {
	s.putDRAMEntryLocked(key, data, false, false)
}

func (s *Store) putDRAMEntryLocked(key string, data []byte, bypassed, specPrefetch bool) {
	if s.ramCap <= 0 || int64(len(data)) > s.ramCap {
		return
	}
	if el, ok := s.mDram[key]; ok {
		e := el.Value.(*ramEntry)
		s.dramB += int64(len(data)) - int64(len(e.data))
		e.data = data
		e.bypassed = bypassed
		e.specPrefetch = specPrefetch
		s.dram.MoveToFront(el)
		s.trimDRAMLocked()
		return
	}
	el := s.dram.PushFront(&ramEntry{key: key, data: data, bypassed: bypassed, specPrefetch: specPrefetch})
	s.mDram[key] = el
	s.dramB += int64(len(data))
	s.trimDRAMLocked()
}

func (s *Store) trimDRAMLocked() {
	for s.dramB > s.ramCap && s.dram.Len() > 0 {
		back := s.dram.Back()
		e := back.Value.(*ramEntry)
		s.dram.Remove(back)
		delete(s.mDram, e.key)
		n := int64(len(e.data))
		s.dramB -= n
		s.evictedBytes.Add(n)
	}
}

func (s *Store) removeFromSSDIndex(rel string) {
	s.mu.Lock()
	if el, ok := s.mSmall[rel]; ok {
		it := el.Value.(*smallEntry)
		s.small.Remove(el)
		delete(s.mSmall, rel)
		s.smallB -= it.size
		s.indexDirty = true
	}
	if it, ok := s.mMain[rel]; ok {
		heap.Remove(&s.mainH, it.index)
		delete(s.mMain, rel)
		s.mainB -= it.size
		s.indexDirty = true
	}
	s.mu.Unlock()
}

func (s *Store) removeRel(rel string) int64 {
	p := filepath.Join(s.cacheDir, rel)
	var freed int64
	if fi, err := os.Stat(p); err == nil {
		freed = fi.Size()
	}
	_ = os.Remove(p)

	s.mu.Lock()
	if el, ok := s.mDram[rel]; ok {
		e := el.Value.(*ramEntry)
		if freed == 0 {
			freed = int64(len(e.data))
		}
		s.dram.Remove(el)
		delete(s.mDram, rel)
		s.dramB -= int64(len(e.data))
	}
	if el, ok := s.mSmall[rel]; ok {
		it := el.Value.(*smallEntry)
		s.small.Remove(el)
		delete(s.mSmall, rel)
		s.smallB -= it.size
		s.indexDirty = true
	}
	if it, ok := s.mMain[rel]; ok {
		heap.Remove(&s.mainH, it.index)
		delete(s.mMain, rel)
		s.mainB -= it.size
		s.indexDirty = true
	}
	if el, ok := s.mGhost[rel]; ok {
		git := el.Value.(*ghostEntry)
		s.ghost.Remove(el)
		delete(s.mGhost, rel)
		s.ghostB -= git.size
		s.indexDirty = true
	}
	s.mu.Unlock()
	return freed
}

func blobHashFromRel(rel string) string {
	base := filepath.Base(rel)
	if dot := strings.IndexByte(base, '.'); dot >= 0 {
		return base[:dot]
	}
	return base
}

func (s *Store) needsFreeSpaceLocked() bool {
	if s.minFreeBytes <= 0 {
		return false
	}
	now := time.Now()
	if now.Sub(s.lastFreeCheck) > 2*time.Second {
		if avail, _, err := s.diskSpace(s.cacheDir); err == nil {
			s.cachedFreeByte = avail
		}
		s.lastFreeCheck = now
	}
	return s.cachedFreeByte > 0 && s.cachedFreeByte < s.minFreeBytes
}

func (s *Store) evictSSDLocked() {
	lowDisk := s.needsFreeSpaceLocked()
	for (s.smallB+s.mainB > s.maxBytes || lowDisk) && (s.small.Len()+len(s.mainH)) > 0 {
		var freed int64
		if s.smallB >= s.smallCap && s.small.Len() > 0 {
			freed = s.evictSmallOneLocked()
		} else if len(s.mainH) > 0 {
			freed = s.evictMainOneLocked()
			// If all Main entries are pinned (freed == 0), still fall back to unpinned Small entries!
			if freed == 0 && s.small.Len() > 0 {
				freed = s.evictSmallOneLocked()
			}
		} else if s.small.Len() > 0 {
			freed = s.evictSmallOneLocked()
		}
		if freed == 0 {
			// Truly every remaining entry in BOTH Small and Main is pinned -> stop cleanly without spinning.
			break
		}
		if lowDisk {
			s.cachedFreeByte += freed
			lowDisk = s.cachedFreeByte < s.minFreeBytes
		}
	}
}

func (s *Store) evictSmallOneLocked() int64 {
	for s.small.Len() > 0 {
		back := s.small.Back()
		it := back.Value.(*smallEntry)
		s.small.Remove(back)
		delete(s.mSmall, it.key)
		s.smallB -= it.size

		pinned := s.isPinned != nil && s.isPinned(blobHashFromRel(it.key))
		if it.freq > 0 || pinned {
			// Accessed >= 2 times while in S (or pinned) -> promote to Main GDSF pool!
			s.insertMainLocked(it.key, it.size, it.cost, float64(it.freq+1))
			mainCap := s.maxBytes - s.smallCap
			if s.mainB > mainCap {
				return s.evictMainOneLocked()
			}
			continue
		}

		// One-hit wonder -> evict immediately to Ghost (only real user reads enter G, never unread prefetch neighbors!).
		_ = os.Remove(filepath.Join(s.cacheDir, it.key))
		if !it.speculative {
			s.pushGhostLocked(it.key, it.size)
		}
		s.smallEvicts.Add(1)
		s.evictedBytes.Add(it.size)
		s.indexDirty = true
		return it.size
	}
	// If every item in Small promoted to Main (leaving Small empty), fall back to Main so lowDisk can still free space.
	if len(s.mainH) > 0 {
		return s.evictMainOneLocked()
	}
	return 0
}

func (s *Store) evictMainOneLocked() int64 {
	var skippedPinned []*gdsfItem
	defer func() {
		for _, p := range skippedPinned {
			heap.Push(&s.mainH, p)
		}
	}()
	for len(s.mainH) > 0 {
		ev := heap.Pop(&s.mainH).(*gdsfItem)
		if s.isPinned != nil && s.isPinned(blobHashFromRel(ev.key)) {
			skippedPinned = append(skippedPinned, ev)
			continue
		}
		s.L = ev.prio
		delete(s.mMain, ev.key)
		s.mainB -= ev.size
		_ = os.Remove(filepath.Join(s.cacheDir, ev.key))
		s.mainEvicts.Add(1)
		s.evictedBytes.Add(ev.size)
		s.mainEvictSinceAge += ev.size
		s.maybeAgeMainLocked()
		s.indexDirty = true
		return ev.size
	}
	return 0
}
