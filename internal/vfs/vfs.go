package vfs

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/durable"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
	hsync "github.com/wspl/hollow/internal/sync"
)

// sfGroup is a context-safe, ref-counted single-flight deduplicator keyed by string:
//  - Canceling one caller's ctx returns immediately for THAT caller without poisoning concurrent healthy waiters.
//  - The shared underlying backend call is only canceled if ALL waiters cancel (zero goroutine/bandwidth leaks).
//  - Panic-safe so waiters can never deadlock.
type sfCall struct {
	done    chan struct{}
	val     any
	err     error
	waiters int // protected by sfGroup.mu
	cancel  context.CancelFunc
}

type sfGroup struct {
	mu    sync.Mutex
	calls map[string]*sfCall
}

func (g *sfGroup) Do(ctx context.Context, key string, fn func(callCtx context.Context) (any, error)) (any, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	g.mu.Lock()
	if g.calls == nil {
		g.calls = make(map[string]*sfCall)
	}
	c, exists := g.calls[key]
	if !exists {
		callCtx, cancel := context.WithCancel(context.Background())
		c = &sfCall{
			done:    make(chan struct{}),
			waiters: 1,
			cancel:  cancel,
		}
		g.calls[key] = c
		g.mu.Unlock()

		go func() {
			defer func() {
				if r := recover(); r != nil {
					c.err = fmt.Errorf("singleflight panic: %v", r)
				}
				cancel()
				g.mu.Lock()
				if g.calls[key] == c {
					delete(g.calls, key)
				}
				g.mu.Unlock()
				close(c.done)
			}()
			c.val, c.err = fn(callCtx)
		}()
	} else {
		c.waiters++
		g.mu.Unlock()
	}

	select {
	case <-c.done:
		return c.val, c.err
	case <-ctx.Done():
		g.mu.Lock()
		c.waiters--
		if c.waiters <= 0 {
			if g.calls[key] == c {
				delete(g.calls, key)
			}
			c.cancel()
		}
		g.mu.Unlock()
		return nil, ctx.Err()
	}
}

type packHitRecord struct {
	lastHit           time.Time
	hits              int
	fetched           bool
	fetchedEvictBytes int64
	windowed          bool
	bucketEvict       map[int64]int64 // bucket minOff -> cache.EvictedBytes() when bucket was fetched
	bucketPostMiss    map[int64]int   // misses on an already-fetched bucket after eviction (require 2nd miss before re-fetch)
}

const (
	// High-RTT forward read-ahead quanta (forward-only, never fetching backwards before offInBlob):
	//   - Cold tiny/targeted reads (< 64 KiB, e.g. SQLite 4 KiB pages, random 4 KiB IOPS, Parquet
	//     column probes) fetch exact 64 KiB AEAD frames with ZERO speculative read-ahead.
	//   - Cold large OS/FUSE reads (>= 64 KiB) on high-RTT links fetch 384 KiB (6 x 64 KiB frames)
	//     forward, covering the initial chunk + 2 Linux FUSE 128 KiB readahead windows in 1 RTT
	//     while keeping worst-case amplification on isolated 128 KiB reads <= 3x.
	//   - Proven contiguous forward streams (strict adjacency <= 64 KiB gap, >= 128 KiB read)
	//     immediately ramp to 1 MiB (16 x 64 KiB frames) forward on high-RTT links.
	firstLargeReadAhead = 384 * 1024
	seqForwardBlockSize = 1024 * 1024

	// The first read of a file of one blob fetches all of it up to smallFileBytes. On high-RTT links,
	// where another round trip takes longer than the rest of the download, that of any file does up
	// to wholeFileBytes.
	smallFileBytes = 2 * 1024 * 1024
	wholeFileBytes = 4 * 1024 * 1024

	highRTTThresholdNS = int64(20 * time.Millisecond)
	maxStreamsPerInode = 8 // the kernel reads ahead with that many requests, in any order
)

type seqStream struct {
	winStart  int64
	winEnd    int64
	skipped   int64 // bytes in between that have not been read yet
	seqBytes  int64
	readCount int
	seeked    bool
	inSeq     bool
	updatedAt time.Time
}

type seqState struct {
	streams   []*seqStream
	updatedAt time.Time
}

// largeReads reports whether the stream consists of the requests that the kernel makes to read ahead.
func (s *seqStream) largeReads() bool { return s.seqBytes >= int64(s.readCount)*crypto.FramePlainSize }

// join puts streams together that have grown next to each other. The first requests of a reader arrive in
// any order, and those that start far apart are a stream each until the ones between them come.
func (st *seqState) join(s *seqStream, gap int64) *seqStream {
	for i := 0; i < len(st.streams); i++ {
		lo, hi := st.streams[i], s
		if lo == s || !lo.largeReads() || !hi.largeReads() {
			continue
		}
		if lo.winStart > hi.winStart {
			lo, hi = hi, lo
		}
		if hi.winStart < lo.winEnd || hi.winStart > lo.winEnd+gap { // read again, or somewhere else
			continue
		}
		lo.skipped += hi.skipped + hi.winStart - lo.winEnd
		lo.winEnd = hi.winEnd
		lo.seqBytes += hi.seqBytes
		lo.readCount += hi.readCount
		lo.inSeq = lo.inSeq || hi.inSeq
		if hi.updatedAt.After(lo.updatedAt) {
			lo.updatedAt = hi.updatedAt
		}
		if at := slices.Index(st.streams, hi); at >= 0 {
			st.streams = slices.Delete(st.streams, at, at+1)
		}
		s, i = lo, -1
	}
	return s
}

type activeFrameFetch struct {
	startFrame uint64
	endFrame   uint64 // exclusive
	fps        int64
	plain      []byte
	err        error
	done       chan struct{}
}

type extCacheEntry struct {
	parentIno int64
	size      int64
	exts      []meta.ExtentWithBlob
}

// dirLocalityState tracks whether whole-pack prefetching for small files in a given parent
// directory actually yields useful neighbor hits (e.g. thumbnails, source trees) or wastes
// bandwidth on unrelated random-hash blobs (e.g. content-addressed blob stores).
type dirLocalityState struct {
	completedPacks          int
	prefetchedBlobs         int
	usedBlobs               int
	coldMissesSincePrefetch int
	randomMode              bool
	randomModeAt            time.Time
	suppressed              int
	lastMissPackID          string
	samePackStreak          int
}

const (
	maxTrackedPrefetchBlobs = 32768
	maxExtCacheEntries      = 32768
	maxPackBlobsTotal       = 32768
	maxSeqTrackEntries      = 4096
	maxPackHitEntries       = 4096
	maxDirLocalityEntries   = 8192
	dirLocalityReprobeHits  = 64
	dirLocalityReprobeAge   = 5 * time.Minute
	dirLocalityStreakExit   = 6
)

var recoverStreamThreshold int64 = 16 * 1024 * 1024

type Config struct {
	PrefetchWorkers         int           // downloads ahead of sequential reads at once, of up to 4 MiB or a pack (default 12)
	LookaheadPacks          int           // number of upcoming 32 MiB packs to prefetch sequentially (default 4)
	PackHitWindow           time.Duration // window for 2nd cold read in a pack to trigger whole-pack fetch (default 30s)
	AutoSnapshot                 bool          // automatically upload encrypted metadata deltas/snapshots after changes settle
	AutoSnapshotMinInterval      time.Duration // minimum cooldown between automatic metadata delta uploads (default 5m)
	AutoSnapshotCompactInterval  time.Duration // max age of a base snapshot before compacting deltas into a new base (default 24h)
	AutoSnapshotCompactMaxDeltas int           // max delta segments before compacting to a new base snapshot (default 64)
	AutoSnapshotCompactMaxBytes  int64         // max cumulative encrypted delta bytes before compacting (default 16 MiB)
	AutoSnapshotKeepBases        int           // number of newest base snapshots retained on backend (default 2)
	AutoGCInterval               time.Duration // Gear-1 automatic dead-pack GC interval (0 = disabled; 0 bandwidth!)
	AutoGCGrace             time.Duration // minimum pack age before automatic GC touches it (default 24h)
	AutoRepack              bool          // Gear-2 automatic sparse-pack compaction (false by default to protect home bandwidth)
	AutoCompactTiny         bool          // Gear-2 automatic tiny-pack (<4 MiB) compaction during AutoGC ticks
	AutoCompactTinyMinPacks int           // minimum tiny packs before AutoCompactTiny triggers (default 16)
	AutoCompactTinyMaxSize  int64         // tiny-pack cutoff size in bytes for AutoCompactTiny (default 4 MiB)

	// Serverless multi-device sync (Stage 3 CRDT + Encrypted Per-Device Journals)
	SyncEnabled          bool
	DeviceID             string
	SyncInterval         time.Duration // periodic background Pull+Push interval when SyncEnabled (0 = manual)
	SyncProjOpts         hsync.ProjectionOptions
	SyncProjOptsExplicit bool
	SyncNowFn            func() time.Time
	SyncDeviceActiveTTL  time.Duration
	SyncPackGrace        time.Duration
	SyncTombstoneGrace   time.Duration
	SyncDedupLeaseTTL    time.Duration
}

func DefaultConfig() Config {
	return Config{
		PrefetchWorkers:         12,
		LookaheadPacks:          4,
		PackHitWindow:           30 * time.Second,
		AutoSnapshot:                 false, // enabled explicitly in hollow mount daemon
		AutoSnapshotMinInterval:      5 * time.Minute,
		AutoSnapshotCompactInterval:  24 * time.Hour,
		AutoSnapshotCompactMaxDeltas: defaultCompactMaxDeltas,
		AutoSnapshotCompactMaxBytes:  defaultCompactMaxBytes,
		AutoSnapshotKeepBases:        defaultKeepBases,
		AutoGCInterval:               0,
		AutoGCGrace:             24 * time.Hour,
		AutoRepack:              false,
		AutoCompactTiny:         false,
		AutoCompactTinyMinPacks: 16,
		AutoCompactTinyMaxSize:  4 * 1024 * 1024,
	}
}

type Metrics struct {
	LocalHits          atomic.Int64
	FrameFetches       atomic.Int64
	BlobFetches        atomic.Int64
	WholePackFetches   atomic.Int64
	PrefetchHits       atomic.Int64
	PrefetchSuppressed atomic.Int64
	AheadFetches       atomic.Int64
}

// FS is the platform-agnostic Hollow virtual filesystem core.
type FS struct {
	cfg       Config
	masterKey [32]byte
	meta      *meta.Store
	cache     *cache.Store
	backend   store.Backend
	packer    *pack.Packer

	// Fixed striped inode locks (zero allocations, zero leak over millions of temp files).
	inoStripes [1024]sync.Mutex

	// Active open write handles (keeps staging *os.File open & blocks packer until closed).
	soon          flushSoon
	writersMu     sync.Mutex
	writers       map[int64]*openWriter
	openingWrites map[int64]int // inodes currently inside OpenWrite's materializeLocked window

	// Pinned blob hashes kept in RAM for O(1) LRU eviction protection.
	pinMu       sync.RWMutex
	pinnedBlobs map[string]bool

	// Cached (size, extents) for clean/cloud files (invalidated on write/open-write/commit/unlink/GC).
	// Eliminates SQLite GetInode queries on the hot ReadAt path!
	extMu    sync.RWMutex
	extCache map[int64]extCacheEntry

	// Strictly consistent positive directory path -> inode cache (cleared on Rmdir/Rename/subtree delete).
	// Eliminates repeated multi-level SQLite path walks on cgofuse Unlink/Getattr/Create/Open in deep dirs.
	dirCacheMu sync.RWMutex
	dirCache   map[string]int64

	// Pack metadata cache: packID -> blobs (bounded by total cached meta.Blob structs).
	packInfoMu     sync.RWMutex
	packBlobs      map[string][]meta.Blob
	packBlobsCount int

	// Adaptive cold-read trackers.
	hitMu           sync.Mutex
	packHits        map[string]*packHitRecord
	packInFlight    map[string]bool // what sequential prefetches are planned for; true once one has begun
	dirLocMu        sync.Mutex
	dirLocality     map[int64]*dirLocalityState
	prefetchedByDir map[string]int64 // neighbor blob hash -> parentIno that prefetched it
	hasPrefetched   atomic.Bool
	seqMu           sync.Mutex
	seqTrack        map[int64]*seqState
	defaultHighRTT  bool         // true for remote cloud backends before first RTT sample
	rttEWMANS       atomic.Int64 // measured backend GET RTT EWMA in ns (-1 = unsampled)
	speedEWMA       atomic.Int64 // of a connection in bytes per second, 0 = not known, see recordGet
	frameFetchMu    sync.Mutex
	frameInFlight   map[string][]*activeFrameFetch
	runPlanMu       sync.Mutex // held from choosing the blobs of a run until they are in flight
	fileRunMu       sync.Mutex
	fileRunInFlight map[string]chan struct{} // blob hash -> closed once active fetchFilePackRun has cached all blobs

	sf              sfGroup
	stopCtx         context.Context
	stopCancel      context.CancelFunc
	prefetchMu      sync.Mutex
	prefetchStopped bool
	prefetchWG      sync.WaitGroup
	scattered       scatteredQueue
	ahead           aheads
	first           firstSync
	prefetchSem     chan struct{}
	packFetchSem    chan struct{}
	gcMu            sync.Mutex
	vault           *hsync.VaultReader // guarded by gcMu

	listMu     sync.Mutex
	listedAt   time.Time // when the vault last got the list of our packs
	listWarned time.Time // only the maintenance loop

	started      atomic.Bool
	stagingMu    sync.Mutex
	stagingFreed chan struct{}

	jobsMu       sync.Mutex
	jobs         map[string]*uploadJob
	jobOrder     []string
	inoToJob     map[int64]string
	compactJobs  []*uploadJob
	canceledInos map[int64]bool

	unstaging unstaging
	imports   imports

	lowSince  atomic.Int64 // when the disk has become nearly full, or 0
	lastFreed atomic.Int64 // when a staged file was removed

	syncRun    sync.Mutex // held while talking to the cloud; before syncMu
	syncMu     sync.Mutex
	syncEng    *hsync.Engine
	syncState  syncState // needs syncMu
	backupView *backupViewState

	snapOpMu         sync.Mutex
	lastBaseID       string
	snapDirtyMu      sync.Mutex
	metaDirtyForSnap bool
	lastCommitAt     time.Time
	lastAutoSnapAt   time.Time
	maintStop        chan struct{}
	maintWG          sync.WaitGroup

	Metrics Metrics
}

func New(cfg Config, packCfg pack.Config, masterKey [32]byte, m *meta.Store, c *cache.Store, b store.Backend) *FS {
	if cfg.PrefetchWorkers <= 0 {
		cfg.PrefetchWorkers = 12
	}
	if cfg.LookaheadPacks <= 0 {
		cfg.LookaheadPacks = 4
	}
	if cfg.PackHitWindow <= 0 {
		cfg.PackHitWindow = 30 * time.Second
	}
	stopCtx, stopCancel := context.WithCancel(context.Background())
	f := &FS{
		cfg:         cfg,
		stopCtx:     stopCtx,
		stopCancel:  stopCancel,
		masterKey:   masterKey,
		meta:        m,
		cache:       c,
		backend:     b,
		writers:       make(map[int64]*openWriter),
		openingWrites: make(map[int64]int),
		pinnedBlobs: make(map[string]bool),
		extCache:    make(map[int64]extCacheEntry),
		dirCache:        make(map[string]int64),
		packBlobs:       make(map[string][]meta.Blob),
		packHits:        make(map[string]*packHitRecord),
		packInFlight:    make(map[string]bool),
		dirLocality:     make(map[int64]*dirLocalityState),
		prefetchedByDir: make(map[string]int64),
		seqTrack:        make(map[int64]*seqState),
		fileRunInFlight: make(map[string]chan struct{}),
		prefetchSem:  make(chan struct{}, cfg.PrefetchWorkers),
		packFetchSem: make(chan struct{}, 4), // a pack takes a lot of memory
		stagingFreed: make(chan struct{}),
		jobs:         make(map[string]*uploadJob),
		inoToJob:     make(map[int64]string),
		canceledInos: make(map[int64]bool),
		backupView:   newBackupViewState(),
	}
	c.SetPinChecker(f.isBlobPinned)
	f.packer = pack.NewPacker(packCfg, masterKey, m, c, b, func(inos []int64) {
		f.invalidateExtents(inos)
		f.refreshPinnedBlobs()
		f.signalStagingFreed()
		f.snapDirtyMu.Lock()
		f.metaDirtyForSnap = true
		f.lastCommitAt = time.Now()
		f.snapDirtyMu.Unlock()
	})
	f.packer.SetOpenWriteChecker(f.isOpenForWrite)
	f.packer.SetSkipPredicate(f.isUploadHeld)
	f.packer.SetFileSyncedCallback(f.onPackerFileSynced)
	f.packer.SetStagingCleanup(f.unstage)
	f.packer.SetBeforeUpload(f.ensureListed)
	_, f.defaultHighRTT = b.(*store.GDrive)
	f.rttEWMANS.Store(-1)
	f.frameInFlight = make(map[string][]*activeFrameFetch)
	if cfg.AutoSnapshot {
		m.SetOplogEnabled(true)
	}
	f.initSyncEngine()
	return f
}

func (f *FS) recordBackendRTT(d time.Duration) {
	ns := d.Nanoseconds()
	if ns < 0 {
		ns = 0
	}
	for {
		old := f.rttEWMANS.Load()
		var next int64
		if old < 0 {
			next = ns
		} else {
			// EWMA alpha = 0.25
			next = (old*3 + ns) / 4
		}
		if f.rttEWMANS.CompareAndSwap(old, next) {
			return
		}
	}
}

func (f *FS) isHighRTT() bool {
	rtt := f.rttEWMANS.Load()
	if rtt < 0 {
		return f.defaultHighRTT
	}
	return rtt >= highRTTThresholdNS
}

func (f *FS) isBlobPinned(hash string) bool {
	f.pinMu.RLock()
	ok := f.pinnedBlobs[hash]
	f.pinMu.RUnlock()
	return ok
}

func (f *FS) refreshPinnedBlobs() {
	m, err := f.meta.ListPinnedBlobHashes()
	if err != nil {
		return
	}
	f.pinMu.Lock()
	f.pinnedBlobs = m
	f.pinMu.Unlock()
}

// RecoverOnStartup cleans partial crash files, reconciles dirty staging files, and reloads pinned blob protection.
func (f *FS) RecoverOnStartup() {
	if removed := f.cache.CleanTempFiles(); removed > 0 {
		log.Printf("recovery: removed %d stale temp files", removed)
	}
	f.recoverImports()
	dirty, err := f.meta.ListAllDirtyInodes()
	if err == nil && len(dirty) > 0 {
		reconciled := 0
		rolledBack := 0
		for _, n := range dirty {
			stg := f.cache.StagingFilePath(n.Ino, n.LocalPath)
			fi, serr := os.Stat(stg)
			if serr == nil {
				if fi.Size() != n.Size {
					_, _ = f.meta.MarkDirty(n.Ino, fi.Size(), fi.ModTime().UnixNano(), n.LocalPath)
					reconciled++
				}
				_ = f.meta.MarkClosed(n.Ino)
				continue
			}
			// Staging file missing: if clean extents exist in cloud, roll back safely to CLOUD_ONLY.
			if exts, eerr := f.meta.GetExtents(n.Ino); eerr == nil && len(exts) > 0 {
				_ = f.meta.SetState(n.Ino, meta.StateCloudOnly)
				rolledBack++
			} else if n.Size == 0 {
				if sf, cerr := cache.OpenStaged(stg, os.O_CREATE|os.O_RDWR); cerr == nil {
					_ = sf.Close()
				}
				_ = f.meta.MarkClosed(n.Ino)
			} else {
				log.Printf("recovery: WARNING dirty inode %d missing staging file %s (size=%d)", n.Ino, stg, n.Size)
			}
		}
		if reconciled > 0 || rolledBack > 0 {
			log.Printf("recovery: checked %d dirty inodes (reconciled=%d, rolled_back_to_cloud=%d)", len(dirty), reconciled, rolledBack)
		}
	}
	// Sweep orphaned default staging files (staging/ino_<N>) left behind by a crash between
	// CommitPack and RemoveStagingFile, between CoW rename and MarkDirty, or during concurrent Unlink.
	// Flush first: what was found in the metadata may not have reached the disk yet either.
	if err := f.meta.Flush(); err != nil {
		log.Printf("recovery: keeping all staged files, because the metadata cannot be flushed: %v", err)
	} else if entries, rerr := os.ReadDir(f.cache.StagingDir()); rerr == nil {
		orphanRemoved := 0
		for _, ent := range entries {
			if ent.IsDir() || !strings.HasPrefix(ent.Name(), "ino_") {
				continue
			}
			var ino int64
			if _, serr := fmt.Sscanf(ent.Name(), "ino_%d", &ino); serr != nil || fmt.Sprintf("ino_%d", ino) != ent.Name() {
				continue
			}
			node, gerr := f.meta.GetInode(ino)
			if errors.Is(gerr, meta.ErrNotFound) || (gerr == nil && node.State != meta.StateLocalDirty && node.State != meta.StateLocalOnly) {
				f.cache.RemoveStagingFile(ino, "")
				orphanRemoved++
			}
		}
		orphanRemoved += f.removeUnusedCopies()
		if orphanRemoved > 0 {
			log.Printf("recovery: removed %d orphaned staging files", orphanRemoved)
		}
	}
	f.refreshPinnedBlobs()
}

func (f *FS) Start(ctx context.Context) {
	f.RecoverOnStartup()
	f.startFirstSync()
	f.started.Store(true)
	f.packer.Start(ctx)
	f.startMaintenance(ctx)
}

// goPrefetch runs fn in the background unless the file system has stopped.
func (f *FS) goPrefetch(fn func(ctx context.Context)) bool {
	f.prefetchMu.Lock()
	defer f.prefetchMu.Unlock()
	if f.prefetchStopped {
		return false
	}
	f.prefetchWG.Add(1)
	go func() {
		defer f.prefetchWG.Done()
		fn(f.stopCtx)
	}()
	return true
}

func (f *FS) launchPrefetch(fn func(ctx context.Context)) bool {
	f.prefetchMu.Lock()
	if f.prefetchStopped {
		f.prefetchMu.Unlock()
		return false
	}
	select {
	case f.prefetchSem <- struct{}{}:
		f.prefetchWG.Add(1)
		f.prefetchMu.Unlock()
	default:
		f.prefetchMu.Unlock()
		return false
	}
	go func() {
		defer f.prefetchWG.Done()
		defer func() { <-f.prefetchSem }()
		fn(f.stopCtx)
	}()
	return true
}

// WaitPrefetch waits for all currently running async lookahead prefetch goroutines to finish.
func (f *FS) WaitPrefetch() {
	f.prefetchWG.Wait()
}

func (f *FS) Stop() {
	f.started.Store(false)
	f.stopCancel()
	f.prefetchMu.Lock()
	f.prefetchStopped = true
	f.prefetchMu.Unlock()
	f.prefetchWG.Wait()
	f.signalStagingFreed()
	f.soon.stop(f)
	if f.maintStop != nil {
		select {
		case <-f.maintStop:
		default:
			close(f.maintStop)
		}
		f.maintWG.Wait()
	}
	f.packer.Stop()
	f.finishUnstaging()
	f.syncMu.Lock()
	f.syncState.saved = 0 // the time of the last poll is only worth writing now
	f.persistSyncStateLocked()
	f.syncMu.Unlock()
	_ = f.cache.SaveIndex()
}
func (f *FS) FlushAll(ctx context.Context) error {
	err := f.packer.FlushAll(ctx)
	f.retryUnstaging()
	f.finishUnstaging()
	return err
}
func (f *FS) Meta() *meta.Store      { return f.meta }
func (f *FS) Cache() *cache.Store    { return f.cache }
func (f *FS) Backend() store.Backend { return f.backend }
func (f *FS) Packer() *pack.Packer   { return f.packer }

func (f *FS) inoLock(ino int64) *sync.Mutex {
	return &f.inoStripes[uint64(ino)%uint64(len(f.inoStripes))]
}

func (f *FS) invalidateExtents(inos []int64) {
	f.extMu.Lock()
	for _, ino := range inos {
		delete(f.extCache, ino)
	}
	f.extMu.Unlock()
}

func (f *FS) getExtents(ino int64) ([]meta.ExtentWithBlob, error) {
	f.extMu.RLock()
	ent, ok := f.extCache[ino]
	f.extMu.RUnlock()
	if ok {
		return ent.exts, nil
	}
	exts, err := f.meta.GetExtents(ino)
	if err != nil {
		return nil, err
	}
	return exts, nil
}

func (f *FS) getCleanExtents(ino int64, size int64) ([]meta.ExtentWithBlob, int64, error) {
	f.extMu.RLock()
	ent, ok := f.extCache[ino]
	f.extMu.RUnlock()
	if ok {
		return ent.exts, ent.parentIno, nil
	}
	exts, err := f.meta.GetExtents(ino)
	if err != nil {
		return nil, 0, err
	}
	parentIno, _, _ := f.meta.LookupParentOf(ino)
	f.extMu.Lock()
	if _, exists := f.extCache[ino]; !exists && len(f.extCache) >= maxExtCacheEntries {
		evict := maxExtCacheEntries / 4
		for k := range f.extCache {
			delete(f.extCache, k)
			evict--
			if evict <= 0 {
				break
			}
		}
	}
	f.extCache[ino] = extCacheEntry{parentIno: parentIno, size: size, exts: exts}
	f.extMu.Unlock()
	return exts, parentIno, nil
}

func (f *FS) putPackBlobsLocked(packID string, blobs []meta.Blob) {
	if len(blobs) == 0 || len(blobs) > maxPackBlobsTotal {
		return
	}
	if old, exists := f.packBlobs[packID]; exists {
		f.packBlobsCount -= len(old)
		delete(f.packBlobs, packID)
	}
	if f.packBlobsCount+len(blobs) > maxPackBlobsTotal {
		target := maxPackBlobsTotal - maxPackBlobsTotal/4
		if maxPackBlobsTotal-len(blobs) < target {
			target = maxPackBlobsTotal - len(blobs)
		}
		for k, v := range f.packBlobs {
			delete(f.packBlobs, k)
			f.packBlobsCount -= len(v)
			if f.packBlobsCount <= target {
				break
			}
		}
		if f.packBlobsCount < 0 {
			f.packBlobsCount = 0
		}
	}
	f.packBlobs[packID] = blobs
	f.packBlobsCount += len(blobs)
}

func (f *FS) delPackBlobsLocked(packID string) {
	if old, exists := f.packBlobs[packID]; exists {
		f.packBlobsCount -= len(old)
		if f.packBlobsCount < 0 {
			f.packBlobsCount = 0
		}
		delete(f.packBlobs, packID)
	}
}

func (f *FS) getPackBlobs(packID string) ([]meta.Blob, error) {
	f.packInfoMu.RLock()
	blobs, ok := f.packBlobs[packID]
	f.packInfoMu.RUnlock()
	if ok {
		return blobs, nil
	}
	blobs, _, err := f.meta.GetPackBlobs(packID)
	if bBlobs, ok := f.backupPackBlobs(packID); ok && (err != nil || len(bBlobs) > len(blobs)) {
		blobs = bBlobs
		err = nil
	}
	if err != nil {
		return nil, err
	}
	if len(blobs) > 0 {
		f.packInfoMu.Lock()
		f.putPackBlobsLocked(packID, blobs)
		f.packInfoMu.Unlock()
	}
	return blobs, nil
}

// Metadata operations (all <0.1ms local SQLite), including virtual read-only /.snapshots/ and /.backups/.
func (f *FS) GetAttr(ino int64) (*meta.Inode, error) {
	if isSnapIno(ino) {
		return f.snapGetAttr(ino)
	}
	if isBackupIno(ino) {
		return f.backupGetAttr(ino)
	}
	n, err := f.meta.GetInode(ino)
	if err != nil {
		// Handle POSIX fstat() on an open-but-unlinked file handle!
		if errors.Is(err, meta.ErrNotFound) {
			if sz, mt, ok := f.liveOpenSize(ino); ok {
				return &meta.Inode{
					Ino:     ino,
					Kind:    meta.KindFile,
					Mode:    0o600,
					Size:    sz,
					MtimeNS: mt,
					CtimeNS: mt,
					State:   meta.StateLocalDirty,
				}, nil
			}
		}
		return nil, err
	}
	if sz, mt, ok := f.liveOpenSize(ino); ok {
		n.Size = sz
		if mt > 0 {
			n.MtimeNS = mt
		}
	}
	return n, nil
}

func (f *FS) Lookup(parent int64, name string) (*meta.Inode, error) {
	if parent == 1 && name == ".snapshots" {
		return f.snapGetAttr(snapRootIno)
	}
	if parent == 1 && name == ".backups" {
		return f.backupGetAttr(backupRootIno)
	}
	if isSnapIno(parent) {
		return f.snapLookup(parent, name)
	}
	if isBackupIno(parent) {
		return f.backupLookup(parent, name)
	}
	if parent == 1 {
		if err := f.awaitIndex(); err != nil {
			return nil, err
		}
	}
	return f.meta.Lookup(parent, name)
}

const maxDirCacheEntries = 4096

func (f *FS) invalidateDirCache() {
	f.dirCacheMu.Lock()
	if len(f.dirCache) > 0 {
		clear(f.dirCache)
	}
	f.dirCacheMu.Unlock()
}

func (f *FS) cacheDirIno(cleanPath string, ino int64) {
	if cleanPath == "/" || isSnapIno(ino) || isBackupIno(ino) {
		return
	}
	f.dirCacheMu.Lock()
	if len(f.dirCache) >= maxDirCacheEntries {
		clear(f.dirCache)
	}
	f.dirCache[cleanPath] = ino
	f.dirCacheMu.Unlock()
}

// LookupDirIno resolves a directory path to its inode number using the consistent in-memory
// directory cache (0 SQLite round-trips on hit), falling back to LookupPath on miss.
func (f *FS) LookupDirIno(relPath string) (int64, error) {
	clean := path.Clean("/" + relPath)
	if clean == "/" {
		return 1, nil
	}
	if clean == "/.snapshots" || strings.HasPrefix(clean, "/.snapshots/") {
		n, err := f.snapLookupPath(clean)
		if err != nil {
			return 0, err
		}
		if n.Kind != meta.KindDir {
			return 0, meta.ErrNotDir
		}
		return n.Ino, nil
	}
	if clean == "/.backups" || strings.HasPrefix(clean, "/.backups/") {
		n, err := f.backupLookupPath(clean)
		if err != nil {
			return 0, err
		}
		if n.Kind != meta.KindDir {
			return 0, meta.ErrNotDir
		}
		return n.Ino, nil
	}
	f.dirCacheMu.RLock()
	ino, ok := f.dirCache[clean]
	f.dirCacheMu.RUnlock()
	if ok {
		return ino, nil
	}
	n, err := f.LookupPath(clean)
	if err != nil {
		return 0, err
	}
	if n.Kind != meta.KindDir {
		return 0, meta.ErrNotDir
	}
	f.cacheDirIno(clean, n.Ino)
	return n.Ino, nil
}

func (f *FS) LookupPath(relPath string) (*meta.Inode, error) {
	clean := path.Clean("/" + relPath)
	if clean == "/.snapshots" || strings.HasPrefix(clean, "/.snapshots/") {
		return f.snapLookupPath(clean)
	}
	if clean == "/.backups" || strings.HasPrefix(clean, "/.backups/") {
		return f.backupLookupPath(clean)
	}
	var n *meta.Inode
	var err error
	if clean != "/" {
		if err := f.awaitIndex(); err != nil {
			return nil, err
		}
		dir := path.Dir(clean)
		base := path.Base(clean)
		if dir == "/" {
			n, err = f.meta.Lookup(1, base)
		} else {
			f.dirCacheMu.RLock()
			parentIno, ok := f.dirCache[dir]
			f.dirCacheMu.RUnlock()
			if ok {
				n, err = f.meta.Lookup(parentIno, base)
				if err != nil && !errors.Is(err, meta.ErrNotFound) {
					n, err = f.meta.LookupPath(clean)
				}
			} else {
				n, err = f.meta.LookupPath(clean)
			}
		}
	} else {
		n, err = f.meta.GetInode(1)
	}
	if err != nil {
		return nil, err
	}
	if n.Kind == meta.KindDir {
		f.cacheDirIno(clean, n.Ino)
	} else if sz, mt, ok := f.liveOpenSize(n.Ino); ok {
		n.Size = sz
		if mt > 0 {
			n.MtimeNS = mt
		}
	}
	return n, nil
}

func (f *FS) ReadDir(parent int64) ([]meta.DirEntry, error) {
	if isSnapIno(parent) {
		return f.snapReadDir(parent)
	}
	if isBackupIno(parent) {
		return f.backupReadDir(parent)
	}
	if parent == 1 {
		if err := f.awaitIndex(); err != nil {
			return nil, err
		}
	}
	entries, err := f.meta.ListDir(parent)
	if err != nil {
		return nil, err
	}
	if parent == 1 {
		if snaps, serr := f.meta.ListSnapshots(); serr == nil && len(snaps) > 0 {
			snode, _ := f.snapGetAttr(snapRootIno)
			entries = append(entries, meta.DirEntry{Name: ".snapshots", Inode: *snode})
		}
		if f.backupHasCachedSnapshots() {
			bnode, _ := f.backupGetAttr(backupRootIno)
			entries = append(entries, meta.DirEntry{Name: ".backups", Inode: *bnode})
		}
	}
	return entries, nil
}

// ReadDirPage returns up to limit directory entries strictly after afterName (cursor-paginated),
// keeping Readdir RAM at O(limit) even on flat directories with 1M+ entries.
func (f *FS) ReadDirPage(parent int64, afterName string, limit int) ([]meta.DirEntry, bool, error) {
	if limit <= 0 {
		limit = 2048
	}
	if isSnapIno(parent) || isBackupIno(parent) {
		all, err := f.ReadDir(parent)
		if err != nil {
			return nil, false, err
		}
		sort.Slice(all, func(i, j int) bool { return all[i].Name < all[j].Name })
		start := 0
		if afterName != "" {
			start = sort.Search(len(all), func(i int) bool { return all[i].Name > afterName })
		}
		if start >= len(all) {
			return nil, false, nil
		}
		end := start + limit
		hasMore := end < len(all)
		if end > len(all) {
			end = len(all)
		}
		return all[start:end], hasMore, nil
	}

	if parent == 1 {
		if err := f.awaitIndex(); err != nil {
			return nil, false, err
		}
	}
	entries, err := f.meta.ListDirPage(parent, afterName, limit)
	if err != nil {
		return nil, false, err
	}
	hasMore := len(entries) == limit
	if parent == 1 && !hasMore {
		if snaps, serr := f.meta.ListSnapshots(); serr == nil && len(snaps) > 0 {
			snode, _ := f.snapGetAttr(snapRootIno)
			entries = append(entries, meta.DirEntry{Name: ".snapshots", Inode: *snode})
		}
		if f.backupHasCachedSnapshots() {
			bnode, _ := f.backupGetAttr(backupRootIno)
			entries = append(entries, meta.DirEntry{Name: ".backups", Inode: *bnode})
		}
	}
	return entries, hasMore, nil
}

func (f *FS) Mkdir(parent int64, name string, mode uint32) (*meta.Inode, error) {
	if isSnapIno(parent) || isBackupIno(parent) || (parent == 1 && (name == ".snapshots" || name == ".backups")) {
		return nil, meta.ErrReadOnly
	}
	if parent == 1 {
		if err := f.awaitIndex(); err != nil {
			return nil, err
		}
	}
	n, err := f.meta.Mkdir(parent, name, mode)
	if err != nil {
		return nil, err
	}
	f.syncOnMkdir(parent, n, name)
	f.changed(0)
	return n, nil
}
func (f *FS) MkdirAll(relPath string, mode uint32) (*meta.Inode, error) {
	clean := path.Clean("/" + relPath)
	if clean == "/.snapshots" || strings.HasPrefix(clean, "/.snapshots/") ||
		clean == "/.backups" || strings.HasPrefix(clean, "/.backups/") {
		return nil, meta.ErrReadOnly
	}
	if err := f.awaitIndex(); err != nil {
		return nil, err
	}
	n, err := f.meta.MkdirAll(relPath, mode)
	if err != nil {
		return nil, err
	}
	f.syncEnsureDirChain(relPath)
	return n, nil
}
func (f *FS) Symlink(parent int64, name, target string) (*meta.Inode, error) {
	if isSnapIno(parent) || isBackupIno(parent) || (parent == 1 && (name == ".snapshots" || name == ".backups")) {
		return nil, meta.ErrReadOnly
	}
	if parent == 1 {
		if err := f.awaitIndex(); err != nil {
			return nil, err
		}
	}
	n, err := f.meta.Symlink(parent, name, target)
	if err != nil {
		return nil, err
	}
	f.syncOnSymlink(parent, n, name, target)
	f.changed(0)
	return n, nil
}
func (f *FS) SetAttr(ino int64, mode *uint32, mtimeNS *int64) error {
	if isSnapIno(ino) || isBackupIno(ino) {
		return meta.ErrReadOnly
	}
	if mtimeNS != nil {
		// cp -p and tar set the time before they close the file, which records the time of the open file.
		f.writersMu.Lock()
		if ow := f.writers[ino]; ow != nil {
			ow.mu.Lock()
			ow.mtimeNS = *mtimeNS
			ow.mu.Unlock()
		}
		f.writersMu.Unlock()
	}
	if err := f.meta.SetAttr(ino, mode, mtimeNS); err != nil {
		return err
	}
	f.syncOnChmod(ino, mode, mtimeNS)
	f.changed(0)
	return nil
}

func (f *FS) CreateFile(parent int64, name string, mode uint32) (*meta.Inode, error) {
	if isSnapIno(parent) || isBackupIno(parent) || (parent == 1 && (name == ".snapshots" || name == ".backups")) {
		return nil, meta.ErrReadOnly
	}
	if parent == 1 {
		if err := f.awaitIndex(); err != nil {
			return nil, err
		}
	}
	n, err := f.meta.CreateFile(parent, name, mode)
	if err != nil {
		return nil, err
	}
	// Create empty staging file under inoLock only if not already concurrently unlinked.
	mu := f.inoLock(n.Ino)
	mu.Lock()
	if _, gerr := f.meta.GetInode(n.Ino); gerr == nil {
		stg := f.cache.StagingFilePath(n.Ino, "")
		if sf, serr := cache.OpenStaged(stg, os.O_CREATE|os.O_RDWR|os.O_TRUNC); serr == nil {
			_ = sf.Close()
		}
	}
	mu.Unlock()
	f.changed(0)
	return n, nil
}

// Link creates a POSIX hard link (parent, name) -> targetIno (atomic EEXIST if name already exists), or
// with sync, a copy.
func (f *FS) Link(parent int64, name string, targetIno int64) (*meta.Inode, error) {
	if isSnapIno(parent) || isBackupIno(parent) || isSnapIno(targetIno) || isBackupIno(targetIno) ||
		(parent == 1 && (name == ".snapshots" || name == ".backups")) {
		return nil, meta.ErrReadOnly
	}
	if f.syncEng != nil {
		n, err := f.copyFile(targetIno, parent, name, false)
		if err != nil {
			return nil, err
		}
		f.syncMu.Lock()
		f.syncState.complete = false // the next sync tells the others if it is in the cloud already
		f.syncMu.Unlock()
		f.changed(0)
		return n, nil
	}
	n, err := f.meta.Link(parent, name, targetIno)
	if err != nil {
		return nil, err
	}
	f.invalidateDirCache()
	f.changed(0)
	return n, nil
}

func (f *FS) Unlink(parent int64, name string) error {
	if isSnapIno(parent) || isBackupIno(parent) || (parent == 1 && (name == ".snapshots" || name == ".backups")) {
		return meta.ErrReadOnly
	}
	// Atomically unlink in SQLite FIRST and obtain the exact unlinked inode's (Ino, State, LocalPath)
	// so a concurrent Rename+Create on the same name can NEVER delete a living renamed inode's staging file!
	removed, err := f.meta.UnlinkWithInfo(parent, name)
	if err != nil {
		return err
	}
	if removed.StillLinked {
		// Another hard link still references this inode (e.g. atomic link(tmp, dst) + unlink(tmp)):
		// keep inode metadata, extents, and local staging file completely intact!
		f.invalidateDirCache()
		return nil
	}
	f.changed(0)
	mu := f.inoLock(removed.Ino)
	mu.Lock()
	defer mu.Unlock()
	f.invalidateExtents([]int64{removed.Ino})
	f.clearCanceledIno(removed.Ino)
	lp := ""
	if removed.State == meta.StateLocalDirty || removed.State == meta.StateLocalOnly {
		lp = removed.LocalPath
	}
	f.unstage(removed.Ino, -1, lp)
	f.syncOnUnlink(parent, name, removed)
	return nil
}

func (f *FS) Rmdir(parent int64, name string) error {
	if isSnapIno(parent) || isBackupIno(parent) || (parent == 1 && (name == ".snapshots" || name == ".backups")) {
		return meta.ErrReadOnly
	}
	rem, err := f.meta.RmdirWithInfo(parent, name)
	if err != nil {
		return err
	}
	f.invalidateDirCache()
	f.syncOnRemoveDir(parent, name, rem.ObjID, rem.MergedObjs)
	f.changed(0)
	return nil
}

func (f *FS) Rename(oldParent int64, oldName string, newParent int64, newName string) error {
	return f.RenameEx(oldParent, oldName, newParent, newName, false)
}

func (f *FS) RenameEx(oldParent int64, oldName string, newParent int64, newName string, noReplace bool) error {
	if isSnapIno(oldParent) || isSnapIno(newParent) || isBackupIno(oldParent) || isBackupIno(newParent) ||
		(oldParent == 1 && (oldName == ".snapshots" || oldName == ".backups")) ||
		(newParent == 1 && (newName == ".snapshots" || newName == ".backups")) {
		return meta.ErrReadOnly
	}
	moving, _ := f.meta.Lookup(oldParent, oldName)
	if err := f.writeOutBeforeReplacing(moving, newParent, newName); err != nil {
		return err
	}
	replaced, err := f.meta.RenameWithOptions(oldParent, oldName, newParent, newName, noReplace)
	if err != nil {
		return err
	}
	f.invalidateDirCache()
	f.syncOnRename(moving, replaced, oldParent, oldName, newParent, newName)
	f.changed(0)
	if replaced.Ino != 0 && !replaced.StillLinked {
		mu := f.inoLock(replaced.Ino)
		mu.Lock()
		defer mu.Unlock()
		f.invalidateExtents([]int64{replaced.Ino})
		f.clearCanceledIno(replaced.Ino)
		lp := ""
		if replaced.State == meta.StateLocalDirty || replaced.State == meta.StateLocalOnly {
			lp = replaced.LocalPath
		}
		f.unstage(replaced.Ino, -1, lp)
	}
	return nil
}

// writeOutBeforeReplacing writes a new file out before it takes the place of another one. Many programs
// save like that without fsync, and rely on finding either the old or the new content after a power cut.
func (f *FS) writeOutBeforeReplacing(moving *meta.Inode, newParent int64, newName string) error {
	if moving == nil || moving.Kind != meta.KindFile || moving.State != meta.StateLocalDirty {
		return nil
	}
	if old, err := f.meta.Lookup(newParent, newName); err != nil || old.Kind != meta.KindFile || old.Ino == moving.Ino {
		return nil
	}
	if wh := f.borrowWriter(moving.Ino); wh != nil { // its size is not recorded yet
		err := wh.Flush()
		if cerr := wh.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return err
		}
	}
	staged := f.cache.StagingFilePath(moving.Ino, moving.LocalPath)
	err := durable.WriteOut(staged)
	if errors.Is(err, os.ErrPermission) && cache.LetOwnerIn(staged) {
		err = durable.WriteOut(staged)
	}
	if errors.Is(err, os.ErrNotExist) {
		return nil // it is empty, or has just been uploaded
	}
	return err
}

// RemoveResult reports summary stats for fast control-plane RemovePath deletions.
type RemoveResult struct {
	Path              string `json:"path"`
	DeletedFiles      int    `json:"deleted_files"`
	DeletedDirs       int    `json:"deleted_dirs"`
	FreedStagingBytes int64  `json:"freed_staging_bytes"`
}

// RemovePath deletes a file or an entire directory subtree atomically inside a single batched SQLite
// transaction (bypassing per-file FUSE kernel IPC -> 500-1000x faster than POSIX rm -rf on large trees).
func (f *FS) RemovePath(relPath string, recursive bool) (*RemoveResult, error) {
	clean := path.Clean("/" + relPath)
	if clean == "/" {
		return nil, errors.New("refusing to remove root /")
	}
	if clean == "/.snapshots" || strings.HasPrefix(clean, "/.snapshots/") ||
		clean == "/.backups" || strings.HasPrefix(clean, "/.backups/") {
		return nil, meta.ErrReadOnly
	}
	target, err := f.LookupPath(clean)
	if err != nil {
		return nil, err
	}
	parentIno, err := f.LookupDirIno(path.Dir(clean))
	if err != nil {
		return nil, err
	}
	base := path.Base(clean)

	if target.Kind != meta.KindDir {
		f.finishUnstaging()
		before := f.cache.StagingBytes()
		if err := f.Unlink(parentIno, base); err != nil {
			return nil, err
		}
		f.finishUnstaging()
		freed := max(before-f.cache.StagingBytes(), int64(0))
		return &RemoveResult{
			Path:              clean,
			DeletedFiles:      1,
			FreedStagingBytes: freed,
		}, nil
	}

	if !recursive {
		if err := f.Rmdir(parentIno, base); err != nil {
			return nil, err
		}
		return &RemoveResult{
			Path:        clean,
			DeletedDirs: 1,
		}, nil
	}

	// Safety guard: refuse to silently orphan an active host offload symlink; subdirectories inside
	// an offloaded project (e.g. /offloads/proj/node_modules) ARE allowed!
	if orig, hasOffload, err := f.meta.HasOffloadInSubtree(target.Ino); err != nil {
		return nil, err
	} else if hasOffload {
		return nil, fmt.Errorf("%s contains active offload root (%s); use 'hollow restore' or 'hollow purge'", clean, orig)
	}

	refs, dirCount, err := f.meta.DeleteSubtreeWithStats(target.Ino)
	if err != nil {
		return nil, err
	}
	f.invalidateDirCache()

	f.finishUnstaging()
	before := f.cache.StagingBytes()
	inos := make([]int64, 0, len(refs))
	for _, r := range refs {
		inos = append(inos, r.Ino)
		if r.State == meta.StateLocalDirty || r.State == meta.StateLocalOnly || f.isOpenForWrite(r.Ino) {
			f.unstage(r.Ino, -1, r.LocalPath)
		}
	}
	f.finishUnstaging()
	freed := max(before-f.cache.StagingBytes(), int64(0))
	f.invalidateExtents(inos)
	f.clearCanceledInos(refs)
	f.syncOnRemoveDir(parentIno, base, target.ObjID, target.MergedObjs)

	return &RemoveResult{
		Path:              clean,
		DeletedFiles:      len(refs),
		DeletedDirs:       dirCount,
		FreedStagingBytes: freed,
	}, nil
}

// ReadAt reads len(dest) bytes from ino at file offset off.
func (f *FS) ReadAt(ctx context.Context, ino int64, dest []byte, off int64) (int, error) {
	if len(dest) == 0 {
		return 0, nil
	}
	if isBackupIno(ino) {
		exts, parentIno, fileSize, err := f.backupGetExtents(ino)
		if err != nil {
			return 0, err
		}
		if off >= fileSize {
			return 0, io.EOF
		}
		if off+int64(len(dest)) > fileSize {
			dest = dest[:fileSize-off]
		}
		if len(exts) == 0 {
			if len(dest) > 0 {
				clear(dest)
				f.Metrics.LocalHits.Add(1)
				return len(dest), nil
			}
			return 0, io.EOF
		}
		return f.readExtents(ctx, ino, parentIno, true, exts, dest, off)
	}

	snapView := isSnapIno(ino)

	// Zero-SQLite hot fast path: if clean/cloud inode is already in extCache (and not open for write),
	// serve straight from RAM ring / SSD cache with 0 SQLite round-trips!
	var exts []meta.ExtentWithBlob
	var fileSize int64
	var parentIno int64
	if !snapView {
		f.extMu.RLock()
		ent, ok := f.extCache[ino]
		f.extMu.RUnlock()
		if ok && !f.isOpenForWrite(ino) {
			parentIno = ent.parentIno
			fileSize = ent.size
			exts = ent.exts
			if off >= fileSize {
				return 0, io.EOF
			}
			if off+int64(len(dest)) > fileSize {
				dest = dest[:fileSize-off]
			}
		}
	}

	if exts == nil {
		var node *meta.Inode
		var err error
		if snapView {
			node, err = f.snapGetAttr(ino)
		} else {
			node, err = f.meta.GetInode(ino)
		}
		if err != nil {
			return 0, err
		}
		if node.Kind != meta.KindFile {
			return 0, meta.ErrIsDir
		}

		// Fast path 0: actively open writer in RAM -> clamp against LIVE ow.size (not stale SQLite size)
		// and read directly from its open *os.File!
		if !snapView {
			f.writersMu.Lock()
			if ow, ok := f.writers[ino]; ok {
				ow.mu.Lock()
				liveSz := ow.size
				if off >= liveSz {
					ow.mu.Unlock()
					f.writersMu.Unlock()
					return 0, io.EOF
				}
				rdDest := dest
				if off+int64(len(rdDest)) > liveSz {
					rdDest = rdDest[:liveSz-off]
				}
				n, rerr := ow.file.ReadAt(rdDest, off)
				ow.mu.Unlock()
				f.writersMu.Unlock()
				if rerr == nil || errors.Is(rerr, io.EOF) {
					f.Metrics.LocalHits.Add(1)
					return n, rerr
				}
			} else {
				f.writersMu.Unlock()
			}
		}

		if off >= node.Size {
			return 0, io.EOF
		}
		if off+int64(len(dest)) > node.Size {
			dest = dest[:node.Size-off]
		}

		// Fast path 1: dirty/local-only file lives right in staging on local disk.
		if node.State == meta.StateLocalDirty || node.State == meta.StateLocalOnly {
			stg := f.cache.StagingFilePath(node.Ino, node.LocalPath)
			sf, err := cache.OpenStaged(stg, os.O_RDONLY)
			if err == nil {
				n, rerr := sf.ReadAt(dest, off)
				_ = sf.Close()
				if rerr == nil || errors.Is(rerr, io.EOF) {
					f.Metrics.LocalHits.Add(1)
					return n, rerr
				}
			}
			// Race: packer might have just committed it while we read; re-fetch inode!
			node, err = f.meta.GetInode(ino)
			if err != nil {
				return 0, err
			}
			if node.State == meta.StateLocalDirty || node.State == meta.StateLocalOnly {
				return 0, fmt.Errorf("missing staging file for dirty inode %d", ino)
			}
		}

		if snapView {
			sid, origIno := decodeSnapIno(ino)
			exts, err = f.meta.SnapGetExtents(sid, origIno)
		} else {
			exts, parentIno, err = f.getCleanExtents(ino, node.Size)
		}
		if err != nil {
			return 0, err
		}
	}
	if len(exts) == 0 {
		if len(dest) > 0 {
			// Entirely sparse all-zero file (0 non-zero extents, Size > 0): zero-fill cleanly.
			clear(dest)
			f.Metrics.LocalHits.Add(1)
			return len(dest), nil
		}
		return 0, io.EOF
	}

	return f.readExtents(ctx, ino, parentIno, snapView, exts, dest, off)
}

const (
	// Small-chunk multi-extent files (e.g. FastCDC backup/dedup blobs <= 512 KiB per extent)
	// benefit hugely from file-scoped contiguous range coalescing within the same pack:
	// 1 Range GET instead of N serial RTTs, without fetching unrelated files from mixed packs.
	fileRunMaxBlobRawBytes = 512 * 1024
	fileRunMaxGapBytes     = 64 * 1024
	fileRunCacheSkipBytes  = 256 * 1024
	fileRunMaxWindowBytes  = 4 * 1024 * 1024
	fileRunNormalMaxFileSz = 8 * 1024 * 1024
	fileRunMaxCacheFileSz  = 64 * 1024 * 1024

	maxLookaheadExtents = 1024 // a file made of changed pages can have one for every 4 KiB
	lookaheadStep       = 64 * 1024
)

// fileRunCacheMaxBytes scales the cacheable multi-extent file size limit with SSD cache capacity:
//   - tiny caches (<= 32 MiB): cap/8 (<= 12.5% of SSD so one medium file never flushes small caches)
//   - standard caches (64-256 MiB): 8 MiB
//   - multi-GiB caches (512 MiB -> 16 MiB, 1 GiB -> 32 MiB, >= 2 GiB -> 64 MiB)
// Medium-large assets (10-64 MiB) enter SSD (directly if < 1 MiB chunks, or via Ghost on 2nd touch
// if >= 1 MiB blobs), while giant streaming media (> 64 MiB) continues bypassing SSD via KindSeqStream.
func (f *FS) fileRunCacheMaxBytes() int64 {
	maxB := f.cache.MaxBytes()
	if maxB <= 0 {
		return fileRunNormalMaxFileSz
	}
	floor := min(int64(fileRunNormalMaxFileSz), maxB/8)
	scaled := min(int64(fileRunMaxCacheFileSz), maxB/32)
	return max(floor, scaled)
}

// putKindOf returns how to cache a blob fetched as kind. A stream reads every part of a file once and
// leaves nothing in the cache, but it comes back to a blob that is used in several places.
func putKindOf(b meta.Blob, kind cache.PutKind) cache.PutKind {
	if b.PartlyUsed && kind == cache.KindSeqStream {
		return cache.KindNormal
	}
	return kind
}

func extentsEndSize(exts []meta.ExtentWithBlob) int64 {
	if len(exts) == 0 {
		return 0
	}
	last := exts[len(exts)-1]
	return last.FileOffset + last.Length
}

// fileOwnsPackMajority reports whether this file's extents account for at least half of
// packID's raw bytes. Prevents sequential streams of small/medium files packed inside 32 MiB
// mixed packs from downloading 40 MiB of unrelated neighbors into the DRAM ring.
func fileOwnsPackMajority(exts []meta.ExtentWithBlob, packID string, packRaw int64) bool {
	if packRaw <= 0 {
		return false
	}
	var owned int64
	seen := make(map[string]struct{}, 16)
	for i := range exts {
		b := exts[i].Blob
		if b.PackID != packID {
			continue
		}
		if _, dup := seen[b.Hash]; dup {
			continue
		}
		seen[b.Hash] = struct{}{}
		owned += b.RawLen
		if owned*2 >= packRaw {
			return true
		}
	}
	return owned*2 >= packRaw
}

// wholePackPays reports whether a stream of this file should fetch a pack as a whole: it fits into
// limit, the file owns most of it, and most of it is still in use. The blobs of a pack that is mostly
// left from older versions of the file are fetched on their own.
func wholePackPays(exts []meta.ExtentWithBlob, packID string, blobs []meta.Blob, limit int64) bool {
	raw := packRawBytes(blobs)
	if len(blobs) < 2 || raw > limit {
		return false
	}
	var used, end int64
	for _, b := range blobs {
		used += b.EncLen
		end = max(end, b.PackOffset+b.EncLen)
	}
	return used*4 >= end*3 && fileOwnsPackMajority(exts, packID, raw)
}

// streamsWholePack reports whether a stream of this file gets a pack as a whole, or is getting it.
func (f *FS) streamsWholePack(exts []meta.ExtentWithBlob, packID string) bool {
	if f.isPackInFlight(packID) {
		return true
	}
	ramCap := f.cache.RAMCap()
	if ramCap <= 0 {
		return false
	}
	blobs, err := f.getPackBlobs(packID)
	return err == nil && wholePackPays(exts, packID, blobs, ramCap)
}

// collectFilePackRun collects a compact contiguous run of THIS file's uncached small extents
// inside the same pack starting at startIdx, up to rawBudget (always allowing extents strictly
// overlapping reqEnd) while rejecting wide gaps (> fileRunMaxGapBytes).
func (f *FS) collectFilePackRun(exts []meta.ExtentWithBlob, startIdx int, reqEnd int64, rawBudget int64) (run []meta.Blob, minOff, maxOff, totalRaw int64) {
	first := exts[startIdx].Blob
	if first.RawLen > fileRunMaxBlobRawBytes || first.EncLen <= 0 {
		return nil, 0, 0, 0
	}
	packID := first.PackID
	minOff = first.PackOffset
	maxOff = first.PackOffset + first.EncLen
	totalEnc := first.EncLen
	totalRaw = first.RawLen
	var cachedSkip int64
	run = []meta.Blob{first}
	seen := map[string]struct{}{first.Hash: {}}

	for j := startIdx + 1; j < len(exts); j++ {
		b := exts[j].Blob
		if b.PackID != packID || b.RawLen > fileRunMaxBlobRawBytes || b.EncLen <= 0 {
			break
		}
		if _, dup := seen[b.Hash]; dup {
			continue
		}
		if f.isFileRunBlobInFlight(b.Hash) {
			break
		}
		if f.cache.HasBlob(b.Hash) {
			// Allow bridging small already-cached extents of THIS file (<= 256 KiB total) so one
			// cached chunk does not appear as an unrelated-file gap and shatter the run into single RTTs.
			if cachedSkip+b.EncLen > fileRunCacheSkipBytes {
				break
			}
			newMin := min(minOff, b.PackOffset)
			newMax := max(maxOff, b.PackOffset+b.EncLen)
			newEnc := totalEnc + b.EncLen
			if (newMax-newMin)-newEnc > fileRunMaxGapBytes {
				break
			}
			minOff = newMin
			maxOff = newMax
			totalEnc = newEnc
			cachedSkip += b.EncLen
			seen[b.Hash] = struct{}{}
			continue
		}
		neededNow := reqEnd > 0 && exts[j].FileOffset < reqEnd
		if !neededNow && totalRaw+b.RawLen > rawBudget {
			break
		}
		newMin := min(minOff, b.PackOffset)
		newMax := max(maxOff, b.PackOffset+b.EncLen)
		newEnc := totalEnc + b.EncLen
		gap := (newMax - newMin) - newEnc
		if gap > fileRunMaxGapBytes {
			break
		}
		minOff = newMin
		maxOff = newMax
		totalEnc = newEnc
		totalRaw += b.RawLen
		seen[b.Hash] = struct{}{}
		run = append(run, b)
	}
	return run, minOff, maxOff, totalRaw
}

func (f *FS) isFileRunBlobInFlight(hash string) bool {
	f.fileRunMu.Lock()
	_, ok := f.fileRunInFlight[hash]
	f.fileRunMu.Unlock()
	return ok
}

func (f *FS) waitFileRunBlob(ctx context.Context, hash string) bool {
	f.fileRunMu.Lock()
	ch, ok := f.fileRunInFlight[hash]
	f.fileRunMu.Unlock()
	if !ok {
		return false
	}
	select {
	case <-ch:
		return true
	case <-ctx.Done():
		return false
	}
}

func (f *FS) registerFileRunBlobs(blobs []meta.Blob) func() {
	done := make(chan struct{})
	registered := make([]string, 0, len(blobs))
	f.fileRunMu.Lock()
	for _, b := range blobs {
		if _, exists := f.fileRunInFlight[b.Hash]; !exists {
			f.fileRunInFlight[b.Hash] = done
			registered = append(registered, b.Hash)
		}
	}
	f.fileRunMu.Unlock()
	return func() {
		f.fileRunMu.Lock()
		for _, h := range registered {
			if f.fileRunInFlight[h] == done {
				delete(f.fileRunInFlight, h)
			}
		}
		f.fileRunMu.Unlock()
		close(done)
	}
}

func (f *FS) fetchFilePackRun(ctx context.Context, packID, remoteID string, blobs []meta.Blob, minOff, maxOff int64, kind cache.PutKind) (map[string][]byte, error) {
	sfKey := fmt.Sprintf("filerun:%s:%d:%d", packID, minOff, maxOff)
	val, err := f.sf.Do(ctx, sfKey, func(callCtx context.Context) (any, error) {
		releaseBlobs := f.registerFileRunBlobs(blobs)
		defer releaseBlobs()

		t0 := time.Now()
		data, err := f.backend.GetRange(callCtx, remoteID, minOff, maxOff-minOff)
		if err != nil {
			return nil, err
		}
		f.recordGet(time.Since(t0), maxOff-minOff)
		f.Metrics.BlobFetches.Add(1)

		out := make(map[string][]byte, len(blobs))
		if len(blobs) < 4 {
			for _, b := range blobs {
				relOff := b.PackOffset - minOff
				if relOff < 0 || relOff+b.EncLen > int64(len(data)) {
					continue
				}
				h, err := crypto.ParseHashHex(b.Hash)
				if err != nil {
					continue
				}
				raw, err := crypto.DecryptBlob(f.masterKey, h, data[relOff:relOff+b.EncLen], b.RawLen, b.Flags)
				if err != nil {
					continue
				}
				out[b.Hash] = raw
			}
		} else {
			workers := min(runtime.NumCPU(), len(blobs))
			if workers < 1 {
				workers = 1
			}
			ch := make(chan meta.Blob, len(blobs))
			for _, b := range blobs {
				ch <- b
			}
			close(ch)
			var outMu sync.Mutex
			var wg sync.WaitGroup
			for i := 0; i < workers; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for b := range ch {
						relOff := b.PackOffset - minOff
						if relOff < 0 || relOff+b.EncLen > int64(len(data)) {
							continue
						}
						h, err := crypto.ParseHashHex(b.Hash)
						if err != nil {
							continue
						}
						raw, err := crypto.DecryptBlob(f.masterKey, h, data[relOff:relOff+b.EncLen], b.RawLen, b.Flags)
						if err != nil {
							continue
						}
						outMu.Lock()
						out[b.Hash] = raw
						outMu.Unlock()
					}
				}()
			}
			wg.Wait()
		}
		// Insert decrypted blobs in reverse order AFTER all workers finish so a forward
		// sequential reader that hits blobs[0] in cache never races ahead of blobs[1..N-1]
		// and triggers a duplicate Range GET for already-downloaded extents.
		for i := len(blobs) - 1; i >= 0; i-- {
			b := blobs[i]
			if raw, ok := out[b.Hash]; ok {
				_ = f.cache.PutBlobWithKind(b.Hash, raw, putKindOf(b, kind))
			}
		}
		return out, nil
	})
	if err != nil {
		return nil, err
	}
	if val == nil {
		return nil, nil
	}
	return val.(map[string][]byte), nil
}

func (f *FS) readExtents(ctx context.Context, ino int64, parentIno int64, snapView bool, exts []meta.ExtentWithBlob, dest []byte, off int64) (int, error) {
	// Track sequential access on files that are not fetched as a whole.
	isSequential := false
	var frameAhead int64
	if len(exts) > 1 || len(exts) == 1 && exts[0].Blob.RawLen > smallFileBytes {
		isSequential, frameAhead = f.recordSeqAccess(ino, off, int64(len(dest)))
	}
	fileSize := extentsEndSize(exts)

	// Binary search first extent whose end > off.
	idx := sort.Search(len(exts), func(i int) bool {
		return exts[i].FileOffset+exts[i].Length > off
	})

	planned := false // read-ahead for the parts of blobs in this request
	// Small reads plan it once for every step: nothing changes in between.
	steps := off%lookaheadStep == 0 || off/lookaheadStep != (off+int64(len(dest)))/lookaheadStep
	lookAhead := func(b meta.Blob) {
		if isSequential && steps && idx+1 < len(exts) && !(planned && b.PartlyUsed) {
			f.scheduleSequentialPrefetch(exts, idx)
			planned = true
		}
	}

	if len(exts) > 1 && idx < len(exts) && fileSize <= wholeFileBytes && f.isHighRTT() && !f.cache.HasBlob(exts[idx].Blob.Hash) {
		if fileSize <= smallFileBytes && !snapView && !f.isFileRunBlobInFlight(exts[idx].Blob.Hash) {
			f.aheadMiss(parentIno, exts[idx].Blob)
		}
		f.fetchSmallFile(ctx, exts)
	} else if idx+minScatteredFetches <= len(exts) {
		kind := cache.KindNormal
		if isSequential && fileSize > f.fileRunCacheMaxBytes() {
			kind = cache.KindSeqStream
		}
		f.fetchScatteredOf(ctx, exts[idx:], exts, off+int64(len(dest)), isSequential, kind)
	}

	totalRead := 0
	retried := -1
	for idx < len(exts) && totalRead < len(dest) {
		ex := exts[idx]
		curFileOff := off + int64(totalRead)
		if curFileOff < ex.FileOffset {
			// Sparse hole -> zero fill.
			gap := int(min(int64(len(dest)-totalRead), ex.FileOffset-curFileOff))
			clear(dest[totalRead : totalRead+gap])
			totalRead += gap
			continue
		}
		offInExt := curFileOff - ex.FileOffset
		offInBlob := ex.BlobOffset + offInExt
		want := int(min(int64(len(dest)-totalRead), ex.Length-offInExt))
		if want <= 0 {
			idx++
			continue
		}

		// Head (first 128 KiB) & Tail (last 128 KiB) frames of multi-extent large files carry
		// container metadata (headers, indexes, footers) -> high-priority cache tier.
		isHeadTail := len(exts) > 1 && ((idx == 0 && offInExt < 128*1024) || (idx == len(exts)-1 && offInExt+int64(want) >= ex.Length-128*1024))

		// File-scoped contiguous range coalescing for small-chunk multi-extent files (e.g. FastCDC
		// backup/dedup blobs): pull contiguous missing extents of THIS file inside the same pack in
		// ONE Range GET instead of serial per-chunk RTTs or downloading unrelated mixed-pack files.
		if len(exts) > 1 && ex.Blob.RawLen <= fileRunMaxBlobRawBytes {
			if f.readCachedBlob(ex.Blob.Hash, offInBlob, dest[totalRead:totalRead+want]) {
				f.Metrics.LocalHits.Add(1)
				if fileSize <= smallFileBytes {
					f.aheadHit(ex.Blob.Hash)
				}
				lookAhead(ex.Blob)
				totalRead += want
				idx++
				continue
			}
			// If a background sequential prefetch or sibling reader is already fetching a run
			// containing this extent, wait for it instead of firing a duplicate overlapping Range GET.
			if f.waitFileRunBlob(ctx, ex.Blob.Hash) {
				if f.readCachedBlob(ex.Blob.Hash, offInBlob, dest[totalRead:totalRead+want]) {
					f.Metrics.LocalHits.Add(1)
					lookAhead(ex.Blob)
					totalRead += want
					idx++
					continue
				}
			}
			// If whole-pack sequential prefetch already owns (or is actively downloading) this pack,
			// delegate directly to readFromBlob so we coalesce on the shared "pack:<packID>" flight
			// instead of issuing a duplicate "filerun:" GET for the same bytes.
			if !isSequential || ex.Blob.PartlyUsed || !f.streamsWholePack(exts, ex.Blob.PackID) {
				budget := int64(len(dest) - totalRead)
				maxWin := int64(fileRunMaxWindowBytes)
				if ramCap := f.cache.RAMCap(); ramCap > 0 && ramCap/2 < maxWin {
					maxWin = max(ramCap/2, int64(512*1024))
				}
				cacheFileLim := f.fileRunCacheMaxBytes()
				if isSequential {
					// Coalesce full sequential runs regardless of reader buffer size (e.g. 4-8 KiB HTTP streams).
					if maxWin > budget {
						budget = maxWin
					}
				} else if frameAhead > 0 {
					// Honor two-stage forward read-ahead (384 KiB -> 1 MiB) during sequential ramp-up
					// and post-seek / post-cached-prefix reads just like framed 4 MiB blobs.
					if ahead := min(frameAhead, maxWin); ahead > budget {
						budget = ahead
					}
				} else if len(dest) >= crypto.FramePlainSize {
					if off == 0 && fileSize <= cacheFileLim {
						if maxWin > budget {
							budget = maxWin
						}
					} else if off == 0 && f.isHighRTT() {
						if firstLargeReadAhead > budget {
							budget = firstLargeReadAhead
						}
					}
				}
				f.runPlanMu.Lock()
				if retried != idx && (f.isFileRunBlobInFlight(ex.Blob.Hash) || f.cache.HasBlob(ex.Blob.Hash)) {
					f.runPlanMu.Unlock()
					retried = idx
					continue // somebody else has just been faster
				}
				run, minOff, maxOff, _ := f.collectFilePackRun(exts, idx, off+int64(len(dest)), budget)
				if len(run) < 2 {
					f.runPlanMu.Unlock()
				} else {
					release := f.registerFileRunBlobs(run)
					f.runPlanMu.Unlock()
					putKind := cache.KindNormal
					if isSequential && fileSize > cacheFileLim {
						putKind = cache.KindSeqStream
					}
					fetched, ferr := f.fetchFilePackRun(ctx, ex.Blob.PackID, ex.Blob.RemoteID, run, minOff, maxOff, putKind)
					release()
					if ferr == nil {
						if raw, ok := fetched[ex.Blob.Hash]; ok {
							if offInBlob >= int64(len(raw)) {
								break
							}
							n := copy(dest[totalRead:totalRead+want], raw[offInBlob:])
							totalRead += n
							if n < want {
								break
							}
							idx++
							continue
						}
					} else if ctx.Err() != nil {
						return totalRead, ctx.Err()
					}
				}
			}
		}

		lookAhead(ex.Blob)

		n, err := f.readFromBlob(ctx, ino, parentIno, exts, idx, ex.Blob, offInBlob, dest[totalRead:totalRead+want], len(exts) == 1, isSequential, frameAhead, isHeadTail)
		// A gc can have moved the blob to another pack since the extents were read, and do that again before
		// this read gets there.
		for try := 0; err != nil && ctx.Err() == nil && try < maxMoves; try++ {
			f.invalidateExtents([]int64{ino})
			f.packInfoMu.Lock()
			f.delPackBlobsLocked(ex.Blob.PackID)
			f.packInfoMu.Unlock()
			var freshExts []meta.ExtentWithBlob
			if !snapView {
				freshExts, _ = f.meta.GetExtents(ino)
			}
			fIdx := sort.Search(len(freshExts), func(i int) bool {
				return freshExts[i].FileOffset+freshExts[i].Length > curFileOff
			})
			if fIdx < len(freshExts) && freshExts[fIdx].FileOffset <= curFileOff {
				if freshExts[fIdx].Blob.RemoteID == ex.Blob.RemoteID {
					break
				}
				exts, idx = freshExts, fIdx
				ex = exts[idx]
				offInExt = curFileOff - ex.FileOffset
				offInBlob = ex.BlobOffset + offInExt
				want = int(min(int64(len(dest)-totalRead), ex.Length-offInExt))
			} else if fresh, moved := f.movedBlob(ex.Blob); moved { // the file was deleted, or is one of a snapshot
				ex.Blob = fresh
			} else {
				break
			}
			n, err = f.readFromBlob(ctx, ino, parentIno, exts, idx, ex.Blob, offInBlob, dest[totalRead:totalRead+want], len(exts) == 1, isSequential, frameAhead, isHeadTail)
		}
		if err != nil {
			return totalRead, err
		}
		totalRead += n
		if n < want {
			break
		}
		idx++
	}
	// Trailing sparse hole beyond the last non-zero extent up to clamped file size.
	if totalRead < len(dest) {
		clear(dest[totalRead:])
		totalRead = len(dest)
	}
	return totalRead, nil
}

// recordSeqAccess tracks up to maxStreamsPerInode independent read streams per inode
// (ZFS zfetch style) so interleaved header + footer + mid-file reads preserve each
// stream's locality independently, while strictly separating random point reads from
// contiguous forward streams.
func (f *FS) recordSeqAccess(ino, off, length int64) (isSequential bool, frameAhead int64) {
	now := time.Now()
	highRTT := f.isHighRTT()
	end := off + length

	f.seqMu.Lock()
	defer f.seqMu.Unlock()

	st, ok := f.seqTrack[ino]
	if !ok || now.Sub(st.updatedAt) > 30*time.Second {
		if !ok && len(f.seqTrack) >= maxSeqTrackEntries {
			for k, v := range f.seqTrack {
				if now.Sub(v.updatedAt) > 30*time.Second {
					delete(f.seqTrack, k)
				}
			}
			if len(f.seqTrack) >= maxSeqTrackEntries {
				evict := maxSeqTrackEntries / 4
				for k := range f.seqTrack {
					delete(f.seqTrack, k)
					evict--
					if evict <= 0 {
						break
					}
				}
			}
		}
		st = &seqState{updatedAt: now}
		f.seqTrack[ino] = st
	}
	st.updatedAt = now

	// Prune stale streams (>30s idle).
	nAlive := 0
	for _, sm := range st.streams {
		if now.Sub(sm.updatedAt) <= 30*time.Second {
			st.streams[nAlive] = sm
			nAlive++
		}
	}
	st.streams = st.streams[:nAlive]

	// 1. Match an active sequential stream (tolerating out-of-order FUSE kernel readahead,
	//    while treating a rewind to offset 0 as a fresh stream).
	for _, sm := range st.streams {
		if sm.inSeq && off > 0 && off >= sm.winEnd-2*1024*1024 && off <= sm.winEnd+8*1024*1024 {
			if end > sm.winEnd {
				sm.winEnd = end
			}
			sm.updatedAt = now
			return true, 0
		}
	}

	// 2. Match strictly contiguous / near-adjacent forward progression (<= 64 KiB gap)
	//    so random B-tree page hops or unrelated small reads never falsely trigger read-ahead.
	//    The kernel reads ahead with several requests at once, which can overtake each other: a large
	//    read may skip as much as its own length, and another one fills the gap.
	gap := int64(crypto.FramePlainSize)
	if length >= crypto.FramePlainSize {
		gap = max(gap, length)
	}
	var matched *seqStream
	var bestDist int64 = 1<<62 - 1
	for _, sm := range st.streams {
		if !sm.inSeq && off >= sm.winStart && end <= sm.winEnd && length >= crypto.FramePlainSize && sm.skipped >= length {
			sm.skipped -= length
			matched = sm
			break
		}
		if !sm.inSeq && off >= sm.winStart && off <= sm.winEnd+gap && end > sm.winEnd {
			dist := off - sm.winEnd
			if dist < 0 {
				dist = -dist
			}
			if dist < bestDist {
				bestDist = dist
				matched = sm
			}
		}
	}
	if matched != nil {
		matched.skipped += max(0, off-matched.winEnd)
		matched.winEnd = max(matched.winEnd, end)
		matched.seqBytes += length
		matched.readCount++
		matched.updatedAt = now
	}
	ns := &seqStream{
		winStart:  off,
		winEnd:    end,
		seqBytes:  length,
		readCount: 1,
		// Files whose head (<= 1 MiB) was already served by OS page cache or SSD cache
		// should escalate as a normal sequential stream rather than waiting for 4 MiB.
		seeked:    off > 1024*1024,
		updatedAt: now,
	}
	if length >= crypto.FramePlainSize {
		if matched != nil {
			matched = st.join(matched, gap)
		} else if s := st.join(ns, gap); s != ns {
			matched = s
		} else if s.readCount > 1 {
			st.streams = append(st.streams, s)
			matched = s
		}
	}
	if matched != nil {
		if matched.inSeq {
			return true, 0
		}
		span := matched.winEnd - matched.winStart
		if !matched.seeked {
			if matched.readCount >= 3 && matched.seqBytes >= 512*1024 && span >= 512*1024 {
				matched.inSeq = true
				return true, 0
			}
		} else if matched.readCount >= 4 && matched.seqBytes >= 4*1024*1024 && span >= 4*1024*1024 {
			matched.inSeq = true
			return true, 0
		}
		if matched.seqBytes >= 2*crypto.FramePlainSize {
			if highRTT {
				return false, seqForwardBlockSize
			}
			return false, 256 * 1024
		}
		return false, 0
	}

	// 3. New cold stream at a fresh offset: allocate or evict the oldest tracked stream.
	if len(st.streams) < maxStreamsPerInode {
		st.streams = append(st.streams, ns)
	} else {
		oldestIdx := 0
		for i := 1; i < len(st.streams); i++ {
			if st.streams[i].updatedAt.Before(st.streams[oldestIdx].updatedAt) {
				oldestIdx = i
			}
		}
		st.streams[oldestIdx] = ns
	}
	// Tiny/targeted cold reads (< 64 KiB) never over-fetch; large OS/FUSE reads (>= 64 KiB)
	// on high-RTT links fetch a bounded 384 KiB forward window.
	if highRTT && length >= crypto.FramePlainSize {
		return false, firstLargeReadAhead
	}
	return false, 0
}

func (f *FS) isPackInFlight(packID string) bool {
	f.hitMu.Lock()
	_, ok := f.packInFlight[packID]
	f.hitMu.Unlock()
	return ok
}

func (f *FS) tryClaimPackInFlight(packID string) bool {
	f.hitMu.Lock()
	defer f.hitMu.Unlock()
	if _, planned := f.packInFlight[packID]; planned {
		return false
	}
	f.packInFlight[packID] = false
	return true
}

// beginPrefetch reports whether a planned prefetch is still wanted.
func (f *FS) beginPrefetch(key string) bool {
	f.hitMu.Lock()
	defer f.hitMu.Unlock()
	if _, planned := f.packInFlight[key]; !planned {
		return false
	}
	f.packInFlight[key] = true
	return true
}

// callOffPrefetch is for a reader who is about to download something himself. A prefetch of it that has
// not begun yet could come so late that he has read it and the cache has dropped it again.
func (f *FS) callOffPrefetch(key string) {
	f.hitMu.Lock()
	if begun, planned := f.packInFlight[key]; planned && !begun {
		delete(f.packInFlight, key)
	}
	f.hitMu.Unlock()
}

func (f *FS) releasePackInFlight(packID string) {
	f.hitMu.Lock()
	delete(f.packInFlight, packID)
	f.hitMu.Unlock()
}

func packRawBytes(blobs []meta.Blob) int64 {
	var total int64
	seen := make(map[string]struct{}, len(blobs))
	for _, b := range blobs {
		if _, dup := seen[b.Hash]; dup {
			continue
		}
		seen[b.Hash] = struct{}{}
		total += b.RawLen
	}
	return total
}

func (f *FS) scheduleSequentialPrefetch(exts []meta.ExtentWithBlob, startIdx int) {
	// Strictly bound lookahead to at most half the DRAM ring capacity so prefetching
	// can NEVER evict the currently active chunk or thrash itself on tiny-RAM configs!
	ramCap := f.cache.RAMCap()
	budget := ramCap / 2
	if budget <= 0 {
		return
	}

	seen := make(map[string]bool, f.cfg.LookaheadPacks)
	var plannedBytes int64
	launched := 0

	putKind := cache.KindSeqStream
	if extentsEndSize(exts) <= f.fileRunCacheMaxBytes() {
		putKind = cache.KindNormal
	}
	var scattered []meta.Blob
	defer func() { f.prefetchScattered(scattered, putKind) }()
	var counted map[string]struct{} // a file can use many parts of the same blob
	for i := startIdx; i < min(len(exts), startIdx+maxLookaheadExtents) && launched < f.cfg.LookaheadPacks && plannedBytes < budget; i++ {
		b := exts[i].Blob
		if exts[i].FileOffset-exts[startIdx].FileOffset > budget {
			return
		}
		if b.PartlyUsed {
			// Only the pages this stream reads count: the rest of the blob is for later, and it is on
			// disk by then.
			plannedBytes += exts[i].Length
			if _, dup := counted[b.Hash]; dup {
				continue
			}
			if counted == nil {
				counted = make(map[string]struct{})
			}
			counted[b.Hash] = struct{}{}
			if f.cache.HasBlob(b.Hash) || f.isFileRunBlobInFlight(b.Hash) {
				continue
			}
			if scattered = append(scattered, b); len(scattered) >= maxScatteredAhead {
				return
			}
			continue
		}
		if f.cache.HasBlob(b.Hash) || f.isFileRunBlobInFlight(b.Hash) {
			// Count already-cached or already-in-flight upcoming chunks against the DRAM
			// lookahead budget so we don't duplicate in-flight runs or evict active chunks.
			plannedBytes += b.RawLen
			continue
		}
		pBlobs, err := f.getPackBlobs(b.PackID)
		if err != nil || len(pBlobs) == 0 {
			continue
		}
		pRaw := packRawBytes(pBlobs)

		// Case A: Whole pack fits comfortably within the DRAM lookahead budget AND this file owns a
		// majority of the pack -> ALWAYS prefetch as a whole pack (1 GET), never shattering pure
		// movie/archive packs, while avoiding downloading unrelated files from mixed backup packs.
		if wholePackPays(exts, b.PackID, pBlobs, budget) {
			if seen[b.PackID] {
				continue
			}
			if f.isPackInFlight(b.PackID) {
				seen[b.PackID] = true
				plannedBytes += pRaw
				continue
			}
			if plannedBytes+pRaw > budget {
				// Enough lookahead is already cached/in-flight; wait for the reader to advance
				// instead of shattering the next pack into individual chunk GETs.
				return
			}
			seen[b.PackID] = true
			if !f.tryClaimPackInFlight(b.PackID) {
				plannedBytes += pRaw
				continue
			}
			plannedBytes += pRaw
			launched++
			putKind := cache.KindSeqStream
			if extentsEndSize(exts) <= f.fileRunCacheMaxBytes() {
				putKind = cache.KindNormal
			}
			packID, remoteID, blobs := b.PackID, b.RemoteID, pBlobs
			if !f.launchPrefetch(func(baseCtx context.Context) {
				if !f.beginPrefetch(packID) {
					return
				}
				defer f.releasePackInFlight(packID)
				ctx, cancel := context.WithTimeout(baseCtx, 3*time.Minute)
				defer cancel()
				_, _ = f.fetchWholePack(ctx, packID, remoteID, blobs, putKind, 0, "")
			}) {
				f.releasePackInFlight(packID)
				return
			}
			continue
		}

		// Case B1: Mixed-pack or oversized-pack small-chunk file (FastCDC) -> prefetch THIS file's
		// contiguous extent run inside the pack in 1 Range GET without pulling unrelated neighbors.
		if b.RawLen <= fileRunMaxBlobRawBytes {
			remBudget := min(int64(fileRunMaxWindowBytes), budget-plannedBytes)
			if remBudget >= b.RawLen {
				f.runPlanMu.Lock()
				if f.isFileRunBlobInFlight(b.Hash) || f.cache.HasBlob(b.Hash) { // since a moment ago
					f.runPlanMu.Unlock()
					plannedBytes += b.RawLen
					continue
				}
				run, minOff, maxOff, runRaw := f.collectFilePackRun(exts, i, 0, fileRunMaxWindowBytes)
				if runRaw < scatteredRunBytes && len(run) < len(exts)-i {
					f.runPlanMu.Unlock()
					plannedBytes += runRaw
					for i+1 < len(exts) && slices.ContainsFunc(run, func(r meta.Blob) bool { return r.Hash == exts[i+1].Blob.Hash }) {
						i++
					}
					if scattered = append(scattered, run...); len(scattered) >= maxScatteredAhead {
						return
					}
					continue
				}
				if runRaw > remBudget {
					if remBudget < min(scatteredRunBytes, budget/8) {
						f.runPlanMu.Unlock()
						return // later, when the reader has come closer and it takes one request
					}
					run, minOff, maxOff, runRaw = f.collectFilePackRun(exts, i, 0, remBudget)
				}
				if len(run) >= 2 {
					// From here on, readers wait for the run instead of fetching parts of it themselves.
					release := f.registerFileRunBlobs(run)
					f.runPlanMu.Unlock()
					plannedBytes += runRaw
					launched++
					packID, remoteID, lo, hi := b.PackID, b.RemoteID, minOff, maxOff
					if !f.launchPrefetch(func(baseCtx context.Context) {
						defer release()
						ctx, cancel := context.WithTimeout(baseCtx, 2*time.Minute)
						defer cancel()
						_, _ = f.fetchFilePackRun(ctx, packID, remoteID, run, lo, hi, putKind)
					}) {
						release()
						return
					}
					i += len(run) - 1
					continue
				}
				f.runPlanMu.Unlock()
			}
		}

		// Case B2: Pack is bigger than DRAM lookahead budget (e.g. 16 MiB pack on 4 MiB RAM) or single-blob pack ->
		// prefetch ONLY individual upcoming chunk(s) that fit in budget (never evicting active chunk!).
		if b.RawLen <= budget && plannedBytes+b.RawLen <= budget {
			key := "blob:" + b.Hash
			if seen[key] || f.isPackInFlight(key) {
				plannedBytes += b.RawLen
				continue
			}
			seen[key] = true
			if !f.tryClaimPackInFlight(key) {
				continue
			}
			plannedBytes += b.RawLen
			launched++
			blob, k := b, key
			putKind := cache.KindSeqStream
			if extentsEndSize(exts) <= f.fileRunCacheMaxBytes() {
				putKind = cache.KindNormal
			}
			release := f.registerFileRunBlobs([]meta.Blob{blob}) // or the next plan makes it part of a run
			if !f.launchPrefetch(func(baseCtx context.Context) {
				defer release()
				if !f.beginPrefetch(k) {
					return
				}
				defer f.releasePackInFlight(k)
				ctx, cancel := context.WithTimeout(baseCtx, 2*time.Minute)
				defer cancel()
				_, _ = f.fetchFullBlob(ctx, blob, putKind)
			}) {
				release()
				f.releasePackInFlight(k)
				return
			}
		} else {
			// Even a single chunk exceeds half the DRAM ring (e.g. 4 MiB chunk in 4 MiB RAM):
			// skip async lookahead entirely so we don't evict the currently-reading chunk mid-read!
			return
		}
	}
}

// packBucketFor deterministically partitions a pack's blobs (sorted by PackOffset) from index 0
// into fixed, non-overlapping DRAM-sized buckets and returns the bucket containing target.
// Because bucket boundaries depend ONLY on pack layout and windowCap, ANY number of concurrent cold
// readers hitting blobs in the same region compute the EXACT SAME (minOff, maxEnd) and coalesce into 1 GET!
func packBucketFor(blobs []meta.Blob, target meta.Blob, windowCap int64) (winBlobs []meta.Blob, minOff, maxEnd, winRaw int64) {
	sorted := make([]meta.Blob, len(blobs))
	copy(sorted, blobs)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].PackOffset != sorted[j].PackOffset {
			return sorted[i].PackOffset < sorted[j].PackOffset
		}
		return sorted[i].Hash < sorted[j].Hash
	})

	maxSpan := max(windowCap*2, int64(4<<20))
	for i := 0; i < len(sorted); {
		var bBlobs []meta.Blob
		var bRaw int64
		bSeen := make(map[string]struct{})
		bMin := sorted[i].PackOffset
		bMax := sorted[i].PackOffset + sorted[i].EncLen
		containsTarget := false
		for i < len(sorted) {
			b := sorted[i]
			if _, dup := bSeen[b.Hash]; dup {
				if b.Hash == target.Hash {
					containsTarget = true
				}
				i++
				continue
			}
			if len(bBlobs) > 0 && (bRaw+b.RawLen > windowCap || (b.PackOffset+b.EncLen)-bMin > maxSpan) {
				break
			}
			bSeen[b.Hash] = struct{}{}
			bBlobs = append(bBlobs, b)
			bRaw += b.RawLen
			if end := b.PackOffset + b.EncLen; end > bMax {
				bMax = end
			}
			if b.Hash == target.Hash && (target.PackOffset == 0 || b.PackOffset == target.PackOffset) {
				containsTarget = true
			}
			i++
		}
		if containsTarget {
			return bBlobs, bMin, bMax, bRaw
		}
	}
	return nil, 0, 0, 0
}

func (f *FS) shouldFetchWholePack(packID string, blobs []meta.Blob, target meta.Blob) bool {
	if len(blobs) <= 1 {
		return false
	}
	// Count unique total & currently uncached blobs and their raw bytes.
	var missingBlobs int
	var missingBytes int64
	var totalRaw int64
	seen := make(map[string]struct{}, len(blobs))
	for _, b := range blobs {
		if _, dup := seen[b.Hash]; dup {
			continue
		}
		seen[b.Hash] = struct{}{}
		totalRaw += b.RawLen
		if !f.cache.HasBlob(b.Hash) {
			missingBlobs++
			missingBytes += b.RawLen
		}
	}
	// If only 0-1 blobs are missing, a single-blob range GET is strictly cheaper than a pack/window GET.
	if missingBlobs <= 1 {
		return false
	}

	ramCap := f.cache.RAMCap()
	isOversized := ramCap > 0 && totalRaw > ramCap
	var targetBucketMin, targetBucketRaw int64
	if isOversized {
		windowCap := max((ramCap*3)/4, int64(256*1024))
		winBlobs, bMin, _, bRaw := packBucketFor(blobs, target, windowCap)
		if len(winBlobs) <= 1 {
			return false
		}
		targetBucketMin = bMin
		targetBucketRaw = bRaw
	}

	now := time.Now()
	curEvicted := f.cache.EvictedBytes()
	f.hitMu.Lock()
	defer f.hitMu.Unlock()
	rec, ok := f.packHits[packID]
	if !ok || now.Sub(rec.lastHit) > f.cfg.PackHitWindow {
		if !ok {
			f.prunePackHitsLocked(now)
		}
		f.packHits[packID] = &packHitRecord{lastHit: now, hits: 1}
		return false
	}
	if isOversized && rec.windowed {
		rec.lastHit = now
		// For oversized packs, check per-bucket fetch/eviction status:
		//  - Never-fetched bucket -> fetch immediately (1 Range GET for the whole bucket!).
		//  - Already-fetched bucket -> if not yet evicted, skip; if evicted, require 2 new misses
		//    before re-fetching the entire bucket (mirrors whole-pack anti-thrashing so 1 stray late
		//    reader fetches 100 KiB instead of re-downloading a 3 MiB bucket!).
		if rec.bucketEvict != nil {
			if prevEv, fetchedBefore := rec.bucketEvict[targetBucketMin]; fetchedBefore {
				evictThresh := max((targetBucketRaw*3)/4, int64(1))
				if curEvicted-prevEv < evictThresh {
					return false
				}
				if rec.bucketPostMiss == nil {
					rec.bucketPostMiss = make(map[int64]int)
				}
				rec.bucketPostMiss[targetBucketMin]++
				if rec.bucketPostMiss[targetBucketMin] < 2 {
					return false
				}
				delete(rec.bucketPostMiss, targetBucketMin)
				delete(rec.bucketEvict, targetBucketMin)
			}
		}
		return true
	}
	if rec.fetched {
		// Pigeonhole eviction check: if the pack was fetched earlier and DRAM/SSD subsequently evicted
		// enough bytes to explain the missing blobs (e.g. a movie stream flushed unread KindPrefetch
		// neighbors from DRAM), re-enable whole-pack prefetch so batch reads still finish in 1 GET!
		evictThreshold := (missingBytes * 3) / 4
		if evictThreshold < 1 {
			evictThreshold = 1
		}
		if curEvicted-rec.fetchedEvictBytes >= evictThreshold {
			f.packHits[packID] = &packHitRecord{lastHit: now, hits: 1}
		}
		return false
	}
	rec.lastHit = now
	rec.hits++
	// 2nd cold read (serial or concurrent) within window -> fetch pack (or DRAM-sized bucket)!
	return rec.hits >= 2
}

func (f *FS) prunePackHitsLocked(now time.Time) {
	if len(f.packHits) < maxPackHitEntries {
		return
	}
	for k, v := range f.packHits {
		if now.Sub(v.lastHit) > f.cfg.PackHitWindow {
			delete(f.packHits, k)
		}
	}
	if len(f.packHits) >= maxPackHitEntries {
		evict := maxPackHitEntries / 4
		for k := range f.packHits {
			delete(f.packHits, k)
			evict--
			if evict <= 0 {
				break
			}
		}
	}
}

func (f *FS) ensureDirLocalityLocked(parentIno int64) *dirLocalityState {
	if st, ok := f.dirLocality[parentIno]; ok {
		return st
	}
	if len(f.dirLocality) >= maxDirLocalityEntries {
		evict := maxDirLocalityEntries / 4
		for k := range f.dirLocality {
			delete(f.dirLocality, k)
			evict--
			if evict <= 0 {
				break
			}
		}
	}
	st := &dirLocalityState{}
	f.dirLocality[parentIno] = st
	return st
}

func (f *FS) recordDirColdMiss(parentIno int64, packID string) {
	if parentIno <= 0 {
		return
	}
	f.dirLocMu.Lock()
	st := f.ensureDirLocalityLocked(parentIno)
	st.coldMissesSincePrefetch++
	if st.lastMissPackID == packID {
		st.samePackStreak++
	} else {
		st.lastMissPackID = packID
		st.samePackStreak = 1
	}
	f.dirLocMu.Unlock()
}

func (f *FS) recordPrefetchHit(blobHash string) {
	if !f.hasPrefetched.Load() {
		return
	}
	f.dirLocMu.Lock()
	if parentIno, ok := f.prefetchedByDir[blobHash]; ok {
		delete(f.prefetchedByDir, blobHash)
		if len(f.prefetchedByDir) == 0 {
			f.hasPrefetched.Store(false)
		}
		if st, exists := f.dirLocality[parentIno]; exists {
			st.usedBlobs++
		}
	}
	f.dirLocMu.Unlock()
}

func (f *FS) recordDirPackPrefetched(parentIno int64, fetched map[string][]byte, triggerHash string) {
	if parentIno <= 0 || len(fetched) <= 1 {
		return
	}
	f.dirLocMu.Lock()
	defer f.dirLocMu.Unlock()
	st := f.ensureDirLocalityLocked(parentIno)
	if len(f.prefetchedByDir)+len(fetched) > maxTrackedPrefetchBlobs {
		clear(f.prefetchedByDir)
	}
	neighbors := 0
	for h := range fetched {
		if h == triggerHash {
			continue
		}
		f.prefetchedByDir[h] = parentIno
		neighbors++
	}
	if neighbors > 0 {
		st.completedPacks++
		st.prefetchedBlobs += neighbors
		st.coldMissesSincePrefetch = 0
		f.hasPrefetched.Store(true)
	}
}

// allowDirWholePackPrefetch evaluates per-directory prefetch usefulness and suppresses
// whole-pack prefetching for low-locality directories (e.g. random-hash blob stores where
// < 5% of prefetched neighbors are read), while periodically re-probing and immediately
// re-enabling on sequential pack streaks (e.g. gallery browse or tar scan).
func (f *FS) allowDirWholePackPrefetch(parentIno int64) bool {
	if parentIno <= 0 {
		return true
	}
	f.dirLocMu.Lock()
	defer f.dirLocMu.Unlock()
	st, ok := f.dirLocality[parentIno]
	if !ok {
		return true
	}
	if st.randomMode {
		if st.samePackStreak >= dirLocalityStreakExit ||
			st.suppressed >= dirLocalityReprobeHits ||
			time.Since(st.randomModeAt) >= dirLocalityReprobeAge {
			st.randomMode = false
			st.completedPacks = 0
			st.prefetchedBlobs = 0
			st.usedBlobs = 0
			st.coldMissesSincePrefetch = 0
			st.suppressed = 0
			return true
		}
		st.suppressed++
		return false
	}
	if st.completedPacks >= 2 && st.prefetchedBlobs >= 16 && st.coldMissesSincePrefetch >= 1 {
		// Suppress whole-pack prefetch if neighbor hit ratio < 5% (used*20 < prefetched).
		if st.usedBlobs*20 < st.prefetchedBlobs {
			st.randomMode = true
			st.randomModeAt = time.Now()
			st.suppressed = 1
			return false
		}
		// Slide window on high-locality directories so future workload phase shifts still adapt.
		if st.prefetchedBlobs >= 4096 {
			st.prefetchedBlobs /= 2
			st.usedBlobs /= 2
		}
	}
	return true
}

// readCachedBlob fills dest, which must lie within the blob, from the cache. A power cut can leave cached
// files that are too short, because they are not flushed. Those are fetched again.
func (f *FS) readCachedBlob(hash string, off int64, dest []byte) bool {
	n, hit, err := f.cache.ReadBlob(hash, off, dest)
	return f.isWholeHit(hash, n, len(dest), hit, err)
}

func (f *FS) readCachedFrames(hash string, off int64, dest []byte) bool {
	n, hit, err := f.cache.ReadFrames(hash, off, dest)
	return f.isWholeHit(hash, n, len(dest), hit, err)
}

func (f *FS) isWholeHit(hash string, n, want int, hit bool, err error) bool {
	if !hit || err != nil && !errors.Is(err, io.EOF) {
		return false
	}
	if n < want {
		f.cache.EvictBlob(hash)
		return false
	}
	return true
}

func (f *FS) readFromBlob(ctx context.Context, ino int64, parentIno int64, exts []meta.ExtentWithBlob, extIdx int, b meta.Blob, offInBlob int64, dest []byte, isSmallFile bool, isSequential bool, frameAhead int64, isHeadTail bool) (int, error) {
	// 1. Full blob cache hit (DRAM ring or local SSD).
	if n := len(dest); f.readCachedBlob(b.Hash, offInBlob, dest) {
		f.Metrics.LocalHits.Add(1)
		if isSmallFile {
			f.recordPrefetchHit(b.Hash)
			f.aheadHit(b.Hash)
		}
		return n, nil
	}

	// 2. For small files inside multi-file packs: adaptive directory-pack (or aligned DRAM-bucket) prefetch!
	if isSmallFile && b.RawLen <= smallFileBytes {
		cached := func() bool { return f.readCachedBlob(b.Hash, offInBlob, dest) }
		onItsWay := f.waitFileRunBlob(ctx, b.Hash) && cached()
		planned := false
		if !onItsWay && ctx.Err() == nil {
			planned = f.aheadMiss(parentIno, b)
			onItsWay = f.waitFileRunBlob(ctx, b.Hash) && cached()
		}
		if onItsWay {
			f.aheadHit(b.Hash)
			return len(dest), nil
		}
		f.recordDirColdMiss(parentIno, b.PackID)
		pBlobs, err := f.getPackBlobs(b.PackID)
		if err == nil && !planned && f.shouldFetchWholePack(b.PackID, pBlobs, b) {
			if !f.allowDirWholePackPrefetch(parentIno) {
				f.Metrics.PrefetchSuppressed.Add(1)
			} else if fetched, perr := f.fetchPackPrefetch(ctx, parentIno, b.PackID, b.RemoteID, pBlobs, b); perr == nil {
				if n := len(dest); f.readCachedBlob(b.Hash, offInBlob, dest) {
					return n, nil
				}
				// Fallback if concurrent pack buckets evicted this blob from DRAM before ReadBlob ran:
				// serve directly from the decrypted bucket map (0 extra GETs) and admit to SSD cache!
				if raw, ok := fetched[b.Hash]; ok {
					_ = f.cache.PutBlobWithKind(b.Hash, raw, cache.KindNormal)
					if offInBlob >= int64(len(raw)) {
						return 0, io.EOF
					}
					return copy(dest, raw[offInBlob:]), nil
				}
			} else if ctx.Err() != nil {
				return 0, ctx.Err()
			}
		}
	}
	if isSmallFile && (b.RawLen <= smallFileBytes || b.RawLen <= wholeFileBytes && f.isHighRTT()) {
		// Isolated 1st cold read: fetch just this single blob (no read amplification).
		raw, err := f.fetchFullBlob(ctx, b, cache.KindNormal)
		if err != nil {
			return 0, err
		}
		if offInBlob >= int64(len(raw)) {
			return 0, io.EOF
		}
		return copy(dest, raw[offInBlob:]), nil
	}

	// 3. Framed-blob local cache hit check (always checked BEFORE network fetches so pinned
	//    Head/Tail frames in SSD Main or prefetched frames in RAM are never bypassed even if
	//    a prior sequential stream touched this offset).
	maxFrameRead := 1024 * 1024
	if b.Flags == crypto.FlagFramedRaw && len(dest) <= maxFrameRead {
		if n := len(dest); f.readCachedFrames(b.Hash, offInBlob, dest) {
			f.Metrics.LocalHits.Add(1)
			return n, nil
		}
		if !isSequential || isSmallFile {
			if isSequential {
				frameAhead = b.RawLen - offInBlob // the rest of the file, without what it has read already
			}
			kind := cache.KindNormal
			if isHeadTail {
				kind = cache.KindHeadTail
			}
			return f.fetchFrames(ctx, b, offInBlob, dest, frameAhead, kind)
		}
	}

	// 4. Sequential read on a multi-blob pack: fetch the whole pack in 1 HTTP GET ONLY if the pack
	//    fits in the DRAM Ring Buffer AND this file owns a majority of the pack!
	//    Otherwise fall through to exact file-scoped Range GETs (1.00x Read Amplification instead of
	//    self-evicting DRAM or downloading 40 MiB of unrelated files from a mixed pack!).
	if isSequential && !b.PartlyUsed {
		if pBlobs, err := f.getPackBlobs(b.PackID); err == nil && len(pBlobs) > 1 {
			if ramCap := f.cache.RAMCap(); ramCap > 0 && wholePackPays(exts, b.PackID, pBlobs, ramCap) {
				putKind := cache.KindSeqStream
				if extentsEndSize(exts) <= f.fileRunCacheMaxBytes() {
					putKind = cache.KindNormal
				}
				f.callOffPrefetch(b.PackID)
				if fetched, perr := f.fetchWholePack(ctx, b.PackID, b.RemoteID, pBlobs, putKind, 0, ""); perr == nil {
					if n := len(dest); f.readCachedBlob(b.Hash, offInBlob, dest) {
						return n, nil
					}
					if raw, ok := fetched[b.Hash]; ok {
						if offInBlob >= int64(len(raw)) {
							return 0, io.EOF
						}
						return copy(dest, raw[offInBlob:]), nil
					}
				} else if ctx.Err() != nil {
					return 0, ctx.Err()
				}
			}
		}
	}

	// Fallback: full-blob read.
	kind := cache.KindNormal
	if isSequential && extentsEndSize(exts) > f.fileRunCacheMaxBytes() {
		kind = cache.KindSeqStream
	}
	f.callOffPrefetch("blob:" + b.Hash)
	raw, err := f.fetchFullBlob(ctx, b, kind)
	if err != nil {
		return 0, err
	}
	// If macOS/Linux kernel readahead turned a head/tail read into a full-chunk fetch (> 1 MiB -> DRAM bypass),
	// still preserve the tiny 64 KiB Head/Tail metadata frame in SSD Main for instant Finder/player previews!
	if isHeadTail && len(raw) > 0 && b.Flags == crypto.FlagFramedRaw {
		if offInBlob < 128*1024 {
			end := min(crypto.FramePlainSize, len(raw))
			_ = f.cache.PutFramesWithKind(b.Hash, 0, raw[:end], cache.KindHeadTail)
		} else {
			lastFrame := uint64((len(raw) - 1) / crypto.FramePlainSize)
			start := int(lastFrame) * crypto.FramePlainSize
			_ = f.cache.PutFramesWithKind(b.Hash, lastFrame, raw[start:], cache.KindHeadTail)
		}
	}
	if offInBlob >= int64(len(raw)) {
		return 0, io.EOF
	}
	return copy(dest, raw[offInBlob:]), nil
}

// RecordOpenAccess informs the S3-GDSF cache that a clean/cloud small file was opened.
// This closes the FUSE kernel-page-cache blind spot where repeated hot opens never reach Read().
func (f *FS) RecordOpenAccess(ino int64) {
	if isSnapIno(ino) || isBackupIno(ino) {
		return
	}
	f.extMu.RLock()
	ent, ok := f.extCache[ino]
	f.extMu.RUnlock()
	if !ok || len(ent.exts) != 1 {
		return
	}
	f.cache.TouchBlob(ent.exts[0].Blob.Hash)
}

func (f *FS) fetchFrames(ctx context.Context, b meta.Blob, offInBlob int64, dest []byte, frameAhead int64, kind cache.PutKind) (int, error) {
	if offInBlob >= b.RawLen || len(dest) == 0 {
		return 0, io.EOF
	}
	want := int64(len(dest))
	if rem := b.RawLen - offInBlob; want > rem {
		want = rem
	}
	fetchLen := want
	if frameAhead > fetchLen {
		fetchLen = frameAhead
	}
	if rem := b.RawLen - offInBlob; fetchLen > rem {
		fetchLen = rem
	}
	return f.fetchFramesAt(ctx, b, offInBlob, fetchLen, offInBlob, dest[:want], kind)
}

func (f *FS) fetchFramesAt(ctx context.Context, b meta.Blob, fetchOff, fetchLen, readOff int64, dest []byte, kind cache.PutKind) (int, error) {
	reqLen := int64(len(dest))
	if rem := b.RawLen - readOff; reqLen > rem {
		reqLen = rem
	}
	needSF := uint64(readOff / crypto.FramePlainSize)
	needEF := uint64((readOff+reqLen-1)/crypto.FramePlainSize) + 1

	sf, fps, coff, clen, err := crypto.FrameCipherRange(b.RawLen, fetchOff, fetchLen)
	if err != nil {
		return 0, err
	}
	ef := uint64((fetchOff+fetchLen-1)/crypto.FramePlainSize) + 1

	for {
		f.frameFetchMu.Lock()
		// Re-check cache under lock so we never miss a fetch that just completed.
		if n := int(reqLen); f.readCachedFrames(b.Hash, readOff, dest[:n]) {
			f.frameFetchMu.Unlock()
			f.Metrics.LocalHits.Add(1)
			return n, nil
		}
		// Coalesce with any overlapping in-flight Range GET on this blob that already covers
		// our required frames [needSF, needEF) — eliminates duplicate concurrent fetches without
		// forcing speculative over-fetching.
		var peer *activeFrameFetch
		for _, act := range f.frameInFlight[b.Hash] {
			if act.startFrame <= needSF && act.endFrame >= needEF {
				peer = act
				break
			}
		}
		if peer != nil {
			f.frameFetchMu.Unlock()
			select {
			case <-peer.done:
				if peer.err == nil && len(peer.plain) > 0 {
					sliceStart := int(readOff - peer.fps)
					if sliceStart >= 0 && sliceStart < len(peer.plain) {
						f.Metrics.LocalHits.Add(1)
						return copy(dest, peer.plain[sliceStart:]), nil
					}
				}
				if n := int(reqLen); f.readCachedFrames(b.Hash, readOff, dest[:n]) {
					f.Metrics.LocalHits.Add(1)
					return n, nil
				}
				continue
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
		act := &activeFrameFetch{startFrame: sf, endFrame: ef, fps: fps, done: make(chan struct{})}
		f.frameInFlight[b.Hash] = append(f.frameInFlight[b.Hash], act)
		f.frameFetchMu.Unlock()

		plain, ferr := f.execFrameFetch(ctx, b, sf, needEF, coff, clen, kind, act)
		if ferr != nil {
			return 0, ferr
		}
		sliceStart := int(readOff - fps)
		if sliceStart < 0 || sliceStart >= len(plain) {
			return 0, io.EOF
		}
		return copy(dest, plain[sliceStart:]), nil
	}
}

func (f *FS) execFrameFetch(ctx context.Context, b meta.Blob, sf, needEF uint64, coff, clen int64, kind cache.PutKind, act *activeFrameFetch) (plain []byte, err error) {
	defer func() {
		act.plain = plain
		act.err = err
		f.frameFetchMu.Lock()
		list := f.frameInFlight[b.Hash]
		for i, item := range list {
			if item == act {
				list[i] = list[len(list)-1]
				list = list[:len(list)-1]
				break
			}
		}
		if len(list) == 0 {
			delete(f.frameInFlight, b.Hash)
		} else {
			f.frameInFlight[b.Hash] = list
		}
		close(act.done)
		f.frameFetchMu.Unlock()
	}()

	t0 := time.Now()
	enc, err := f.backend.GetRange(ctx, b.RemoteID, b.PackOffset+coff, clen)
	if err != nil {
		return nil, err
	}
	f.recordGet(time.Since(t0), clen)
	h, err := crypto.ParseHashHex(b.Hash)
	if err != nil {
		return nil, err
	}
	plain, err = crypto.DecryptFrames(f.masterKey, h, sf, enc)
	if err != nil {
		return nil, err
	}
	f.Metrics.FrameFetches.Add(1)
	// Admit strictly requested frames with the caller's tier (e.g. KindHeadTail / KindNormal),
	// and keep speculative forward read-ahead suffix frames in DRAM-only KindPrefetch so
	// read-ahead never inflates SSD write amplification or evicts hot SSD Main items.
	reqFrames := 0
	if needEF > sf {
		reqFrames = int(needEF - sf)
	}
	reqBytes := min(len(plain), reqFrames*crypto.FramePlainSize)
	if reqBytes > 0 {
		_ = f.cache.PutFramesWithKind(b.Hash, sf, plain[:reqBytes], kind)
	}
	if reqBytes < len(plain) {
		_ = f.cache.PutFramesWithKind(b.Hash, sf+uint64(reqFrames), plain[reqBytes:], cache.KindPrefetch)
	}
	return plain, nil
}

// maxMoves is how many times in a row a gc can move a blob that somebody reads. Each time takes an upload.
const maxMoves = 8

// movedBlob returns where a blob is now if a gc has moved it to another pack.
func (f *FS) movedBlob(b meta.Blob) (meta.Blob, bool) {
	fresh, err := f.meta.GetBlob(b.Hash)
	if err != nil || fresh.RemoteID == b.RemoteID {
		return b, false
	}
	return *fresh, true
}

// fetchFullBlob downloads a blob, from where it is by then.
func (f *FS) fetchFullBlob(ctx context.Context, b meta.Blob, kind cache.PutKind) ([]byte, error) {
	raw, err := f.fetchFullBlobAt(ctx, b, kind)
	for try := 0; err != nil && ctx.Err() == nil && try < maxMoves; try++ {
		moved := false
		if b, moved = f.movedBlob(b); !moved {
			break
		}
		raw, err = f.fetchFullBlobAt(ctx, b, kind)
	}
	return raw, err
}

func (f *FS) fetchFullBlobAt(ctx context.Context, b meta.Blob, kind cache.PutKind) ([]byte, error) {
	// Re-check local cache before singleflight.
	if b.RawLen > 0 {
		buf := make([]byte, b.RawLen)
		if f.readCachedBlob(b.Hash, 0, buf) {
			return buf, nil
		}
	}
	val, err := f.sf.Do(ctx, "blob:"+b.RemoteID+":"+b.Hash, func(callCtx context.Context) (any, error) {
		t0 := time.Now()
		enc, err := f.backend.GetRange(callCtx, b.RemoteID, b.PackOffset, b.EncLen)
		if err != nil {
			return nil, err
		}
		f.recordGet(time.Since(t0), b.EncLen)
		h, err := crypto.ParseHashHex(b.Hash)
		if err != nil {
			return nil, err
		}
		raw, err := crypto.DecryptBlob(f.masterKey, h, enc, b.RawLen, b.Flags)
		if err != nil {
			return nil, err
		}
		f.Metrics.BlobFetches.Add(1)
		_ = f.cache.PutBlobWithKind(b.Hash, raw, putKindOf(b, kind))
		return raw, nil
	})
	if err != nil {
		return nil, err
	}
	return val.([]byte), nil
}

// fetchPackPrefetch fetches either the whole pack (when the pack fits inside DRAM) or the fixed,
// grid-aligned DRAM-sized bucket containing target (when an oversized pack exceeds ramCap, e.g. 16 MiB
// pack on a 4 MiB RAM ring). Returning the decrypted blob map directly prevents post-prefetch DRAM
// eviction races when multiple concurrent buckets finish simultaneously.
func (f *FS) fetchPackPrefetch(ctx context.Context, parentIno int64, packID, remoteID string, blobs []meta.Blob, target meta.Blob) (map[string][]byte, error) {
	ramCap := f.cache.RAMCap()
	totalRaw := packRawBytes(blobs)
	if ramCap <= 0 || totalRaw <= ramCap {
		return f.fetchWholePack(ctx, packID, remoteID, blobs, cache.KindPrefetch, parentIno, target.Hash)
	}

	windowCap := max((ramCap*3)/4, int64(256*1024))
	winBlobs, bMin, bMax, _ := packBucketFor(blobs, target, windowCap)
	if len(winBlobs) <= 1 {
		raw, err := f.fetchFullBlob(ctx, target, cache.KindNormal)
		if err != nil {
			return nil, err
		}
		return map[string][]byte{target.Hash: raw}, nil
	}

	sfKey := fmt.Sprintf("packwin:%s:%d:%d", packID, bMin, bMax)
	val, err := f.sf.Do(ctx, sfKey, func(callCtx context.Context) (any, error) {
		select {
		case f.packFetchSem <- struct{}{}:
			defer func() { <-f.packFetchSem }()
		case <-callCtx.Done():
			return nil, callCtx.Err()
		}

		missing := make([]meta.Blob, 0, len(winBlobs))
		var fetchMin, fetchMax int64
		for _, b := range winBlobs {
			if !f.cache.HasBlobOrRefreshDRAM(b.Hash) {
				if len(missing) == 0 || b.PackOffset < fetchMin {
					fetchMin = b.PackOffset
				}
				if end := b.PackOffset + b.EncLen; end > fetchMax {
					fetchMax = end
				}
				missing = append(missing, b)
			}
		}
		if len(missing) == 0 {
			return map[string][]byte(nil), nil
		}

		data, err := f.getRange(callCtx, remoteID, fetchMin, fetchMax-fetchMin)
		if err != nil {
			return nil, err
		}
		f.Metrics.WholePackFetches.Add(1)

		workers := min(runtime.NumCPU(), len(missing))
		if workers < 1 {
			workers = 1
		}
		ch := make(chan meta.Blob, len(missing))
		for _, b := range missing {
			ch <- b
		}
		close(ch)
		var outMu sync.Mutex
		out := make(map[string][]byte, len(missing))
		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for b := range ch {
					relOff := b.PackOffset - fetchMin
					if relOff < 0 || relOff+b.EncLen > int64(len(data)) {
						continue
					}
					h, err := crypto.ParseHashHex(b.Hash)
					if err != nil {
						continue
					}
					raw, err := crypto.DecryptBlob(f.masterKey, h, data[relOff:relOff+b.EncLen], b.RawLen, b.Flags)
					if err != nil {
						continue
					}
					_ = f.cache.PutBlobWithKind(b.Hash, raw, cache.KindPrefetch)
					outMu.Lock()
					out[b.Hash] = raw
					outMu.Unlock()
				}
			}()
		}
		wg.Wait()

		evBytes := f.cache.EvictedBytes()
		now := time.Now()
		f.hitMu.Lock()
		rec, ok := f.packHits[packID]
		if !ok {
			f.prunePackHitsLocked(now)
			rec = &packHitRecord{hits: 2}
			f.packHits[packID] = rec
		}
		rec.lastHit = now
		if rec.hits < 2 {
			rec.hits = 2
		}
		rec.fetched = false
		rec.windowed = true
		if rec.bucketEvict == nil {
			rec.bucketEvict = make(map[int64]int64)
		}
		rec.bucketEvict[bMin] = evBytes
		f.hitMu.Unlock()
		f.recordDirPackPrefetched(parentIno, out, target.Hash)
		return out, nil
	})
	if err != nil {
		return nil, err
	}
	if val == nil {
		return nil, nil
	}
	return val.(map[string][]byte), nil
}

func (f *FS) fetchWholePack(ctx context.Context, packID, remoteID string, blobs []meta.Blob, kind cache.PutKind, parentIno int64, triggerHash string) (map[string][]byte, error) {
	val, err := f.sf.Do(ctx, "pack:"+packID, func(callCtx context.Context) (any, error) {
		select {
		case f.packFetchSem <- struct{}{}:
			defer func() { <-f.packFetchSem }()
		case <-callCtx.Done():
			return nil, callCtx.Err()
		}
		// Pre-filter already-cached blobs AND promote surviving DRAM siblings to MRU front BEFORE
		// inserting newly unpacked blobs, so unpacking missing blobs cannot evict surviving siblings.
		missing := make([]meta.Blob, 0, len(blobs))
		seen := make(map[string]struct{}, len(blobs))
		for _, b := range blobs {
			if _, dup := seen[b.Hash]; dup {
				continue
			}
			seen[b.Hash] = struct{}{}
			if !f.cache.HasBlobOrRefreshDRAM(b.Hash) {
				missing = append(missing, b)
			}
		}
		if len(missing) == 0 {
			return map[string][]byte(nil), nil
		}

		// Not what is in the cache already, nor what follows the last blob that is still in use.
		start, end := missing[0].PackOffset, int64(0)
		for _, b := range missing {
			start = min(start, b.PackOffset)
			end = max(end, b.PackOffset+b.EncLen)
		}
		data, err := f.getRange(callCtx, remoteID, start, end-start)
		if err != nil {
			return nil, err
		}
		f.Metrics.WholePackFetches.Add(1)

		// Decrypt & cache missing blobs in this pack in parallel across CPU cores.
		workers := min(runtime.NumCPU(), len(missing))
		if workers < 1 {
			workers = 1
		}
		ch := make(chan meta.Blob, len(missing))
		for _, b := range missing {
			ch <- b
		}
		close(ch)

		var outMu sync.Mutex
		out := make(map[string][]byte, len(missing))
		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for b := range ch {
					off := b.PackOffset - start
					if off+b.EncLen > int64(len(data)) {
						continue
					}
					h, err := crypto.ParseHashHex(b.Hash)
					if err != nil {
						continue
					}
					raw, err := crypto.DecryptBlob(f.masterKey, h, data[off:off+b.EncLen], b.RawLen, b.Flags)
					if err != nil {
						continue
					}
					outMu.Lock()
					out[b.Hash] = raw
					outMu.Unlock()
				}
			}()
		}
		wg.Wait()

		// Insert decrypted blobs AFTER all workers finish (reverse order, triggerHash last) so
		// forward sequential readers never race ahead of mid-decryption neighbors and the trigger
		// blob lands at the MRU front of DRAM.
		for i := len(missing) - 1; i >= 0; i-- {
			b := missing[i]
			if triggerHash != "" && b.Hash == triggerHash {
				continue
			}
			if raw, ok := out[b.Hash]; ok {
				_ = f.cache.PutBlobWithKind(b.Hash, raw, putKindOf(b, kind))
			}
		}
		if triggerHash != "" {
			if raw, ok := out[triggerHash]; ok {
				_ = f.cache.PutBlobWithKind(triggerHash, raw, kind)
			}
		}

		if kind != cache.KindSeqStream {
			evBytes := f.cache.EvictedBytes()
			now := time.Now()
			f.hitMu.Lock()
			if rec, ok := f.packHits[packID]; ok {
				rec.fetched = true
				rec.fetchedEvictBytes = evBytes
			} else {
				f.prunePackHitsLocked(now)
				f.packHits[packID] = &packHitRecord{
					lastHit:           now,
					hits:              2,
					fetched:           true,
					fetchedEvictBytes: evBytes,
				}
			}
			f.hitMu.Unlock()
		}
		if kind == cache.KindPrefetch && parentIno > 0 {
			f.recordDirPackPrefetched(parentIno, out, triggerHash)
		}
		return out, nil
	})
	if err != nil {
		return nil, err
	}
	if val == nil {
		return nil, nil
	}
	return val.(map[string][]byte), nil
}

// materializeLocked ensures a non-dirty file has a mutable staging copy before write/truncate.
// If the inode is currently StateLocalDirty, it atomically bumps dirty_gen first so no in-flight
// CommitPack can commit an older snapshot and delete the staging file while we open/mutate it.
func (f *FS) materializeLocked(ctx context.Context, node *meta.Inode) (string, error) {
	if node.State == meta.StateLocalDirty {
		bumped, err := f.meta.BumpDirtyGenIfDirty(node.Ino)
		if err != nil {
			return "", err
		}
		if !bumped {
			// An in-flight CommitPack just committed this inode -> re-read fresh clean/cloud state!
			fresh, err := f.meta.GetInode(node.Ino)
			if err != nil {
				return "", err
			}
			node = fresh
		}
	}

	stg := f.cache.StagingFilePath(node.Ino, node.LocalPath)
	if err := os.MkdirAll(filepath.Dir(stg), 0o700); err != nil {
		return "", err
	}
	if node.State == meta.StateLocalDirty || node.State == meta.StateLocalOnly {
		// Ensure file exists on disk (and clear Windows FILE_ATTRIBUTE_READONLY on offloaded files like .git/objects).
		if st, err := os.Stat(stg); err != nil {
			sf, err := cache.OpenStaged(stg, os.O_CREATE|os.O_RDWR)
			if err != nil {
				return "", err
			}
			_ = sf.Close()
		} else if runtime.GOOS == "windows" && st.Mode()&0o200 == 0 {
			_ = os.Chmod(stg, 0o600)
		}
		return stg, nil
	}

	// Copy-on-Write: reconstruct full file into staging/<ino>.
	exts, err := f.getExtents(node.Ino)
	if err != nil {
		return "", err
	}
	if _, full := f.cache.StagingSpace(node.Size); full {
		f.packer.TriggerUrgent()
		return "", f.errDiskFull()
	}
	tmp := stg + ".cow"
	sf, err := os.OpenFile(tmp, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return "", err
	}
	cowKind := cache.KindNormal
	if len(exts) > 1 {
		cowKind = cache.KindSeqStream
	}
	parts := make(map[string][]meta.ExtentWithBlob, len(exts)) // so that every blob is fetched once
	blobs := make([]meta.Blob, 0, len(exts))
	for _, ex := range exts {
		if parts[ex.Blob.Hash] == nil {
			blobs = append(blobs, ex.Blob)
		}
		parts[ex.Blob.Hash] = append(parts[ex.Blob.Hash], ex)
	}
	put := func(b meta.Blob, raw []byte) error {
		for _, ex := range parts[b.Hash] {
			if ex.BlobOffset+ex.Length > int64(len(raw)) {
				return fmt.Errorf("blob %s has only %d bytes", b.Hash, len(raw))
			}
			if _, err := sf.WriteAt(raw[ex.BlobOffset:ex.BlobOffset+ex.Length], ex.FileOffset); err != nil {
				return err
			}
		}
		return nil
	}
	var there sync.Map // hashes of what the file has already
	err = f.fetchParts(ctx, blobs, func(b meta.Blob, raw []byte) error {
		there.Store(b.Hash, nil)
		return put(b, raw)
	})
	for _, b := range blobs {
		if _, ok := there.Load(b.Hash); ok || err != nil {
			continue
		}
		var raw []byte
		if raw, err = f.fetchFullBlob(ctx, b, cowKind); err == nil {
			err = put(b, raw)
		}
	}
	if err != nil {
		_ = sf.Close()
		_ = os.Remove(tmp)
		return "", err
	}
	if err := sf.Truncate(node.Size); err != nil {
		_ = sf.Close()
		_ = os.Remove(tmp)
		return "", err
	}
	if err := sf.Close(); err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	if err := os.Rename(tmp, stg); err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	f.cache.AddStagingBytes(node.Size)
	// With the next commit, this copy takes the place of content that is safe in the cloud. Not before
	// the rename, because btrfs would not flush the new name.
	if err := durable.WriteOut(stg); err != nil {
		return "", err
	}
	if _, err := f.meta.MarkDirty(node.Ino, node.Size, 0, ""); err != nil {
		if errors.Is(err, meta.ErrNotFound) || errors.Is(err, sql.ErrNoRows) {
			f.unstage(node.Ino, -1, stg)
		}
		return "", err
	}
	f.invalidateExtents([]int64{node.Ino})
	return stg, nil
}

// WriteAt writes data to ino at off (always on local SSD staging, marked dirty).
func (f *FS) signalStagingFreed() {
	f.lastFreed.Store(time.Now().UnixNano())
	f.stagingMu.Lock()
	close(f.stagingFreed)
	f.stagingFreed = make(chan struct{})
	f.stagingMu.Unlock()
}

func (f *FS) stagingFreedChan() chan struct{} {
	f.stagingMu.Lock()
	ch := f.stagingFreed
	f.stagingMu.Unlock()
	return ch
}

func (f *FS) openWriterCount() int {
	f.writersMu.Lock()
	n := len(f.writers) + len(f.openingWrites)
	f.writersMu.Unlock()
	return n
}

func (f *FS) skippedUploadCount() int {
	f.jobsMu.Lock()
	n := len(f.canceledInos)
	f.jobsMu.Unlock()
	return n
}

// hasDrainableDirtyFiles reports whether SQLite has at least one closed, non-skipped dirty file
// that Packer can actually upload to reclaim staging space. Filtering out currently-open writers
// prevents a self-deadlock where a single open writer waits forever for itself to upload!
func (f *FS) hasDrainableDirtyFiles() bool {
	limit := f.openWriterCount() + f.skippedUploadCount() + 16
	if limit < 64 {
		limit = 64
	}
	if limit > 16384 {
		limit = 16384
	}
	ready, err := f.meta.ListDirtyReady(math.MaxInt64, limit)
	if err != nil || len(ready) == 0 {
		return false
	}
	for _, df := range ready {
		if f.isOpenForWrite(df.Inode.Ino) || f.isUploadHeld(df.Inode) {
			continue
		}
		return true
	}
	return false
}

// drainPatience is how long writers wait on a disk that is nearly full while nothing becomes free. A pack
// can take minutes on a slow connection.
var drainPatience = 10 * time.Minute

// errDiskFull says that a file cannot be staged.
func (f *FS) errDiskFull() error {
	return fmt.Errorf("the disk of %s is full: %w", f.cache.StagingDir(), syscall.ENOSPC)
}

// applyStagingBackpressure smoothly throttles writes when dirty staging approaches or exceeds
// the configured stagingMaxBytes quota (or host low-disk floor). It NEVER deadlocks on a single
// giant open file or open writers under low-disk because it only waits when genuinely closed,
// uploadable dirty files or active uploads can drain space.
func (f *FS) applyStagingBackpressure(ctx context.Context, incoming int64) error {
	limit := f.cache.StagingMaxBytes()
	cur := f.cache.StagingBytes()
	lowDisk, full := f.cache.StagingSpace(incoming)
	if !f.started.Load() {
		if full {
			return f.errDiskFull()
		}
		return nil
	}
	if !lowDisk {
		f.lowSince.Store(0)
	}
	if (limit <= 0 || cur+incoming < limit/2) && !lowDisk {
		return nil
	}
	// High watermark crossed: wake packer immediately ignoring quiescence if drainable files exist!
	if cur > 0 || f.hasDrainableDirtyFiles() {
		f.packer.TriggerUrgent()
	}
	if (limit <= 0 || cur+incoming < limit) && !lowDisk {
		return nil
	}

	// Hard cap crossed: verify exact on-disk staging usage and wait smoothly while closed files drain.
	cur = f.cache.SyncStagingBytes()
	if lowDisk {
		f.lowSince.CompareAndSwap(0, time.Now().UnixNano())
	}
	for {
		over := limit > 0 && cur+incoming >= limit
		if lowDisk, full = f.cache.StagingSpace(incoming); !over && !lowDisk {
			return nil
		}
		leaving := f.unstagingSince()
		stalled := !over && time.Since(time.Unix(0, max(f.lowSince.Load(), f.lastFreed.Load(), leaving))) > drainPatience
		if stalled || !f.hasDrainableDirtyFiles() && f.packer.ActiveUploads() == 0 && leaving == 0 {
			// Only currently-open writer(s) occupy staging -> never deadlock!
			if full {
				return f.errDiskFull()
			}
			return nil
		}
		f.packer.TriggerUrgent()
		ch := f.stagingFreedChan()
		select {
		case <-ch:
		case <-time.After(100 * time.Millisecond):
		case <-ctx.Done():
			return ctx.Err()
		}
		if !f.started.Load() {
			return nil
		}
		cur = f.cache.SyncStagingBytes()
	}
}

func (f *FS) WriteAt(ctx context.Context, ino int64, data []byte, off int64) (int, error) {
	if isSnapIno(ino) || isBackupIno(ino) {
		return 0, meta.ErrReadOnly
	}
	if err := f.applyStagingBackpressure(ctx, int64(len(data))); err != nil {
		return 0, err
	}
	mu := f.inoLock(ino)
	mu.Lock()
	defer mu.Unlock()

	// If an active WriteHandle owns this inode, write through it so ow.size/dirty stay 100% consistent!
	f.writersMu.Lock()
	if ow, ok := f.writers[ino]; ok {
		ow.mu.Lock()
		n, werr := ow.file.WriteAt(data, off)
		mt := time.Now().UnixNano()
		if n > 0 {
			end := off + int64(n)
			if end > ow.size {
				f.cache.AddStagingBytes(end - ow.size)
				ow.size = end
			}
			ow.mtimeNS = mt
			ow.dirty = true
			ow.unsyncedByte = 0
		}
		newSize := ow.size
		ow.mu.Unlock()
		f.writersMu.Unlock()
		if werr != nil {
			return n, werr
		}
		if _, err := f.meta.MarkDirty(ino, newSize, mt, ""); err != nil {
			return n, err
		}
		f.invalidateExtents([]int64{ino})
		f.changed(ino)
		return n, nil
	}
	f.writersMu.Unlock()

	node, err := f.meta.GetInode(ino)
	if err != nil {
		return 0, err
	}
	if node.Kind != meta.KindFile {
		return 0, meta.ErrIsDir
	}
	oldSize := node.Size
	stg, err := f.materializeLocked(ctx, node)
	if err != nil {
		return 0, err
	}
	sf, err := cache.OpenStaged(stg, os.O_CREATE|os.O_RDWR)
	if err != nil {
		return 0, err
	}
	n, werr := sf.WriteAt(data, off)
	var newSize int64
	if fi, serr := sf.Stat(); serr == nil {
		newSize = fi.Size()
	}
	cerr := sf.Close()
	if newSize > oldSize {
		f.cache.AddStagingBytes(newSize - oldSize)
	}
	if werr != nil {
		return n, werr
	}
	if cerr != nil {
		return n, cerr
	}
	if _, err := f.meta.MarkDirty(ino, newSize, 0, ""); err != nil {
		if errors.Is(err, meta.ErrNotFound) || errors.Is(err, sql.ErrNoRows) {
			f.unstage(ino, -1, stg)
		}
		return n, err
	}
	f.invalidateExtents([]int64{ino})
	f.changed(ino)
	return n, nil
}

func (f *FS) Truncate(ctx context.Context, ino int64, size int64) error {
	if isSnapIno(ino) || isBackupIno(ino) {
		return meta.ErrReadOnly
	}
	mu := f.inoLock(ino)
	mu.Lock()
	defer mu.Unlock()

	// Coordinate with any active open WriteHandle so its subsequent Close() cannot revert size!
	f.writersMu.Lock()
	if ow, ok := f.writers[ino]; ok {
		ow.mu.Lock()
		terr := ow.file.Truncate(size)
		mt := time.Now().UnixNano()
		if terr == nil {
			if size > ow.size {
				f.cache.AddStagingBytes(size - ow.size)
			}
			ow.size = size
			ow.mtimeNS = mt
			ow.dirty = true
			ow.unsyncedByte = 0
		}
		ow.mu.Unlock()
		f.writersMu.Unlock()
		if terr != nil {
			return terr
		}
		if _, err := f.meta.MarkDirty(ino, size, mt, ""); err != nil {
			return err
		}
		f.invalidateExtents([]int64{ino})
		f.changed(ino)
		f.packer.Notify()
		return nil
	}
	f.writersMu.Unlock()

	node, err := f.meta.GetInode(ino)
	if err != nil {
		return err
	}
	if node.Kind != meta.KindFile {
		return meta.ErrIsDir
	}
	var stg string
	if size == 0 {
		// Fast path: truncating to 0 doesn't need downloading cold data!
		// First bump dirty_gen if currently dirty so an in-flight CommitPack cannot race and delete stg.
		if node.State == meta.StateLocalDirty {
			bumped, berr := f.meta.BumpDirtyGenIfDirty(node.Ino)
			if berr != nil {
				return berr
			}
			if !bumped {
				if fresh, gerr := f.meta.GetInode(node.Ino); gerr == nil {
					node = fresh
				}
			}
		}
		stg = f.cache.StagingFilePath(node.Ino, node.LocalPath)
		if err := os.MkdirAll(filepath.Dir(stg), 0o700); err != nil {
			return err
		}
		if runtime.GOOS == "windows" {
			_ = os.Chmod(stg, 0o600)
		}
		sf, err := cache.OpenStaged(stg, os.O_CREATE|os.O_RDWR|os.O_TRUNC)
		if err != nil {
			return err
		}
		_ = sf.Close()
	} else {
		var err error
		stg, err = f.materializeLocked(ctx, node)
		if err != nil {
			return err
		}
		sf, err := cache.OpenStaged(stg, os.O_RDWR)
		if err != nil {
			return err
		}
		err = sf.Truncate(size)
		if cerr := sf.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return err
		}
	}
	if _, err := f.meta.MarkDirty(ino, size, 0, ""); err != nil {
		if errors.Is(err, meta.ErrNotFound) || errors.Is(err, sql.ErrNoRows) {
			f.unstage(ino, -1, stg)
		}
		return err
	}
	f.invalidateExtents([]int64{ino})
	f.changed(ino)
	f.packer.Notify()
	return nil
}

func (f *FS) CloseFile(ino int64) {
	_ = f.meta.MarkClosed(ino)
	f.packer.Notify()
}

// Pin marks a file or entire directory subtree as pinned (protected from LRU eviction).
// If pinned && hydrate is true, all CLOUD_ONLY files in the subtree are hydrated into local cache.
func (f *FS) Pin(ctx context.Context, relPath string, pinned bool, hydrate bool) (int, error) {
	if err := f.awaitIndex(); err != nil {
		return 0, err
	}
	root, err := f.meta.LookupPath(relPath)
	if err != nil {
		return 0, err
	}
	nodes, err := f.meta.ListSubtreeInodes(root.Ino)
	if err != nil {
		return 0, err
	}
	for _, n := range nodes {
		if err := f.meta.SetPinned(n.Ino, pinned); err != nil {
			return 0, err
		}
	}
	f.refreshPinnedBlobs()

	if pinned && hydrate {
		blobs, _, err := f.meta.SubtreeBlobs(root.Ino)
		if err != nil {
			return len(nodes), err
		}
		blobs = slices.DeleteFunc(blobs, func(b meta.Blob) bool { return f.cache.OnDisk(b.Hash) })
		if _, err := f.fetchOntoDisk(ctx, blobs); err != nil {
			return len(nodes), err
		}
		for _, n := range nodes {
			if n.Kind == meta.KindFile && n.State == meta.StateCloudOnly {
				_, _ = f.meta.CompareAndSetState(n.Ino, meta.StateCloudOnly, meta.StateCachedClean)
			}
		}
	}
	return len(nodes), nil
}


// Evict removes clean local cache entries for relPath (skipping dirty and pinned files),
// freeing local disk space while leaving metadata intact in SQLite.
func (f *FS) Evict(relPath string) (evictedFiles int, freedBytes int64, err error) {
	root, err := f.meta.LookupPath(relPath)
	if err != nil {
		return 0, 0, err
	}
	nodes, err := f.meta.ListSubtreeInodes(root.Ino)
	if err != nil {
		return 0, 0, err
	}
	for _, n := range nodes {
		if n.Kind != meta.KindFile || n.State == meta.StateLocalDirty || n.State == meta.StateLocalOnly || n.Pinned {
			continue
		}
		exts, err := f.meta.GetExtents(n.Ino)
		if err != nil {
			continue
		}
		var fileFreed int64
		for _, ex := range exts {
			fileFreed += f.cache.EvictBlob(ex.Blob.Hash)
		}
		freedBytes += fileFreed
		if n.State == meta.StateCachedClean {
			if changed, err := f.meta.CompareAndSetState(n.Ino, meta.StateCachedClean, meta.StateCloudOnly); err == nil && changed {
				evictedFiles++
			}
		} else if fileFreed > 0 {
			evictedFiles++
		}
	}
	// Reset adaptive pack hit state so subsequent reads after eviction behave as fresh cold reads.
	f.hitMu.Lock()
	f.packHits = make(map[string]*packHitRecord)
	f.hitMu.Unlock()
	f.dirLocMu.Lock()
	f.dirLocality = make(map[int64]*dirLocalityState)
	f.prefetchedByDir = make(map[string]int64)
	f.hasPrefetched.Store(false)
	f.dirLocMu.Unlock()
	f.ahead.reset()
	return evictedFiles, freedBytes, nil
}

// ResetColdReadState clears in-memory hit/extent/seq/locality trackers (used after clearing cache for benchmarks).
func (f *FS) ResetColdReadState() {
	f.extMu.Lock()
	f.extCache = make(map[int64]extCacheEntry)
	f.extMu.Unlock()
	f.hitMu.Lock()
	f.packHits = make(map[string]*packHitRecord)
	f.hitMu.Unlock()
	f.dirLocMu.Lock()
	f.dirLocality = make(map[int64]*dirLocalityState)
	f.prefetchedByDir = make(map[string]int64)
	f.hasPrefetched.Store(false)
	f.dirLocMu.Unlock()
	f.seqMu.Lock()
	f.seqTrack = make(map[int64]*seqState)
	f.seqMu.Unlock()
	f.ahead.reset()
}

// OffloadLocalDir performs zero-copy takeover of an existing local directory:
// OffloadLocalDir is the backward-compatible wrapper around OffloadLocalDirWithOptions
// using default faithful full upload policy.
func (f *FS) OffloadLocalDir(srcDir, mountPoint, vaultRelPath string) (fileCount int, totalBytes int64, err error) {
	res, err := f.OffloadLocalDirWithOptions(OffloadOptions{
		SrcDir:       srcDir,
		MountPoint:   mountPoint,
		VaultRelPath: vaultRelPath,
		Policy:       PolicyUpload,
	})
	if err != nil {
		return 0, 0, err
	}
	return res.Files, res.Bytes, nil
}
