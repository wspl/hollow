package pack

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/store"
)

type FileSyncEvent struct {
	Ino          int64
	ParentIno    int64
	Name         string
	Inode        meta.Inode
	Extents      []meta.Extent
	RawBytes     int64
	DedupedBytes int64
	FullyDeduped bool
}

type Config struct {
	ChunkSize          int64                  // max blob size for chunking large files (default 4 MiB)
	TargetPackSize     int64                  // target .hpk pack size (default 32 MiB)
	MaxUploads         int                    // concurrent pack uploads (default 4)
	Quiescence         time.Duration          // wait after close before packing normal tail batches (default 10s)
	TinyQuiescence     time.Duration          // longer wait for tiny (< TinyBatchThreshold) tails to avoid 1 KB pack fragmentation (default 60s)
	TinyBatchThreshold int64                  // byte threshold below which TinyQuiescence applies (default 1 MiB)
	KeepInCache        bool                   // keep uploaded blobs in local clean cache unless file has EvictOnSync (default true)
	Compression        crypto.CompressionMode // fast | default | off (default fast)
}

func DefaultConfig() Config {
	return Config{
		ChunkSize:          4 * 1024 * 1024,
		TargetPackSize:     32 * 1024 * 1024,
		MaxUploads:         4,
		Quiescence:         10 * time.Second,
		TinyQuiescence:     60 * time.Second,
		TinyBatchThreshold: 1 << 20,
		KeepInCache:        true,
		Compression:        crypto.CompressionFast,
	}
}

type blobReservation struct {
	ownerSeq          int64
	releaseBeforeWait bool // true for processLargeBatch (releases all owned blobs before waiting -> always acyclic)
	done              chan struct{}
	ok                bool
}

type Packer struct {
	cfg           Config
	masterKey     [32]byte
	meta          *meta.Store
	cache         *cache.Store
	backend       store.Backend
	onCommit       func(inos []int64) // callback to invalidate VFS extent caches
	onPackUploaded func(pk meta.Pack, blobs []meta.Blob)
	onFileSynced   func(events []FileSyncEvent)
	isOpenWriter   func(ino int64) bool
	skipIno        func(n meta.Inode) bool
	dedupGuard     func(blobHash string) bool
	beforeUpload   func(ctx context.Context) error
	cleanupStaged  func(ino int64, expectedGen int64, localPath string)

	mu       sync.Mutex
	inFlight map[int64]bool
	uploads  map[int64]struct{} // running ones, numbered in the order they start
	uploaded int64              // number of the last one started
	wakeCh   chan struct{}
	urgentCh chan struct{}
	sem      chan struct{}
	wg       sync.WaitGroup
	stopCh   chan struct{}

	// Deadlock-free in-flight blob deduplication & live-GC pin coordination:
	// - prepMu serializes ONLY the fast (~ms) local read+hash+reserve phase (released BEFORE PutPack).
	// - gcMu (RWMutex) linearizes Packer's GetBlob+pin against RunGC's CommitGC SQLite transaction
	//   so live GC can NEVER delete a blob while a concurrent upload is deduping against it or
	//   committing a multi-pack large file!
	prepMu        sync.Mutex
	gcMu          sync.RWMutex
	blobMu        sync.Mutex
	inFlightBlobs map[string]*blobReservation
	pinnedBlobs   map[string]int
	nextSeq       atomic.Int64

	activeUploads  atomic.Int64
	lastActivityNS atomic.Int64 // updated on any file close/mutation across vault so multi-dir copies don't shatter into tiny packs
	lastErrMu      sync.Mutex
	lastErr        error
}

func NewPacker(cfg Config, masterKey [32]byte, m *meta.Store, c *cache.Store, b store.Backend, onCommit func([]int64)) *Packer {
	if cfg.ChunkSize <= 0 {
		cfg.ChunkSize = 4 * 1024 * 1024
	}
	if cfg.TargetPackSize <= 0 {
		cfg.TargetPackSize = 32 * 1024 * 1024
	}
	if cfg.MaxUploads <= 0 {
		cfg.MaxUploads = 4
	}
	if cfg.TinyQuiescence <= 0 {
		cfg.TinyQuiescence = cfg.Quiescence
	}
	if cfg.TinyBatchThreshold <= 0 {
		cfg.TinyBatchThreshold = 1 << 20
	}
	if cfg.Compression == "" {
		cfg.Compression = crypto.CompressionFast
	}
	return &Packer{
		cfg:           cfg,
		masterKey:     masterKey,
		meta:          m,
		cache:         c,
		backend:       b,
		onCommit:      onCommit,
		inFlight:      make(map[int64]bool),
		uploads:       make(map[int64]struct{}),
		inFlightBlobs: make(map[string]*blobReservation),
		pinnedBlobs:   make(map[string]int),
		wakeCh:        make(chan struct{}, 1),
		urgentCh:      make(chan struct{}, 1),
		sem:           make(chan struct{}, cfg.MaxUploads),
		stopCh:        make(chan struct{}),
	}
}

func (p *Packer) pinBlob(hash string) {
	p.blobMu.Lock()
	p.pinnedBlobs[hash]++
	p.blobMu.Unlock()
}

// PinBlobs pins blob hashes in memory so live GC cannot delete them while an open ReadHandle references them.
func (p *Packer) PinBlobs(hashes []string) {
	if len(hashes) == 0 {
		return
	}
	p.blobMu.Lock()
	for _, h := range hashes {
		p.pinnedBlobs[h]++
	}
	p.blobMu.Unlock()
}

// UnpinBlobs releases blob pins previously acquired with PinBlobs.
func (p *Packer) UnpinBlobs(hashes []string) {
	p.unpinBlobs(hashes)
}

func (p *Packer) unpinBlobs(hashes []string) {
	if len(hashes) == 0 {
		return
	}
	p.blobMu.Lock()
	for _, h := range hashes {
		if n := p.pinnedBlobs[h]; n <= 1 {
			delete(p.pinnedBlobs, h)
		} else {
			p.pinnedBlobs[h] = n - 1
		}
	}
	p.blobMu.Unlock()
}

// checkAndPinExistingBlob atomically checks if hash exists in SQLite blobs and pins it
// against live CommitGC until the caller finishes CommitPack and calls unpinBlobs.
func (p *Packer) checkAndPinExistingBlob(hash string) bool {
	p.mu.Lock()
	guard := p.dedupGuard
	p.mu.Unlock()
	if guard != nil && !guard(hash) {
		return false
	}
	p.gcMu.RLock()
	p.blobMu.Lock()
	p.pinnedBlobs[hash]++
	p.blobMu.Unlock()
	_, err := p.meta.GetBlob(hash)
	if err == nil {
		p.gcMu.RUnlock()
		return true
	}
	p.blobMu.Lock()
	if n := p.pinnedBlobs[hash]; n <= 1 {
		delete(p.pinnedBlobs, hash)
	} else {
		p.pinnedBlobs[hash] = n - 1
	}
	p.blobMu.Unlock()
	p.gcMu.RUnlock()
	return false
}

// IsBlobPinned reports whether any in-flight upload owns or depends on blob hash.
func (p *Packer) IsBlobPinned(hash string) bool {
	p.blobMu.Lock()
	_, inFlight := p.inFlightBlobs[hash]
	pinned := p.pinnedBlobs[hash] > 0
	p.blobMu.Unlock()
	return inFlight || pinned
}

// WithGCCommitLock runs fn (SQLite CommitGC) linearized against Packer's dedup blob lookups.
func (p *Packer) WithGCCommitLock(fn func(isPinned func(string) bool) error) error {
	p.gcMu.Lock()
	defer p.gcMu.Unlock()
	return fn(p.IsBlobPinned)
}

func (p *Packer) tryReserveBlob(hash string, mySeq int64, callerReleasesBeforeWait bool) (waitFor *blobReservation, reserved bool) {
	p.blobMu.Lock()
	defer p.blobMu.Unlock()
	if existing, ok := p.inFlightBlobs[hash]; ok {
		// Acyclic wait-for graph:
		// - Any caller that releases all its own blobs before waiting (processLargeBatch) can safely wait on anyone.
		// - Any owner that releases before waiting can safely be waited on by anyone.
		// - Between two small batches (neither releases before wait), strictly enforce ownerSeq < mySeq.
		if callerReleasesBeforeWait || existing.releaseBeforeWait || existing.ownerSeq < mySeq {
			// Pin hash while holding blobMu so live GC cannot delete it between
			// the owner's CommitPack+release and our own CommitPack!
			p.pinnedBlobs[hash]++
			return existing, false
		}
		return nil, false
	}
	p.inFlightBlobs[hash] = &blobReservation{
		ownerSeq:          mySeq,
		releaseBeforeWait: callerReleasesBeforeWait,
		done:              make(chan struct{}),
	}
	return nil, true
}

func (p *Packer) releaseBlobReservations(hashes []string, ok bool) {
	if len(hashes) == 0 {
		return
	}
	p.blobMu.Lock()
	for _, h := range hashes {
		if r, exists := p.inFlightBlobs[h]; exists {
			r.ok = ok
			close(r.done)
			delete(p.inFlightBlobs, h)
		}
	}
	p.blobMu.Unlock()
}

func (p *Packer) Config() Config { return p.cfg }

// SetOpenWriteChecker installs a guard so the packer never packs files actively open for writing.
func (p *Packer) SetOpenWriteChecker(fn func(ino int64) bool) {
	p.mu.Lock()
	p.isOpenWriter = fn
	p.mu.Unlock()
}

// SetSkipPredicate installs a predicate (e.g. canceled upload jobs) for dirty inodes that should not be scheduled.
func (p *Packer) SetSkipPredicate(fn func(n meta.Inode) bool) {
	p.mu.Lock()
	p.skipIno = fn
	p.mu.Unlock()
}

// SetPackUploadedCallback installs a callback invoked right after a new immutable pack commits to SQLite.
func (p *Packer) SetPackUploadedCallback(fn func(pk meta.Pack, blobs []meta.Blob)) {
	p.mu.Lock()
	p.onPackUploaded = fn
	p.mu.Unlock()
}

// SetBlobDedupGuard installs an offline-safety predicate for content deduplication.
// Returning false forces Packer to include the blob in a fresh pack rather than referencing a remote pack.
func (p *Packer) SetBlobDedupGuard(fn func(blobHash string) bool) {
	p.mu.Lock()
	p.dedupGuard = fn
	p.mu.Unlock()
}

// SetFileSyncedCallback installs a callback invoked after files are committed to cloud packs.
func (p *Packer) SetFileSyncedCallback(fn func(events []FileSyncEvent)) {
	p.mu.Lock()
	p.onFileSynced = fn
	p.mu.Unlock()
}

// SetStagingCleanup installs a serialized staging cleanup hook (called after CommitPack)
// that verifies the inode wasn't concurrently reopened or dirtied before deleting its staging file.
func (p *Packer) SetStagingCleanup(fn func(ino int64, expectedGen int64, localPath string)) {
	p.mu.Lock()
	p.cleanupStaged = fn
	p.mu.Unlock()
}

func (p *Packer) removeStaged(ino int64, expectedGen int64, localPath string) {
	p.mu.Lock()
	fn := p.cleanupStaged
	p.mu.Unlock()
	if fn != nil {
		fn(ino, expectedGen, localPath)
		return
	}
	p.cache.RemoveStagingFile(ino, localPath)
}

func (p *Packer) Start(ctx context.Context) {
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		tick := time.Second
		if p.cfg.Quiescence > 0 && p.cfg.Quiescence < tick {
			tick = max(50*time.Millisecond, p.cfg.Quiescence)
		}
		ticker := time.NewTicker(tick)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-p.stopCh:
				return
			case <-p.urgentCh:
				p.runPass(ctx, time.Now().Add(time.Hour).UnixNano())
			case <-p.wakeCh:
				p.runPass(ctx, 0)
			case <-ticker.C:
				p.runPass(ctx, 0)
			}
		}
	}()
}

func (p *Packer) Stop() {
	select {
	case <-p.stopCh:
	default:
		close(p.stopCh)
	}
	p.wg.Wait()
}

func (p *Packer) Notify() {
	p.lastActivityNS.Store(time.Now().UnixNano())
	select {
	case p.wakeCh <- struct{}{}:
	default:
	}
}

// TriggerUrgent wakes the packer immediately to flush closed dirty files ignoring quiescence
// (used when staging disk pressure crosses the backpressure watermark).
func (p *Packer) TriggerUrgent() {
	select {
	case p.urgentCh <- struct{}{}:
	default:
	}
}

// FlushAll packs and uploads all currently dirty files immediately (ignoring quiescence)
// and waits until they are uploaded. Files closed after it began are not its business, or it would
// never end while others keep writing.
func (p *Packer) FlushAll(ctx context.Context) error {
	p.setLastErr(nil)
	closedBefore, err := p.meta.LastDirtyClose()
	if err != nil {
		return err
	}
	for {
		dispatched := p.runPass(ctx, closedBefore)
		if err := p.waitUploads(ctx); err != nil {
			return err
		}
		if err := p.LastError(); err != nil {
			return err
		}
		if dispatched == 0 {
			// Double check if any non-skipped, non-open dirty files remain.
			rem, err := p.meta.ListDirtyReady(closedBefore, 4000)
			if err != nil {
				return err
			}
			p.mu.Lock()
			skipFn := p.skipIno
			openFn := p.isOpenWriter
			p.mu.Unlock()
			pending := 0
			for _, df := range rem {
				if skipFn != nil && skipFn(df.Inode) {
					continue
				}
				if openFn != nil && openFn(df.Inode.Ino) {
					continue
				}
				pending++
			}
			if pending == 0 {
				return p.waitUploads(ctx)
			}
			select { // others use all upload slots
			case <-ctx.Done():
			case <-time.After(25 * time.Millisecond):
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

func (p *Packer) ActiveUploads() int64 { return p.activeUploads.Load() }

func (p *Packer) LastError() error {
	p.lastErrMu.Lock()
	defer p.lastErrMu.Unlock()
	return p.lastErr
}

func (p *Packer) setLastErr(err error) {
	p.lastErrMu.Lock()
	p.lastErr = err
	p.lastErrMu.Unlock()
}

// waitUploads waits for the uploads that have started so far.
func (p *Packer) waitUploads(ctx context.Context) error {
	p.mu.Lock()
	last := p.uploaded
	p.mu.Unlock()
	for {
		running := false
		p.mu.Lock()
		for n := range p.uploads {
			running = running || n <= last
		}
		p.mu.Unlock()
		if !running {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
}

func isAllZeroBytes(b []byte) bool {
	i := 0
	for ; i+8 <= len(b); i += 8 {
		if binary.LittleEndian.Uint64(b[i:i+8]) != 0 {
			return false
		}
	}
	for ; i < len(b); i++ {
		if b[i] != 0 {
			return false
		}
	}
	return true
}

// SetBeforeUpload sets what must succeed before each upload of a pack. It is called before the
// packer starts.
func (p *Packer) SetBeforeUpload(fn func(ctx context.Context) error) { p.beforeUpload = fn }

func (p *Packer) putPack(ctx context.Context, packID string, data []byte) (remoteID string, err error) {
	if p.beforeUpload != nil {
		if err := p.beforeUpload(ctx); err != nil {
			return "", err
		}
	}
	return p.backend.PutPack(ctx, packID, data)
}

func newPackID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return "p_" + hex.EncodeToString(b[:])
}

// runPass starts uploads. With flushBefore, it takes all files closed until then, however recently.
func (p *Packer) runPass(ctx context.Context, flushBefore int64) int {
	// Fetch closed dirty files (at least 500ms closed unless flushing) so we can form full TargetPackSize
	// packs immediately while holding partial tails until their directory has been quiet for Quiescence.
	ignoreQuiescence := flushBefore != 0
	now := time.Now()
	minClose := 500 * time.Millisecond
	if p.cfg.Quiescence > 0 && p.cfg.Quiescence < minClose {
		minClose = p.cfg.Quiescence
	}
	minCloseCutoff := now.Add(-minClose).UnixNano()
	quietCutoff := now.Add(-p.cfg.Quiescence).UnixNano()
	if ignoreQuiescence {
		minCloseCutoff = flushBefore
		quietCutoff = minCloseCutoff
	}

	// Bound newly dispatched batches strictly to free MaxUploads slots so:
	//  1. Peak RAM stays bounded at O(MaxUploads * TargetPackSize) even during 500 GB offloads.
	//  2. Canceling an upload job stops remaining unstarted packs immediately with 0 wasted PUTs.
	slots := p.cfg.MaxUploads - int(p.activeUploads.Load())
	if slots <= 0 {
		return 0
	}

	// Query small (<= ChunkSize) and large (> ChunkSize) dirty queues SEPARATELY so thousands of
	// large files can never starve small-file batching into 1-blob tiny packs!
	// Also cap blobs per small pack (maxFilesPerSmallPack) so thousands of tiny/0-byte files whose
	// combined size is < TargetPackSize never deadlock when len(smallCandidates) == smallQueryLimit.
	p.mu.Lock()
	inFlightCount := len(p.inFlight)
	p.mu.Unlock()

	const maxFilesPerSmallPack = 2000
	smallQueryLimit := min(max(4000, inFlightCount+slots*maxFilesPerSmallPack), max(16000, inFlightCount+4000))
	smallCandidates, err := p.meta.ListDirtySmallReady(minCloseCutoff, p.cfg.ChunkSize, smallQueryLimit)
	if err != nil {
		log.Printf("packer: list dirty small error: %v", err)
		return 0
	}

	var smallBatches [][]meta.DirtyFile
	var largeBatches [][]meta.DirtyFile

	p.mu.Lock()
	var curBatch []meta.DirtyFile
	var curBytes int64
	for _, df := range smallCandidates {
		if p.inFlight[df.Inode.Ino] {
			continue
		}
		if p.skipIno != nil && p.skipIno(df.Inode) {
			continue
		}
		if p.isOpenWriter != nil && p.isOpenWriter(df.Inode.Ino) {
			continue
		}
		if len(smallBatches) >= slots {
			break
		}
		curBatch = append(curBatch, df)
		curBytes += df.Inode.Size
		if curBytes >= p.cfg.TargetPackSize || len(curBatch) >= maxFilesPerSmallPack {
			for _, x := range curBatch {
				p.inFlight[x.Inode.Ino] = true
			}
			smallBatches = append(smallBatches, curBatch)
			curBatch = nil
			curBytes = 0
		}
	}
	// Partial small-file tail (< TargetPackSize and < maxFilesPerSmallPack): two-tier quiescence.
	// Flush a partial tail when FlushAll() was called, when the small-file queue itself is drained
	// (< smallQueryLimit rows returned), OR as a zero-progress safeguard when no full packs could
	// be formed and nothing else is currently uploading.
	if len(curBatch) > 0 && len(smallBatches) < slots && (ignoreQuiescence || len(smallCandidates) < smallQueryLimit || (len(smallBatches) == 0 && p.activeUploads.Load() == 0)) {
		tailQuiet := ignoreQuiescence
		effectiveWait := p.cfg.Quiescence
		if curBytes < p.cfg.TinyBatchThreshold && p.cfg.TinyQuiescence > effectiveWait {
			effectiveWait = p.cfg.TinyQuiescence
		}
		effectiveCutoff := now.Add(-effectiveWait).UnixNano()
		if !tailQuiet && p.lastActivityNS.Load() <= effectiveCutoff {
			tailQuiet = true
			for _, x := range curBatch {
				if x.Inode.ClosedAtNS > effectiveCutoff || x.ParentMtimeNS > effectiveCutoff {
					tailQuiet = false
					break
				}
			}
		}
		// Continuous-write starvation guard: under nonstop server writes into a hot directory,
		// lastActivityNS and ParentMtimeNS never go quiet. Bound maximum tail age to
		// 2 * effectiveWait so RPO stays strictly bounded while still coalescing writes into packs.
		if !tailQuiet && effectiveWait > 0 {
			maxAgeCutoff := now.Add(-2 * effectiveWait).UnixNano()
			for _, x := range curBatch {
				if x.Inode.ClosedAtNS > 0 && x.Inode.ClosedAtNS <= maxAgeCutoff {
					tailQuiet = true
					break
				}
			}
		}
		if tailQuiet {
			for _, x := range curBatch {
				p.inFlight[x.Inode.Ino] = true
			}
			smallBatches = append(smallBatches, curBatch)
		}
	}
	remSlots := slots - len(smallBatches)
	p.mu.Unlock()

	// Fill remaining slots with large-file batches (> ChunkSize).
	// Multiple medium/large files (e.g. 5-35 MiB) are grouped into ~4*TargetPackSize batches so
	// they share a single streaming pack buffer instead of emitting a tiny tail pack per file!
	if remSlots > 0 {
		largeCutoff := quietCutoff
		if ignoreQuiescence {
			largeCutoff = minCloseCutoff
		}
		largeQueryLimit := max(128, inFlightCount+remSlots*64)
		largeCandidates, lerr := p.meta.ListDirtyLargeReady(largeCutoff, p.cfg.ChunkSize, largeQueryLimit)
		if lerr != nil {
			log.Printf("packer: list dirty large error: %v", lerr)
		} else if len(largeCandidates) > 0 {
			groupTargetBytes := max(4*p.cfg.TargetPackSize, p.cfg.ChunkSize)
			const maxFilesPerLargeBatch = 32

			p.mu.Lock()
			var curLarge []meta.DirtyFile
			var curLargeBytes int64
			flushLargeGroup := func() {
				if len(curLarge) == 0 {
					return
				}
				for _, x := range curLarge {
					p.inFlight[x.Inode.Ino] = true
				}
				largeBatches = append(largeBatches, curLarge)
				curLarge = nil
				curLargeBytes = 0
			}
			for _, df := range largeCandidates {
				if len(largeBatches) >= remSlots {
					break
				}
				if p.inFlight[df.Inode.Ino] {
					continue
				}
				if p.skipIno != nil && p.skipIno(df.Inode) {
					continue
				}
				if p.isOpenWriter != nil && p.isOpenWriter(df.Inode.Ino) {
					continue
				}
				if len(curLarge) > 0 && (curLargeBytes+df.Inode.Size > groupTargetBytes || len(curLarge) >= maxFilesPerLargeBatch) {
					flushLargeGroup()
					if len(largeBatches) >= remSlots {
						break
					}
				}
				curLarge = append(curLarge, df)
				curLargeBytes += df.Inode.Size
				if curLargeBytes >= groupTargetBytes || len(curLarge) >= maxFilesPerLargeBatch {
					flushLargeGroup()
				}
			}
			if len(curLarge) > 0 && len(largeBatches) < remSlots {
				flushLargeGroup()
			}
			p.mu.Unlock()
		}
	}

	wakeNext := func() {
		select {
		case p.wakeCh <- struct{}{}:
		default:
		}
	}

	dispatched := 0
	for _, b := range smallBatches {
		bCopy := b
		dispatched++
		upload := p.startUpload()
		go func() {
			var committedN int
			var err error
			defer func() {
				p.endUpload(upload, bCopy)
				if err == nil && committedN > 0 {
					wakeNext()
				}
			}()
			committedN, err = p.processSmallBatch(ctx, bCopy)
			if err != nil {
				log.Printf("packer: small batch upload failed: %v", err)
				p.setLastErr(err)
			}
		}()
	}

	for _, lb := range largeBatches {
		lbCopy := lb
		dispatched++
		upload := p.startUpload()
		go func() {
			var committedN int
			var err error
			defer func() {
				p.endUpload(upload, lbCopy)
				if err == nil && committedN > 0 {
					wakeNext()
				}
			}()
			committedN, err = p.processLargeBatch(ctx, lbCopy)
			if err != nil {
				log.Printf("packer: large batch (%d files, first=%s ino=%d) upload failed: %v", len(lbCopy), lbCopy[0].Name, lbCopy[0].Inode.Ino, err)
				p.setLastErr(err)
			}
		}()
	}

	return dispatched
}

func (p *Packer) startUpload() int64 {
	p.wg.Add(1)
	p.activeUploads.Add(1)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.uploaded++
	p.uploads[p.uploaded] = struct{}{}
	return p.uploaded
}

func (p *Packer) endUpload(upload int64, dfs []meta.DirtyFile) {
	p.activeUploads.Add(-1)
	p.mu.Lock()
	for _, df := range dfs {
		delete(p.inFlight, df.Inode.Ino)
	}
	delete(p.uploads, upload)
	p.mu.Unlock()
	p.wg.Done()
}

type stagedBlob struct {
	hash string
	raw  []byte
}

func (p *Packer) processSmallBatch(ctx context.Context, files []meta.DirtyFile) (int, error) {
	packID := newPackID()
	var packBuf bytes.Buffer
	var newBlobs []meta.Blob
	seenInPack := make(map[string]bool)
	var ownedHashes []string
	var pinnedHashes []string
	var waitRes []*blobReservation
	released := false
	committedOK := false
	defer func() {
		if !released {
			p.releaseBlobReservations(ownedHashes, committedOK)
		}
		p.unpinBlobs(pinnedHashes)
	}()

	var fileCommits []meta.FileExtentCommit
	var toCache []stagedBlob
	syncEvents := make(map[int64]FileSyncEvent, len(files))

	p.mu.Lock()
	skipFn := p.skipIno
	p.mu.Unlock()

	// Fast local prep+hash+reserve critical section (released before network PutPack).
	p.prepMu.Lock()
	mySeq := p.nextSeq.Add(1)
	prepErr := func() error {
		defer p.prepMu.Unlock()
		for _, df := range files {
			if skipFn != nil && skipFn(df.Inode) {
				continue
			}
			keepLocal := p.cfg.KeepInCache && !df.Inode.EvictOnSync
			emptyState := meta.StateCloudOnly
			if keepLocal {
				emptyState = meta.StateCachedClean
			}
			stgPath := p.cache.StagingFilePath(df.Inode.Ino, df.Inode.LocalPath)
			raw, err := cache.ReadStaged(stgPath)
			if err != nil {
				if os.IsNotExist(err) {
					// Empty newly created file whose staging file hasn't been written yet
					if df.Inode.Size == 0 {
						fileCommits = append(fileCommits, meta.FileExtentCommit{
							Ino:         df.Inode.Ino,
							ExpectedGen: df.Inode.DirtyGen,
							Size:        0,
							Extents:     nil,
							NewState:    emptyState,
						})
						syncEvents[df.Inode.Ino] = FileSyncEvent{Ino: df.Inode.Ino}
						continue
					}
					// If inode was concurrently unlinked, already committed, or overwritten with a newer DirtyGen, safely skip.
					cur, gerr := p.meta.GetInode(df.Inode.Ino)
					if errors.Is(gerr, meta.ErrNotFound) || (gerr == nil && (cur.State != meta.StateLocalDirty || cur.DirtyGen != df.Inode.DirtyGen)) {
						continue
					}
					return fmt.Errorf("missing staging file %s for dirty inode %d (size=%d)", stgPath, df.Inode.Ino, df.Inode.Size)
				}
				return fmt.Errorf("read staging %s: %w", stgPath, err)
			}
			if len(raw) == 0 {
				fileCommits = append(fileCommits, meta.FileExtentCommit{
					Ino:         df.Inode.Ino,
					ExpectedGen: df.Inode.DirtyGen,
					Size:        0,
					Extents:     nil,
					NewState:    emptyState,
				})
				syncEvents[df.Inode.Ino] = FileSyncEvent{
					Ino:       df.Inode.Ino,
					ParentIno: df.ParentIno,
					Name:      df.Name,
					Inode:     df.Inode,
				}
				continue
			}

			h := crypto.HashBytes(raw)
			hHex := crypto.HashHex(h)

			// Dedup check against: (1) current pack, (2) committed DB blobs (pinned against live GC!), (3) concurrent in-flight uploads!
			alreadyExists := seenInPack[hHex]
			if !alreadyExists {
				if p.checkAndPinExistingBlob(hHex) {
					alreadyExists = true
					pinnedHashes = append(pinnedHashes, hHex)
				}
			}
			if !alreadyExists {
				if wr, reserved := p.tryReserveBlob(hHex, mySeq, false); wr != nil {
					alreadyExists = true
					waitRes = append(waitRes, wr)
					pinnedHashes = append(pinnedHashes, hHex)
				} else if reserved {
					ownedHashes = append(ownedHashes, hHex)
				}
			}
			if !alreadyExists {
				compMode := p.cfg.Compression
				if !crypto.ShouldTryCompress(df.Name, len(raw)) {
					compMode = crypto.CompressionOff
				}
				enc, flags, err := crypto.EncryptBlobWithMode(p.masterKey, h, raw, compMode)
				if err != nil {
					return err
				}
				off := int64(packBuf.Len())
				packBuf.Write(enc)
				newBlobs = append(newBlobs, meta.Blob{
					Hash:       hHex,
					PackID:     packID,
					PackOffset: off,
					EncLen:     int64(len(enc)),
					RawLen:     int64(len(raw)),
					Flags:      flags,
				})
				seenInPack[hHex] = true
			}

			newState := meta.StateCloudOnly
			if keepLocal {
				newState = meta.StateCachedClean
				toCache = append(toCache, stagedBlob{hash: hHex, raw: raw})
			}
			exts := []meta.Extent{{FileOffset: 0, Length: int64(len(raw)), BlobHash: hHex}}
			fileCommits = append(fileCommits, meta.FileExtentCommit{
				Ino:         df.Inode.Ino,
				ExpectedGen: df.Inode.DirtyGen,
				Size:        int64(len(raw)),
				Extents:     exts,
				NewState:    newState,
			})
			ev := FileSyncEvent{
				Ino:       df.Inode.Ino,
				ParentIno: df.ParentIno,
				Name:      df.Name,
				Inode:     df.Inode,
				Extents:   exts,
				RawBytes:  int64(len(raw)),
			}
			if alreadyExists {
				ev.DedupedBytes = int64(len(raw))
				ev.FullyDeduped = true
			}
			syncEvents[df.Inode.Ino] = ev
		}
		return nil
	}()
	if prepErr != nil {
		return 0, prepErr
	}

	if len(fileCommits) == 0 {
		return 0, nil
	}

	var uploadedPack *meta.Pack
	if len(newBlobs) > 0 {
		p.sem <- struct{}{}
		t0 := time.Now()
		remoteID, err := p.putPack(ctx, packID, packBuf.Bytes())
		dt := time.Since(t0)
		<-p.sem
		if err != nil {
			return 0, err
		}
		mb := float64(packBuf.Len()) / (1 << 20)
		log.Printf("packer: uploaded small pack %s (%.1f MiB, %d blobs) in %.1fs (%.1f MiB/s)", packID, mb, len(newBlobs), dt.Seconds(), mb/max(dt.Seconds(), 0.01))
		uploadedPack = &meta.Pack{
			PackID:    packID,
			RemoteID:  remoteID,
			Size:      int64(packBuf.Len()),
			BlobCount: len(newBlobs),
			CreatedNS: time.Now().UnixNano(),
		}
	}

	// Wait for any lower-seq concurrent pack whose blobs we deduped against to commit to SQLite first.
	for _, wr := range waitRes {
		select {
		case <-wr.done:
			if !wr.ok {
				return 0, errors.New("concurrent dedup owner upload failed; retrying batch")
			}
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}

	for _, sb := range toCache {
		_ = p.cache.PutBlobWithKind(sb.hash, sb.raw, cache.KindWriteBack)
	}

	committed, err := p.meta.CommitPack(uploadedPack, newBlobs, fileCommits)
	if err != nil {
		return 0, err
	}
	if uploadedPack != nil {
		p.mu.Lock()
		packCB := p.onPackUploaded
		p.mu.Unlock()
		if packCB != nil {
			packCB(*uploadedPack, newBlobs)
		}
	}
	committedOK = true
	released = true
	p.releaseBlobReservations(ownedHashes, true)
	committedSet := make(map[int64]bool, len(committed))
	var committedEvents []FileSyncEvent
	for _, ino := range committed {
		committedSet[ino] = true
		if ev, ok := syncEvents[ino]; ok {
			committedEvents = append(committedEvents, ev)
		}
	}
	for _, df := range files {
		if committedSet[df.Inode.Ino] {
			p.removeStaged(df.Inode.Ino, df.Inode.DirtyGen, df.Inode.LocalPath)
		}
	}
	if p.onCommit != nil && len(committed) > 0 {
		p.onCommit(committed)
	}
	p.mu.Lock()
	syncCB := p.onFileSynced
	p.mu.Unlock()
	if syncCB != nil && len(committedEvents) > 0 {
		syncCB(committedEvents)
	}
	return len(committed), nil
}

// processLargeBatch streams one or more >ChunkSize files through a shared TargetPackSize pack
// buffer with full in-flight parallel dedup (strictly acyclic ownerSeq < mySeq DAG -> zero dead
// duplicate packs, zero deadlocks, and zero tiny tail packs between consecutive medium/large files).
func (p *Packer) processLargeBatch(ctx context.Context, files []meta.DirtyFile) (int, error) {
	mySeq := p.nextSeq.Add(1)

	var pinnedHashes []string
	var curOwnedHashes []string
	var waitRes []*blobReservation
	waitSeen := make(map[*blobReservation]bool)
	defer func() {
		// Release any undispatched reservations on early error/cancel so waiters never stall.
		p.releaseBlobReservations(curOwnedHashes, false)
		p.unpinBlobs(pinnedHashes)
	}()

	var curBuf bytes.Buffer
	var curBlobs []meta.Blob
	curPackID := newPackID()

	var uploadWG sync.WaitGroup
	var errMu sync.Mutex
	var firstErr error
	setErr := func(e error) {
		errMu.Lock()
		if firstErr == nil {
			firstErr = e
		}
		errMu.Unlock()
	}
	hasErr := func() bool {
		errMu.Lock()
		defer errMu.Unlock()
		return firstErr != nil
	}
	seenLocal := make(map[string]bool)

	dispatchCurPack := func() {
		if len(curBlobs) == 0 {
			return
		}
		pid := curPackID
		data := curBuf.Bytes() // transfer ownership cleanly (zero copy)
		blobs := curBlobs
		owned := curOwnedHashes
		curPackID = newPackID()
		curBuf = bytes.Buffer{}
		curBlobs = nil
		curOwnedHashes = nil

		// Acquire upload slot BEFORE launching goroutine so in-flight RAM stays <= MaxUploads * TargetPackSize.
		p.sem <- struct{}{}
		uploadWG.Add(1)
		go func() {
			packCommitted := false
			defer func() {
				p.releaseBlobReservations(owned, packCommitted)
				<-p.sem
				uploadWG.Done()
			}()
			if hasErr() {
				return
			}
			t0 := time.Now()
			rid, err := p.putPack(ctx, pid, data)
			dt := time.Since(t0)
			if err != nil {
				setErr(err)
				return
			}
			mb := float64(len(data)) / (1 << 20)
			log.Printf("packer: uploaded large pack %s (%.1f MiB, %d blobs) in %.1fs (%.1f MiB/s)", pid, mb, len(blobs), dt.Seconds(), mb/max(dt.Seconds(), 0.01))
			pk := meta.Pack{
				PackID:    pid,
				RemoteID:  rid,
				Size:      int64(len(data)),
				BlobCount: len(blobs),
				CreatedNS: time.Now().UnixNano(),
			}
			if _, err := p.meta.CommitPack(&pk, blobs, nil); err != nil {
				setErr(err)
				return
			}
			p.mu.Lock()
			packCB := p.onPackUploaded
			p.mu.Unlock()
			if packCB != nil {
				packCB(pk, blobs)
			}
			packCommitted = true
		}()
	}

	p.mu.Lock()
	skipFn := p.skipIno
	p.mu.Unlock()

	type readyFile struct {
		df           meta.DirtyFile
		commit       meta.FileExtentCommit
		dedupedBytes int64
	}
	var readyFiles []readyFile

	buf := make([]byte, p.cfg.ChunkSize)
	for _, df := range files {
		if hasErr() {
			break
		}
		if skipFn != nil && skipFn(df.Inode) {
			continue
		}
		stgPath := p.cache.StagingFilePath(df.Inode.Ino, df.Inode.LocalPath)
		f, err := cache.OpenStaged(stgPath, os.O_RDONLY)
		if err != nil {
			if os.IsNotExist(err) {
				cur, gerr := p.meta.GetInode(df.Inode.Ino)
				if errors.Is(gerr, meta.ErrNotFound) || (gerr == nil && (cur.State != meta.StateLocalDirty || cur.DirtyGen != df.Inode.DirtyGen)) {
					continue
				}
				setErr(fmt.Errorf("missing staging file %s for dirty large inode %d (size=%d)", stgPath, df.Inode.Ino, df.Inode.Size))
				break
			}
			setErr(err)
			break
		}
		fi, err := f.Stat()
		if err != nil {
			_ = f.Close()
			setErr(err)
			break
		}
		totalSize := fi.Size()
		keepLocal := p.cfg.KeepInCache && !df.Inode.EvictOnSync

		var extents []meta.Extent
		var dedupedBytes int64
		var fileOff int64
		canceled := false

		for !hasErr() {
			if skipFn != nil && skipFn(df.Inode) {
				canceled = true
				break
			}
			n, rerr := io.ReadFull(f, buf)
			if n > 0 {
				chunk := buf[:n]
				// Native sparse-hole elision for large files in VFS mounts too:
				// omit >= 64 KiB all-zero chunks from extents (0 bytes encrypted/uploaded; VFS zero-fills on read).
				if n >= 64*1024 && isAllZeroBytes(chunk) {
					fileOff += int64(n)
					continue
				}
				h := crypto.HashBytes(chunk)
				hHex := crypto.HashHex(h)

				already := seenLocal[hHex]
				if !already {
					if p.checkAndPinExistingBlob(hHex) {
						already = true
						pinnedHashes = append(pinnedHashes, hHex)
					} else if waitFor, reserved := p.tryReserveBlob(hHex, mySeq, true); waitFor != nil {
						// Another lower-seq in-flight upload already owns this exact chunk!
						// Pin already acquired inside tryReserveBlob; wait after our uploadWG finishes.
						already = true
						pinnedHashes = append(pinnedHashes, hHex)
						if !waitSeen[waitFor] {
							waitSeen[waitFor] = true
							waitRes = append(waitRes, waitFor)
						}
					} else {
						// We upload this chunk (reserved=true -> added to curOwnedHashes so later workers dedup against us).
						p.pinBlob(hHex)
						pinnedHashes = append(pinnedHashes, hHex)
						// Large-file chunks always use FlagFramedRaw (CompressionOff) for 64 KiB random seek.
						enc, flags, err := crypto.EncryptBlobWithMode(p.masterKey, h, chunk, crypto.CompressionOff)
						if err != nil {
							if reserved {
								p.releaseBlobReservations([]string{hHex}, false)
							}
							setErr(err)
							break
						}
						// Allow tiny AEAD tag overhead (+64 KiB) so exact multiples of ChunkSize fit cleanly in TargetPackSize.
						if int64(curBuf.Len()) > 0 && int64(curBuf.Len()+len(enc)) > p.cfg.TargetPackSize+64*1024 {
							dispatchCurPack()
						}
						off := int64(curBuf.Len())
						curBuf.Write(enc)
						curBlobs = append(curBlobs, meta.Blob{
							Hash:       hHex,
							PackID:     curPackID,
							PackOffset: off,
							EncLen:     int64(len(enc)),
							RawLen:     int64(n),
							Flags:      flags,
						})
						if reserved {
							curOwnedHashes = append(curOwnedHashes, hHex)
						}
						seenLocal[hHex] = true
					}
				}
				if already {
					dedupedBytes += int64(n)
				}
				if keepLocal {
					_ = p.cache.PutBlobWithKind(hHex, chunk, cache.KindWriteBack)
				}
				extents = append(extents, meta.Extent{
					FileOffset: fileOff,
					Length:     int64(n),
					BlobHash:   hHex,
				})
				fileOff += int64(n)
			}
			if errors.Is(rerr, io.EOF) || errors.Is(rerr, io.ErrUnexpectedEOF) {
				break
			}
			if rerr != nil {
				setErr(rerr)
				break
			}
		}
		_ = f.Close()
		if canceled || hasErr() {
			continue
		}
		newState := meta.StateCloudOnly
		if keepLocal {
			newState = meta.StateCachedClean
		}
		readyFiles = append(readyFiles, readyFile{
			df: df,
			commit: meta.FileExtentCommit{
				Ino:         df.Inode.Ino,
				ExpectedGen: df.Inode.DirtyGen,
				Size:        totalSize,
				Extents:     extents,
				NewState:    newState,
			},
			dedupedBytes: dedupedBytes,
		})
	}

	if !hasErr() {
		dispatchCurPack()
	}
	uploadWG.Wait()
	if firstErr != nil {
		return 0, firstErr
	}
	if len(readyFiles) == 0 {
		return 0, nil
	}

	// Wait for any lower-seq concurrent pack whose blobs we deduped against to commit to SQLite first.
	// Note: uploadWG.Wait() has already released all p.sem slots, and ownerSeq < mySeq guarantees no cycle.
	for _, wr := range waitRes {
		select {
		case <-wr.done:
			if !wr.ok {
				return 0, errors.New("concurrent large-file dedup owner upload failed; retrying batch")
			}
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}

	fileCommits := make([]meta.FileExtentCommit, len(readyFiles))
	for i, rf := range readyFiles {
		fileCommits[i] = rf.commit
	}
	committed, err := p.meta.CommitPack(nil, nil, fileCommits)
	if err != nil {
		return 0, err
	}
	if len(committed) > 0 {
		committedSet := make(map[int64]bool, len(committed))
		for _, ino := range committed {
			committedSet[ino] = true
		}
		var syncEvents []FileSyncEvent
		for _, rf := range readyFiles {
			if !committedSet[rf.df.Inode.Ino] {
				continue
			}
			p.removeStaged(rf.df.Inode.Ino, rf.df.Inode.DirtyGen, rf.df.Inode.LocalPath)
			syncEvents = append(syncEvents, FileSyncEvent{
				Ino:          rf.df.Inode.Ino,
				ParentIno:    rf.df.ParentIno,
				Name:         rf.df.Name,
				Inode:        rf.df.Inode,
				Extents:      rf.commit.Extents,
				RawBytes:     rf.commit.Size,
				DedupedBytes: rf.dedupedBytes,
				FullyDeduped: rf.dedupedBytes == rf.commit.Size && rf.commit.Size > 0,
			})
		}
		if p.onCommit != nil {
			p.onCommit(committed)
		}
		p.mu.Lock()
		syncCB := p.onFileSynced
		p.mu.Unlock()
		if syncCB != nil && len(syncEvents) > 0 {
			syncCB(syncEvents)
		}
	}
	return len(committed), nil
}
