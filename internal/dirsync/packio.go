package dirsync

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/store"
	hsync "github.com/wspl/hollow/internal/sync"
)

var errFileChangedMidRead = errors.New("file changed while reading")

func newPackID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return "p_" + hex.EncodeToString(b[:])
}

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// hashFileOnly streams a file via sparse-aware FastCDC to compute its exact Hollow
// ExtentRefs and ContentFingerprint without allocating or uploading any packs.
func hashFileOnly(absPath string, chunkSize int64) (extents []hsync.ExtentRef, contentHash string, size int64, mtimeNS int64, err error) {
	fi1, err := os.Lstat(absPath)
	if err != nil {
		return nil, "", 0, 0, err
	}
	if fi1.Size() == 0 {
		return nil, hsync.ContentFingerprint(meta.KindFile, 0, "", nil), 0, fi1.ModTime().UnixNano(), nil
	}
	f, err := openShared(absPath)
	if err != nil {
		return nil, "", 0, 0, err
	}
	defer f.Close()

	if err := streamFileChunks(context.Background(), f, fi1.Size(), chunkSize, nil, func(fileOff int64, chunk []byte) error {
		h := crypto.HashBytes(chunk)
		extents = append(extents, hsync.ExtentRef{
			FileOffset: fileOff,
			Length:     int64(len(chunk)),
			BlobHash:   crypto.HashHex(h),
		})
		return nil
	}); err != nil {
		return nil, "", 0, 0, err
	}

	fi2, err := os.Lstat(absPath)
	if err != nil {
		return nil, "", 0, 0, err
	}
	if fi2.Size() != fi1.Size() || fi2.ModTime().UnixNano() != fi1.ModTime().UnixNano() {
		return nil, "", 0, 0, errFileChangedMidRead
	}
	ch := hsync.ContentFingerprint(meta.KindFile, fi1.Size(), "", extents)
	return extents, ch, fi1.Size(), fi1.ModTime().UnixNano(), nil
}

// localBlobCache is a simple bounded content-addressed disk cache under <dataDir>/dirsync/blobs.
type localBlobCache struct {
	mu       sync.Mutex
	root     string
	maxBytes int64
	curBytes int64
}

func newLocalBlobCache(root string, maxBytes int64) (*localBlobCache, error) {
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, err
	}
	c := &localBlobCache{root: root, maxBytes: maxBytes}
	c.curBytes = c.measureBytes()
	return c, nil
}

func (c *localBlobCache) blobPath(hashHex string) string {
	if len(hashHex) < 4 {
		return filepath.Join(c.root, hashHex)
	}
	return filepath.Join(c.root, hashHex[:2], hashHex)
}

func (c *localBlobCache) measureBytes() int64 {
	var total int64
	_ = filepath.WalkDir(c.root, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if fi, ierr := d.Info(); ierr == nil {
			total += fi.Size()
		}
		return nil
	})
	return total
}

func (c *localBlobCache) Get(hashHex string) ([]byte, bool) {
	if c == nil || hashHex == "" {
		return nil, false
	}
	raw, err := os.ReadFile(c.blobPath(hashHex))
	if err != nil {
		return nil, false
	}
	if crypto.HashHex(crypto.HashBytes(raw)) != hashHex {
		_ = os.Remove(c.blobPath(hashHex))
		return nil, false
	}
	return raw, true
}

func (c *localBlobCache) Put(hashHex string, raw []byte) {
	if c == nil || hashHex == "" || int64(len(raw)) > c.maxBytes {
		return
	}
	p := c.blobPath(hashHex)
	if _, err := os.Stat(p); err == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return
	}
	tmp := p + "." + randomHex(4) + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		_ = os.Remove(tmp)
		return
	}
	if err := replaceFileInBatch(tmp, p); err != nil { // Get verifies the hash, so this may be lost
		_ = os.Remove(tmp)
		return
	}
	c.curBytes += int64(len(raw))
	if c.curBytes > c.maxBytes {
		c.evictLocked()
	}
}

func (c *localBlobCache) evictLocked() {
	type item struct {
		path  string
		size  int64
		mtime int64
	}
	var items []item
	var total int64
	_ = filepath.WalkDir(c.root, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if fi, ierr := d.Info(); ierr == nil {
			items = append(items, item{path: p, size: fi.Size(), mtime: fi.ModTime().UnixNano()})
			total += fi.Size()
		}
		return nil
	})
	sort.Slice(items, func(i, j int) bool { return items[i].mtime < items[j].mtime })
	target := (c.maxBytes * 3) / 4
	for _, it := range items {
		if total <= target {
			break
		}
		if os.Remove(it.path) == nil {
			total -= it.size
		}
	}
	c.curBytes = total
}

// packSink abstracts deduplication lookup and pack registration so both CRDT sync
// (hsync.Engine) and low-memory SQLite snapshot-only backups share the exact same
// sparse FastCDC + SQLite-backup + encrypted pack batcher.
type packSink interface {
	CanDedupBlob(hashHex string) bool
	RegisterPack(rec hsync.PackRecord) error
	DeviceID() string
}

type enginePackSink struct {
	eng *hsync.Engine
}

func (s enginePackSink) CanDedupBlob(hashHex string) bool {
	_, ok := s.eng.CanDedupAgainstBlob(hashHex)
	return ok
}

func (s enginePackSink) RegisterPack(rec hsync.PackRecord) error {
	s.eng.RegisterLocalPack(rec)
	return nil
}

func (s enginePackSink) DeviceID() string {
	return s.eng.DeviceID()
}

const packBatcherMaxInFlight = 2

// packBatcher streams local files into deduplicated, encrypted TargetPackSize packs
// with a bounded async upload pool (max 2 concurrent packs in flight) and registers
// every uploaded pack with its sink on the caller goroutine BEFORE metadata references its blobs.
type readyPack struct {
	seq uint64
	rec hsync.PackRecord
}

type durableFunc struct {
	seq uint64 // runs once all packs up to this one are uploaded
	fn  func()
}

type packBatcher struct {
	cfg         Config
	sink        packSink
	backend     store.Backend
	blobCache   *localBlobCache
	onFlushed   func() error
	onWatermark func(committedSeq uint64) error

	curPackID      string
	curPackSeq     uint64
	nextPackSeq    uint64
	lastTouchedSeq uint64
	curBuf         bytes.Buffer
	curBlobs       []hsync.BlobRecord
	inCurPack      map[string]bool

	whenDurable []durableFunc
	onDurable   func() error // runs after packs were uploaded in the middle of a scan

	committedSeqs      map[uint64]bool
	committedWatermark uint64

	sem          chan struct{}
	wg           sync.WaitGroup
	mu           sync.Mutex
	inFlight     int
	inFlightBlob map[string]int
	ready        []readyPack
	asyncErr     error
	upCtx        context.Context
	upCancel     context.CancelFunc

	uploadedPacks   int
	uploadedBytes   int64
	dedupSavedBytes int64
	repackedBytes   int64 // unchanged parts of files that were uploaded again, to bring them together
}

func newPackBatcher(cfg Config, eng *hsync.Engine, backend store.Backend, cache *localBlobCache) *packBatcher {
	return newPackBatcherWithSink(cfg, enginePackSink{eng: eng}, backend, cache)
}

func newPackBatcherWithSink(cfg Config, sink packSink, backend store.Backend, cache *localBlobCache) *packBatcher {
	return &packBatcher{
		cfg:           cfg,
		sink:          sink,
		backend:       backend,
		blobCache:     cache,
		inCurPack:     make(map[string]bool),
		committedSeqs: make(map[uint64]bool),
		sem:           make(chan struct{}, packBatcherMaxInFlight),
		inFlightBlob:  make(map[string]int),
	}
}

// LastTouchedSeq returns the highest pack sequence number referenced by blobs staged so far.
// Entries tagged with this seq are safe to commit to SQLite once CommittedWatermark() >= seq.
func (b *packBatcher) LastTouchedSeq() uint64 { return b.lastTouchedSeq }

// CommittedWatermark returns the highest contiguous pack sequence W where all packs 1..W are durable.
func (b *packBatcher) CommittedWatermark() uint64 { return b.committedWatermark }

// HasUncommitted reports whether any staged or in-flight pack has not yet been durably registered.
func (b *packBatcher) HasUncommitted() bool {
	if b.curBuf.Len() > 0 {
		return true
	}
	b.mu.Lock()
	pending := b.inFlight > 0 || len(b.ready) > 0
	b.mu.Unlock()
	return pending
}

// WhenDurable queues fn to run, in order, as soon as everything staged so far is uploaded. Ops that
// reference staged blobs belong here: recorded earlier, a failed upload would leave ops behind whose
// blobs do not exist, and the next pass would stage the same files again as if they were new.
func (b *packBatcher) WhenDurable(fn func()) {
	b.whenDurable = append(b.whenDurable, durableFunc{seq: b.lastTouchedSeq, fn: fn})
}

func (b *packBatcher) runDurable(upTo uint64) {
	n := 0
	for n < len(b.whenDurable) && b.whenDurable[n].seq <= upTo {
		n++
	}
	fns := b.whenDurable[:n]
	b.whenDurable = b.whenDurable[n:]
	for _, d := range fns {
		d.fn()
	}
}

// Abort cancels and waits for any in-flight async pack uploads, then drains & checkpoints
// any packs that already completed before cancellation (safe to defer on error paths).
func (b *packBatcher) Abort() {
	b.whenDurable = nil
	b.mu.Lock()
	cancel := b.upCancel
	b.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	b.wg.Wait()
	b.mu.Lock()
	b.upCtx = nil
	b.upCancel = nil
	b.mu.Unlock()
	_ = b.drainReady()
}

func (b *packBatcher) isBlobInFlight(hashHex string) bool {
	b.mu.Lock()
	ok := b.inFlightBlob[hashHex] > 0
	b.mu.Unlock()
	return ok
}

// DrainReady registers completed async pack uploads on the caller goroutine (single-threaded SQLite/Engine access)
// and advances the contiguous committedWatermark so crash-resume checkpoints can persist safely.
func (b *packBatcher) DrainReady() error { return b.drainReady() }

func (b *packBatcher) drainReady() error {
	b.mu.Lock()
	ready := b.ready
	b.ready = nil
	aerr := b.asyncErr
	b.mu.Unlock()

	prevWM := b.committedWatermark
	for _, rp := range ready {
		if err := b.sink.RegisterPack(rp.rec); err != nil {
			return fmt.Errorf("register pack %s: %w", rp.rec.PackID, err)
		}
		b.uploadedPacks++
		b.uploadedBytes += rp.rec.Size
		b.committedSeqs[rp.seq] = true
		b.mu.Lock()
		for _, br := range rp.rec.Blobs {
			if c := b.inFlightBlob[br.Hash]; c <= 1 {
				delete(b.inFlightBlob, br.Hash)
			} else {
				b.inFlightBlob[br.Hash] = c - 1
			}
		}
		b.mu.Unlock()
	}
	for b.committedSeqs[b.committedWatermark+1] {
		b.committedWatermark++
		delete(b.committedSeqs, b.committedWatermark)
	}
	if b.committedWatermark > prevWM && b.onWatermark != nil {
		if err := b.onWatermark(b.committedWatermark); err != nil {
			return err
		}
	}
	if b.committedWatermark > prevWM {
		b.runDurable(b.committedWatermark)
	}
	if len(ready) > 0 && b.onDurable != nil {
		// Even without a complete file: the next attempt at a large one finds these blobs uploaded.
		if err := b.onDurable(); err != nil {
			return err
		}
	}
	return aerr
}

func (b *packBatcher) ensurePackLocked() {
	if b.curPackID == "" {
		b.nextPackSeq++
		b.curPackSeq = b.nextPackSeq
		b.curPackID = newPackID()
	}
}

// StageFile streams absPath via sparse-aware FastCDC, verifies stability before & after reading,
// deduplicates against live non-tombstoned vault blobs (respecting Offline Dedup Guard),
// and queues/flushes encrypted packs. With pages, it stages only what has changed since the last time.
func (b *packBatcher) StageFile(ctx context.Context, absPath, relPath string, pages *filePages) (extents []hsync.ExtentRef, contentHash string, size int64, mtimeNS int64, err error) {
	fi1, err := os.Lstat(absPath)
	if err != nil {
		return nil, "", 0, 0, err
	}
	if fi1.Size() == 0 {
		return nil, hsync.ContentFingerprint(meta.KindFile, 0, "", nil), 0, fi1.ModTime().UnixNano(), nil
	}
	f, err := openShared(absPath)
	if err != nil {
		return nil, "", 0, 0, err
	}
	defer f.Close()
	checkStable := func() error {
		fi2, err := os.Lstat(absPath)
		if err != nil {
			return err
		}
		if fi2.Size() != fi1.Size() || fi2.ModTime().UnixNano() != fi1.ModTime().UnixNano() {
			return errFileChangedMidRead
		}
		return nil
	}
	if pages != nil {
		extents, contentHash, err = b.stagePages(ctx, f, fi1.Size(), relPath, pages)
		if errors.Is(err, errPagesDamaged) {
			extents, contentHash, err = b.stagePages(ctx, f, fi1.Size(), relPath, pages)
		}
		if err == nil {
			err = checkStable()
		}
	} else {
		extents, contentHash, err = b.stage(ctx, f, fi1.Size(), relPath, checkStable, nil)
	}
	if err != nil {
		return nil, "", 0, 0, err
	}
	return extents, contentHash, fi1.Size(), fi1.ModTime().UnixNano(), nil
}

// has reports whether the vault has a blob, or will have it once the packs so far are uploaded.
func (b *packBatcher) has(hashHex string) bool {
	return b.inCurPack[hashHex] || b.isBlobInFlight(hashHex) || b.sink.CanDedupBlob(hashHex)
}

func (b *packBatcher) seal(h [32]byte, chunk []byte, relPath string) (enc []byte, flags uint8, err error) {
	mode := b.cfg.Compression
	if len(chunk) > cdcMaxChunk || !crypto.ShouldTryCompress(filepath.Base(relPath), len(chunk)) {
		mode = crypto.CompressionOff
	}
	return crypto.EncryptBlobWithMode(b.cfg.MasterKey, h, chunk, mode)
}

// stage stages the size bytes of r, which it reads from start to end. checkStable, if any, tells
// afterwards whether they belong together. onData is passed to streamFileChunks.
func (b *packBatcher) stage(ctx context.Context, r io.ReaderAt, size int64, relPath string, checkStable func() error, onData func(off int64, data []byte) error) (extents []hsync.ExtentRef, contentHash string, err error) {
	_, _, maxSz, _, _ := cdcParams(b.cfg.ChunkSize)
	isMultiChunk := size > int64(maxSz)

	type pendingChunk struct {
		hashHex string
		raw     []byte
		rawLen  int64
		enc     []byte
		flags   uint8
	}
	var buffered []pendingChunk

	if err := streamFileChunks(ctx, r, size, b.cfg.ChunkSize, onData, func(fileOff int64, chunk []byte) error {
		n := len(chunk)
		h := crypto.HashBytes(chunk)
		hHex := crypto.HashHex(h)
		extents = append(extents, hsync.ExtentRef{
			FileOffset: fileOff,
			Length:     int64(n),
			BlobHash:   hHex,
		})

		alreadyHave := b.has(hHex)
		if !alreadyHave {
			for _, pc := range buffered {
				if pc.hashHex == hHex {
					alreadyHave = true
					break
				}
			}
		}

		if alreadyHave {
			b.dedupSavedBytes += int64(n)
			return nil
		}

		enc, flags, eerr := b.seal(h, chunk, relPath)
		if eerr != nil {
			return eerr
		}
		if !isMultiChunk && checkStable != nil {
			var rawCopy []byte
			if b.blobCache != nil {
				rawCopy = make([]byte, n)
				copy(rawCopy, chunk)
			}
			buffered = append(buffered, pendingChunk{hashHex: hHex, raw: rawCopy, enc: enc, flags: flags, rawLen: int64(n)})
			return nil
		}
		var rawForCache []byte
		if b.blobCache != nil {
			rawForCache = make([]byte, n)
			copy(rawForCache, chunk)
		}
		return b.appendEncryptedChunk(ctx, hHex, rawForCache, int64(n), enc, flags)
	}); err != nil {
		return nil, "", err
	}

	if checkStable != nil {
		if err := checkStable(); err != nil {
			return nil, "", err
		}
	}

	for _, pc := range buffered {
		if err := b.appendEncryptedChunk(ctx, pc.hashHex, pc.raw, pc.rawLen, pc.enc, pc.flags); err != nil {
			return nil, "", err
		}
	}
	return extents, hsync.ContentFingerprint(meta.KindFile, size, "", extents), nil
}

func (b *packBatcher) appendEncryptedChunk(ctx context.Context, hashHex string, raw []byte, rawLen int64, enc []byte, flags uint8) error {
	b.ensurePackLocked()
	if b.curBuf.Len() > 0 && int64(b.curBuf.Len()+len(enc)) > b.cfg.TargetPackSize+64*1024 {
		if err := b.enqueueCurPack(ctx); err != nil {
			return err
		}
		b.ensurePackLocked()
	}
	off := int64(b.curBuf.Len())
	b.curBuf.Write(enc)
	b.curBlobs = append(b.curBlobs, hsync.BlobRecord{
		Hash:       hashHex,
		PackID:     b.curPackID,
		PackOffset: off,
		EncLen:     int64(len(enc)),
		RawLen:     rawLen,
		Flags:      flags,
	})
	b.inCurPack[hashHex] = true
	if b.curPackSeq > b.lastTouchedSeq {
		b.lastTouchedSeq = b.curPackSeq
	}
	if b.blobCache != nil && len(raw) > 0 {
		b.blobCache.Put(hashHex, raw)
	}

	const maxBlobsPerPack = 16384
	if int64(b.curBuf.Len()) >= b.cfg.TargetPackSize || len(b.curBlobs) >= maxBlobsPerPack {
		return b.enqueueCurPack(ctx)
	}
	return nil
}

// enqueueCurPack hands the current sealed pack buffer to the bounded async uploader pool.
func (b *packBatcher) enqueueCurPack(ctx context.Context) error {
	if err := b.drainReady(); err != nil {
		return err
	}
	if b.curBuf.Len() == 0 {
		return nil
	}

	// Acquire bounded upload slot (backpressure keeps peak heap bounded at <= 3 packs).
	select {
	case b.sem <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := b.drainReady(); err != nil {
		<-b.sem
		return err
	}

	packID := b.curPackID
	packSeq := b.curPackSeq
	// Trim payload to exact length if buffer over-grew by doubling, preventing 2x peak RSS spikes.
	rawBytes := b.curBuf.Bytes()
	var payload []byte
	if cap(rawBytes) > len(rawBytes)+len(rawBytes)/4 {
		payload = make([]byte, len(rawBytes))
		copy(payload, rawBytes)
	} else {
		payload = rawBytes
	}
	blobs := b.curBlobs
	createdNS := b.cfg.NowFn().UnixNano()
	originDev := b.sink.DeviceID()

	// Hand ownership of payload & blobs to the uploader goroutine; start fresh buffer.
	b.curPackID = ""
	b.curPackSeq = 0
	b.curBuf = bytes.Buffer{}
	b.curBlobs = nil
	b.inCurPack = make(map[string]bool)

	b.mu.Lock()
	if b.upCtx == nil {
		b.upCtx, b.upCancel = context.WithCancel(ctx)
	}
	uctx := b.upCtx
	b.inFlight++
	for _, br := range blobs {
		b.inFlightBlob[br.Hash]++
	}
	b.mu.Unlock()

	b.wg.Add(1)
	go func() {
		defer b.wg.Done()
		defer func() { <-b.sem }()

		rid, err := b.backend.PutPack(uctx, packID, payload)
		b.mu.Lock()
		defer b.mu.Unlock()
		b.inFlight--
		if err != nil {
			if b.asyncErr == nil {
				b.asyncErr = fmt.Errorf("upload pack %s: %w", packID, err)
				if b.upCancel != nil {
					b.upCancel()
				}
			}
			return
		}
		for i := range blobs {
			blobs[i].RemoteID = rid
		}
		size := int64(len(payload))
		payload = nil // release ciphertext buffer immediately upon PutPack completion
		b.ready = append(b.ready, readyPack{
			seq: packSeq,
			rec: hsync.PackRecord{
				PackID:       packID,
				RemoteID:     rid,
				Size:         size,
				BlobCount:    len(blobs),
				CreatedNS:    createdNS,
				OriginDevice: originDev,
				Blobs:        blobs,
			},
		})
	}()
	return nil
}

// Flush uploads any staged encrypted blobs, waits for all in-flight pack uploads to complete,
// registers every pack with its sink, and invokes onFlushed once durable.
func (b *packBatcher) Flush(ctx context.Context) error {
	enqErr := b.enqueueCurPack(ctx)
	b.wg.Wait()
	b.mu.Lock()
	cancel := b.upCancel
	b.upCtx = nil
	b.upCancel = nil
	b.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	drainErr := b.drainReady()
	if enqErr != nil || drainErr != nil {
		b.whenDurable = nil
		if enqErr != nil {
			return enqErr
		}
		return drainErr
	}
	b.runDurable(math.MaxUint64)
	if b.onFlushed != nil {
		if err := b.onFlushed(); err != nil {
			return err
		}
	}
	return nil
}

// blobFetcher fills files from (1) the local blob cache, (2) zero-bandwidth copies of existing
// local baseline files, and (3) pack-coalesced concurrent cloud range downloads. See writeFiles.
type blobFetcher struct {
	masterKey    [32]byte
	backend      store.Backend
	blobCache    *localBlobCache
	maxDownloads int
	downBytes    atomic.Int64
}

func newBlobFetcher(masterKey [32]byte, backend store.Backend, cache *localBlobCache, maxDownloads int) *blobFetcher {
	if maxDownloads <= 0 {
		maxDownloads = 4
	}
	return &blobFetcher{
		masterKey:    masterKey,
		backend:      backend,
		blobCache:    cache,
		maxDownloads: maxDownloads,
	}
}

func (f *blobFetcher) DownloadedBytes() int64 { return f.downBytes.Load() }

func readVerifiedLocalBlob(loc localBlobLoc, expectedHash string) ([]byte, bool) {
	fp, err := openShared(loc.AbsPath)
	if err != nil {
		return nil, false
	}
	defer fp.Close()
	buf := make([]byte, loc.Length)
	if _, err := fp.ReadAt(buf, loc.Offset); err != nil {
		return nil, false
	}
	if crypto.HashHex(crypto.HashBytes(buf)) != expectedHash {
		return nil, false
	}
	return buf, true
}
