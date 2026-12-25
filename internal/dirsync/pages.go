package dirsync

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"log"
	"slices"
	"sort"
	"sync/atomic"

	"github.com/zeebo/blake3"

	"github.com/wspl/hollow/internal/crypto"
	hsync "github.com/wspl/hollow/internal/sync"
)

// A database or a disk image changes in many small places. Uploading every chunk that contains a
// change costs many times the size of the changes, so backups remember the hash of every 4 KiB page
// of such files, upload only pages that have changed, up to 64 together in a blob, and refer to the
// parts of the old blobs that are still valid.
const (
	pageSize     = 4096
	segmentPages = 64 // pages are compared, and their hashes stored, in segments
	segmentSize  = segmentPages * pageSize
	pageHashSize = 16

	// What a file still uses of a blob is uploaded again once it is less than this part of it.
	// Otherwise a restore would mostly download data that is not needed anymore.
	minBlobUse = 0.25

	// Blobs smaller than smallBlob are put together once a file has more than maxSmallBlobs of them.
	// Without this, a log that grows by a line an hour would need a request for every hour.
	smallBlob     = 64 << 10
	maxSmallBlobs = 16

	// A restore needs a request for every range of a pack. Ranges smaller than smallRange take longer
	// to ask for than to download. A file may have maxSmallRanges of them, and one more for every
	// smallRangeStep of its size. The smallest of those beyond that are uploaded again, next to each
	// other and to the changes, but in one backup at most 1/repackShare of the file, and at most
	// repackBudget of all files.
	smallRange     = 1 << 20
	maxSmallRanges = 32
	smallRangeStep = 8 << 20
	repackShare    = 32
	repackBudget   = 256 << 20

	// pageSumPrefix marks the checksum of a file as one made by pageSum.
	pageSumPrefix = "p1:"
)

// errPagesDamaged means that the stored page hashes are not those of the last backup of the file.
var errPagesDamaged = errors.New("stored page hashes are damaged")

// pageRow has the hashes of the pages of a segment. The hash of a page that is zero is zero.
type pageRow struct {
	seg    int64
	hashes []byte
}

// pageSum is the checksum of a file: that of its size and the hashes of all segments that are not zero.
type pageSum struct{ h *blake3.Hasher }

func newPageSum(size int64) pageSum {
	s := pageSum{blake3.New()}
	_, _ = s.h.Write(binary.LittleEndian.AppendUint64([]byte("hollow-pages-v1"), uint64(size)))
	return s
}

func (s pageSum) add(seg int64, hashes []byte) {
	if isAllZero(hashes) {
		return
	}
	var n [8]byte
	binary.LittleEndian.PutUint64(n[:], uint64(seg))
	_, _ = s.h.Write(n[:])
	_, _ = s.h.Write(hashes)
}

func (s pageSum) String() string {
	return pageSumPrefix + hex.EncodeToString(s.h.Sum(nil))
}

// hashPages writes the hashes of the pages of a segment to dst.
func hashPages(dst, segment []byte) []byte {
	dst = dst[:0]
	var zero [pageHashSize]byte
	for page := range slices.Chunk(segment, pageSize) {
		if isAllZero(page) {
			dst = append(dst, zero[:]...)
			continue
		}
		h := blake3.Sum256(page)
		dst = append(dst, h[:pageHashSize]...)
	}
	return dst
}

// eachSegment calls fn, in order, for all segments of r that are not entirely in holes. Its
// arguments are valid until it returns.
func eachSegment(ctx context.Context, r io.ReaderAt, size int64, fn func(seg int64, data []byte) error) error {
	buf := make([]byte, segmentSize)
	next := int64(0)
	for _, sp := range dataSpans(r, size) {
		for seg := max(next, sp.Offset/segmentSize); seg*segmentSize < sp.Offset+sp.Length; seg++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			data := buf[:min(segmentSize, size-seg*segmentSize)]
			if err := readFull(r, data, seg*segmentSize); err != nil {
				return err
			}
			if err := fn(seg, data); err != nil {
				return err
			}
			next = seg + 1
		}
	}
	return nil
}

// sumPages computes the checksum of r.
func sumPages(ctx context.Context, r io.ReaderAt, size int64) (string, error) {
	sum := newPageSum(size)
	var hashes []byte
	err := eachSegment(ctx, r, size, func(seg int64, data []byte) error {
		hashes = hashPages(hashes, data)
		sum.add(seg, hashes)
		return nil
	})
	return sum.String(), err
}

// pageCollector makes segments of data that arrives in order but in any pieces. What is left out is zero.
type pageCollector struct {
	size   int64
	seg    int64
	buf    []byte
	used   bool
	hashes []byte
	emit   func(seg int64, hashes []byte) error
}

func (c *pageCollector) add(off int64, p []byte) error {
	for len(p) > 0 {
		if seg := off / segmentSize; seg != c.seg || c.buf == nil {
			if err := c.flush(); err != nil {
				return err
			}
			if c.buf == nil {
				c.buf = make([]byte, segmentSize)
			}
			clear(c.buf)
			c.seg = seg
		}
		n := copy(c.buf[off%segmentSize:], p)
		c.used = true
		p, off = p[n:], off+int64(n)
	}
	return nil
}

func (c *pageCollector) flush() error {
	if !c.used {
		return nil
	}
	c.used = false
	c.hashes = hashPages(c.hashes, c.buf[:min(segmentSize, c.size-c.seg*segmentSize)])
	return c.emit(c.seg, c.hashes)
}

// pageBase is the last backup of a file: what is stored where, and the hashes of its pages.
type pageBase struct {
	extents []hsync.ExtentRef
	rawLen  map[string]int64 // of the blobs
	size    int64
	sum     string
	load    func(from int64) ([]pageRow, error) // the next rows with seg >= from; none at the end
}

// newPageBase returns nil if the extents make no sense.
func newPageBase(extents []hsync.ExtentRef, rawLen map[string]int64, size int64, sum string, load func(from int64) ([]pageRow, error)) *pageBase {
	var end int64
	for _, ex := range extents {
		if ex.FileOffset < end || ex.Length <= 0 || ex.BlobOffset < 0 || ex.BlobOffset+ex.Length > rawLen[ex.BlobHash] {
			return nil
		}
		end = ex.FileOffset + ex.Length
	}
	if end > size {
		return nil
	}
	return &pageBase{extents: extents, rawLen: rawLen, size: size, sum: sum, load: load}
}

// fits reports whether all extents are in segments that have data. Up to v0.5.4, both sides of a hole
// could be stored as if they were next to each other, and what came after the hole was in the wrong place.
func (p *pageBase) fits(data []dataSpan) bool {
	i := 0
	for _, ex := range p.extents {
		for i < len(data) && data[i].end() <= ex.FileOffset {
			i++
		}
		if i == len(data) || ex.FileOffset < data[i].Offset || ex.FileOffset+ex.Length > data[i].end() {
			return false
		}
	}
	return true
}

// repackLimits tells how many small ranges a file can have, and how small these are.
type repackLimits struct{ maxRanges, small int64 }

func (c *Config) repackLimits() repackLimits {
	// If whole packs were small ranges, uploading them again would never end.
	return repackLimits{c.maxSmallRanges, min(smallRange, c.TargetPackSize/2)}
}

// blobPlace is where a blob is in the cloud.
type blobPlace struct {
	pack       string
	start, end int64
}

// usable returns the blobs that can be referred to again: those that the vault has, of which enough
// is in use, that are not too small, and that are not scattered over too many places.
func (pages *filePages) usable() map[string]bool {
	p := pages.base
	used := make(map[string]int64, len(p.rawLen))
	small := 0
	for _, ex := range p.extents {
		if used[ex.BlobHash] == 0 && p.rawLen[ex.BlobHash] < smallBlob {
			small++
		}
		used[ex.BlobHash] += ex.Length
	}
	ok := make(map[string]bool, len(used))
	places := make(map[string]blobPlace, len(used))
	for hash, n := range used {
		size := p.rawLen[hash]
		if float64(n) >= minBlobUse*float64(size) && (size >= smallBlob || small <= maxSmallBlobs) {
			places[hash], ok[hash] = pages.locate(hash)
		}
	}
	for _, r := range pages.scattered(used, ok, places) {
		for _, hash := range r.blobs {
			ok[hash] = false
		}
	}
	return ok
}

// packRange is a part of a pack that a restore downloads with one request.
type packRange struct {
	blobPlace
	blobs []string
	used  int64
}

// scattered returns the ranges that are to be uploaded again, and takes them from the budget.
func (pages *filePages) scattered(used map[string]int64, ok map[string]bool, places map[string]blobPlace) []packRange {
	hashes := make([]string, 0, len(ok))
	for hash, use := range ok {
		if use {
			hashes = append(hashes, hash)
		}
	}
	sort.Slice(hashes, func(i, j int) bool {
		a, b := places[hashes[i]], places[hashes[j]]
		if a.pack != b.pack {
			return a.pack < b.pack
		}
		return a.start < b.start
	})
	var ranges []packRange
	for _, hash := range hashes {
		at := places[hash]
		if n := len(ranges); n > 0 && ranges[n-1].pack == at.pack && at.start-ranges[n-1].end <= fetchMaxGap {
			r := &ranges[n-1]
			r.end = max(r.end, at.end)
			r.blobs = append(r.blobs, hash)
			r.used += used[hash]
			continue
		}
		ranges = append(ranges, packRange{at, []string{hash}, used[hash]})
	}
	ranges = slices.DeleteFunc(ranges, func(r packRange) bool { return r.end-r.start >= pages.small })
	sort.Slice(ranges, func(i, j int) bool {
		a, b := &ranges[i], &ranges[j]
		return a.used < b.used || a.used == b.used && a.blobs[0] < b.blobs[0]
	})

	excess := int64(len(ranges)) - pages.maxRanges - pages.base.size/smallRangeStep
	if excess <= 0 {
		return nil
	}
	left := min(max(pages.base.size/repackShare, smallRange), *pages.budget/2)
	n := 0
	for n < len(ranges) && int64(n) <= excess && ranges[n].used <= left { // one more, for the range they become
		left -= ranges[n].used
		n++
	}
	if n < 2 {
		return nil
	}
	for _, r := range ranges[:n] {
		*pages.budget -= r.used
	}
	return ranges[:n]
}

// filePages carries the pages of a file through StageFile and StageDatabase.
type filePages struct {
	base  *pageBase // nil: nothing is known about the file
	all   bool      // put needs all segments, not only those that differ from the base
	reset func() error
	put   func(seg int64, hashes []byte) error

	repackLimits
	locate func(hash string) (blobPlace, bool)
	budget *int64 // what can still be uploaded again in this scan

	// Results
	rawLen      map[string]int64
	fingerprint string // without a base: what the content hash was before there were pages
}

// stagePages stages r like stage, but only the pages that are not in the base. The content hash is
// a pageSum. After errPagesDamaged the base is gone, and it can be called again.
func (b *packBatcher) stagePages(ctx context.Context, r io.ReaderAt, size int64, relPath string, pages *filePages) ([]hsync.ExtentRef, string, error) {
	pages.rawLen = make(map[string]int64)
	if err := pages.reset(); err != nil {
		return nil, "", err
	}
	sum := newPageSum(size)
	if pages.base == nil {
		c := &pageCollector{size: size, emit: func(seg int64, hashes []byte) error {
			sum.add(seg, hashes)
			return pages.put(seg, hashes)
		}}
		exts, fingerprint, err := b.stage(ctx, r, size, relPath, nil, c.add)
		if err == nil {
			err = c.flush()
		}
		if err != nil {
			return nil, "", err
		}
		pages.fingerprint = fingerprint
		for _, ex := range exts {
			pages.rawLen[ex.BlobHash] = ex.Length
		}
		return exts, sum.String(), nil
	}

	st := &patchStage{ctx: ctx, b: b, relPath: relPath, size: size, pages: pages, base: pages.base, baseSum: newPageSum(pages.base.size)}
	st.usable = pages.usable()
	again := blake3.Sum256([]byte("hollow-again-v1" + st.base.sum))
	st.again = again[:16]
	st.dense = newChunker(b.cfg.ChunkSize, func(off int64, chunk []byte) error {
		hash, err := st.putBlob(chunk)
		if err == nil {
			st.refer(hsync.ExtentRef{FileOffset: off, Length: int64(len(chunk)), BlobHash: hash})
		}
		return err
	})
	st.dense.zero = func(off, n int64) { st.zeros = append(st.zeros, dataSpan{off, n}) }
	var hashes []byte
	err := eachSegment(ctx, r, size, func(seg int64, data []byte) error {
		hashes = hashPages(hashes, data)
		sum.add(seg, hashes)
		return st.segment(seg, data, hashes)
	})
	if err != nil {
		return nil, "", err
	}
	exts, err := st.finish()
	if err != nil {
		if errors.Is(err, errPagesDamaged) {
			pages.base = nil
		}
		return nil, "", err
	}
	return exts, sum.String(), nil
}

// patchStage stages the changes of one file.
type patchStage struct {
	ctx     context.Context
	b       *packBatcher
	relPath string
	size    int64
	pages   *filePages

	base     *pageBase
	baseSum  pageSum    // of the stored hashes seen so far
	baseData []dataSpan // their segments
	rows     []pageRow
	nextRow  int64
	rowsDone bool
	next     int // extent of the base where the next page starts, or a later one
	usable   map[string]bool

	extents []hsync.ExtentRef
	dense   *chunker          // areas where almost everything has changed
	patch   []byte            // changed pages that wait for a blob
	patched []hsync.ExtentRef // where they belong
	moved   bool              // some of them have not changed
	data    []dataSpan        // all pages that are not zero
	zeros   []dataSpan        // parts of them that are, and are in no blob

	// again ends every blob with pages that were uploaded before. The same pages could have been a
	// blob already, and the new one would be taken for that one and stay where it was.
	again []byte
}

func (st *patchStage) segment(seg int64, data, hashes []byte) error {
	old, err := st.oldHashes(seg)
	if err != nil {
		return err
	}
	if st.pages.all || !bytes.Equal(old, hashes) && !(isAllZero(old) && isAllZero(hashes)) {
		if err := st.pages.put(seg, hashes); err != nil {
			return err
		}
	}
	used, changed := 0, 0
	for i := 0; i < len(hashes); i += pageHashSize {
		if h := hashes[i : i+pageHashSize]; !isAllZero(h) {
			used++
			at := seg*segmentSize + int64(i/pageHashSize*pageSize)
			if n := len(st.data); n > 0 && st.data[n-1].end() == at {
				st.data[n-1].Length += pageSize
			} else {
				st.data = append(st.data, dataSpan{at, pageSize})
			}
			if i >= len(old) || !bytes.Equal(old[i:i+pageHashSize], h) {
				changed++
			}
		}
	}
	off := seg * segmentSize
	if changed*4 > used*3 {
		// New data, or data that has moved. The vault may have its chunks.
		return st.dense.add(off, data)
	}
	if err := st.dense.flush(); err != nil {
		return err
	}
	for i := 0; i < len(hashes); i += pageHashSize {
		h := hashes[i : i+pageHashSize]
		if isAllZero(h) {
			continue
		}
		from := i / pageHashSize * pageSize
		page := data[from:min(from+pageSize, len(data))]
		if i < len(old) && bytes.Equal(old[i:i+pageHashSize], h) {
			if st.keep(off+int64(from), int64(len(page))) {
				st.b.dedupSavedBytes += int64(len(page))
				continue
			}
			st.moved = true
			st.b.repackedBytes += int64(len(page))
		}
		st.patched = append(st.patched, hsync.ExtentRef{FileOffset: off + int64(from), Length: int64(len(page)), BlobOffset: int64(len(st.patch))})
		st.patch = append(st.patch, page...)
		if len(st.patch) >= segmentSize {
			if err := st.flushPatch(); err != nil {
				return err
			}
		}
	}
	return nil
}

// oldHashes returns the stored hashes of a segment, which are none if it was zero.
func (st *patchStage) oldHashes(seg int64) ([]byte, error) {
	for {
		if len(st.rows) == 0 && !st.rowsDone {
			rows, err := st.base.load(st.nextRow)
			if err != nil {
				return nil, err
			}
			st.rows, st.rowsDone = rows, len(rows) == 0
			if len(rows) > 0 {
				st.nextRow = rows[len(rows)-1].seg + 1
			}
		}
		if len(st.rows) == 0 || st.rows[0].seg > seg {
			return nil, nil
		}
		row := st.rows[0]
		st.rows = st.rows[1:]
		st.baseSum.add(row.seg, row.hashes)
		if at := row.seg * segmentSize; len(st.baseData) > 0 && st.baseData[len(st.baseData)-1].end() == at {
			st.baseData[len(st.baseData)-1].Length += segmentSize
		} else {
			st.baseData = append(st.baseData, dataSpan{at, segmentSize})
		}
		if row.seg == seg {
			return row.hashes, nil
		}
		// The segment is in a hole now, or beyond the end.
		if err := st.pages.put(row.seg, nil); err != nil {
			return nil, err
		}
	}
}

// keep refers to the blobs that have this part of the file. It does nothing and returns false if
// one of them is not to be used anymore.
func (st *patchStage) keep(off, length int64) bool {
	exts := st.base.extents
	for st.next < len(exts) && exts[st.next].FileOffset+exts[st.next].Length <= off {
		st.next++
	}
	end := off + length
	last := st.next
	for ; last < len(exts) && exts[last].FileOffset < end; last++ {
		if !st.usable[exts[last].BlobHash] {
			return false
		}
	}
	known := off
	for _, ex := range exts[st.next:last] {
		from, to := max(ex.FileOffset, off), min(ex.FileOffset+ex.Length, end)
		if from > known {
			st.zeros = append(st.zeros, dataSpan{known, from - known})
		}
		known = to
		st.pages.rawLen[ex.BlobHash] = st.base.rawLen[ex.BlobHash]
		st.refer(hsync.ExtentRef{
			FileOffset: from,
			Length:     to - from,
			BlobHash:   ex.BlobHash,
			BlobOffset: ex.BlobOffset + from - ex.FileOffset,
		})
	}
	if known == off {
		return false // it has data, so its extents are not complete
	}
	if known < end {
		st.zeros = append(st.zeros, dataSpan{known, end - known})
	}
	return true
}

func (st *patchStage) refer(ex hsync.ExtentRef) {
	st.extents = appendExtent(st.extents, ex)
}

// appendExtent joins ex with the last extent if it continues it.
func appendExtent(exts []hsync.ExtentRef, ex hsync.ExtentRef) []hsync.ExtentRef {
	if n := len(exts); n > 0 {
		if l := &exts[n-1]; l.BlobHash == ex.BlobHash && l.FileOffset+l.Length == ex.FileOffset && l.BlobOffset+l.Length == ex.BlobOffset {
			l.Length += ex.Length
			return exts
		}
	}
	return append(exts, ex)
}

func (st *patchStage) flushPatch() error {
	if len(st.patch) == 0 {
		return nil
	}
	if st.moved {
		st.patch = append(st.patch, st.again...)
		st.moved = false
	}
	hash, err := st.putBlob(st.patch)
	if err != nil {
		return err
	}
	for _, ex := range st.patched {
		ex.BlobHash = hash
		st.refer(ex)
	}
	st.patch, st.patched = st.patch[:0], st.patched[:0]
	return nil
}

// putBlob adds a blob to the current pack unless the vault has it.
func (st *patchStage) putBlob(raw []byte) (string, error) {
	h := crypto.HashBytes(raw)
	hash := crypto.HashHex(h)
	st.pages.rawLen[hash] = int64(len(raw))
	if st.b.has(hash) {
		st.b.dedupSavedBytes += int64(len(raw))
		return hash, nil
	}
	enc, flags, err := st.b.seal(h, raw, st.relPath)
	if err != nil {
		return "", err
	}
	return hash, st.b.appendEncryptedChunk(st.ctx, hash, nil, int64(len(raw)), enc, flags)
}

func (st *patchStage) finish() ([]hsync.ExtentRef, error) {
	if _, err := st.oldHashes(1 << 62); err != nil { // the segments beyond the end
		return nil, err
	}
	if st.baseSum.String() != st.base.sum || !st.base.fits(st.baseData) {
		damagedStates.Add(1)
		log.Printf("dirsync: %s: what is known about its last backup is damaged; storing all of it", st.relPath)
		return nil, errPagesDamaged
	}
	if err := st.dense.flush(); err != nil {
		return nil, err
	}
	if err := st.flushPatch(); err != nil {
		return nil, err
	}
	// Changed pages were referred to when their blob was full, after what follows them in the file.
	sort.Slice(st.extents, func(i, j int) bool { return st.extents[i].FileOffset < st.extents[j].FileOffset })
	var out []hsync.ExtentRef
	for _, ex := range st.extents {
		out = appendExtent(out, ex)
	}
	if !covered(st.data, out, st.zeros, st.size) {
		notCovered(st.relPath)
		return nil, errPagesDamaged
	}
	return out, nil
}

// notCovered is a mistake in this program. Tests make it fatal.
var notCovered = func(relPath string) {
	log.Printf("dirsync: %s: the parts that were stored do not make up the file; storing all of it", relPath)
}

var damagedStates atomic.Int64 // for tests

// covered is the last check before a backup says that it has a file: every page with data is in the
// extents, except for parts that are known to be zero, and nothing is there twice. The content hash is that
// of the file, so without this only a restore would find out.
func covered(data []dataSpan, exts []hsync.ExtentRef, zeros []dataSpan, size int64) bool {
	parts := slices.Clone(zeros)
	for _, ex := range exts {
		parts = append(parts, dataSpan{ex.FileOffset, ex.Length})
	}
	slices.SortFunc(parts, func(a, b dataSpan) int { return cmp.Compare(a.Offset, b.Offset) })
	for i := 1; i < len(parts); i++ {
		if parts[i].Offset < parts[i-1].end() {
			return false
		}
	}
	i := 0
	for _, sp := range data {
		for off, end := sp.Offset, min(sp.end(), size); off < end; {
			for i < len(parts) && parts[i].end() <= off {
				i++
			}
			if i == len(parts) || parts[i].Offset > off {
				return false
			}
			off = parts[i].end()
		}
	}
	return true
}
