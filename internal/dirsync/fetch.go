package dirsync

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wspl/hollow/internal/crypto"
	hsync "github.com/wspl/hollow/internal/sync"
)

const (
	// Neighbouring blobs of a pack share one range request; a gap up to fetchMaxGap is cheaper to
	// download than another round trip.
	fetchMaxGap = 256 * 1024
	// Longer ranges are split evenly. Packs are a little larger than 32 MiB, and a third request for
	// the last few KiB would take as long as many MiB.
	fetchMaxSpan = 20 * 1024 * 1024
	// A span takes one slot per started fetchSlot bytes. Small spans therefore overlap many round
	// trips while large ones keep the bytes in memory bounded.
	fetchSlot = 4 * 1024 * 1024

	// Files are downloaded, made durable, and renamed into place in batches of this size.
	placeBatchBytes = 256 * 1024 * 1024
	placeBatchFiles = 4096
	placeWorkers    = 8
)

// filePut is one file being assembled under a temporary name.
type filePut struct {
	tmpPath string
	extents []hsync.ExtentRef
	size    int64
	mode    uint32
	mtimeNS int64
	resume  bool // tmpPath may hold a part of it from an earlier attempt

	mu      sync.Mutex
	created bool
	missing atomic.Int64 // extents still to be written
	done    atomic.Bool  // complete under tmpPath, not necessarily durable
}

func (p *filePut) open() (*os.File, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.created {
		return os.OpenFile(p.tmpPath, os.O_WRONLY, 0)
	}
	f, err := os.OpenFile(p.tmpPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	p.created = true
	spans := make([]struct{ Off, Len int64 }, len(p.extents))
	var end int64
	for i, ex := range p.extents {
		spans[i] = struct{ Off, Len int64 }{Off: ex.FileOffset, Len: ex.Length}
		end = max(end, ex.FileOffset+ex.Length)
	}
	sort.Slice(spans, func(i, j int) bool { return spans[i].Off < spans[j].Off })
	markSparseIfNeeded(f, p.size > 0 && hasSparseGaps(spans, p.size))
	if p.size > end {
		if err := f.Truncate(p.size); err != nil {
			_ = f.Close()
			return nil, err
		}
	}
	return f, nil
}

// adopt reports which extents an earlier attempt has left under tmpPath. That attempt may have been
// killed at any time, or its writes lost in a power cut, so only their hashes count.
func (p *filePut) adopt() []bool {
	have := make([]bool, len(p.extents))
	if fi, err := os.Lstat(p.tmpPath); err != nil {
		return have
	} else if !fi.Mode().IsRegular() || os.Chmod(p.tmpPath, 0o600) != nil || p.size > 0 && os.Truncate(p.tmpPath, p.size) != nil {
		_ = os.Remove(p.tmpPath)
		return have
	}
	p.created = true
	for i, ex := range p.extents { // the hash never fits an extent that is only a part of its blob
		_, have[i] = readVerifiedLocalBlob(localBlobLoc{AbsPath: p.tmpPath, Offset: ex.FileOffset, Length: ex.Length}, ex.BlobHash)
	}
	return have
}

// write writes the parts of a blob that belong into the file. Without any, it only creates the file.
func (p *filePut) write(raw []byte, parts []blobTarget) error {
	f, err := p.open()
	if err != nil {
		return err
	}
	for _, t := range parts {
		if _, err := f.WriteAt(raw[t.ext.BlobOffset:t.ext.BlobOffset+t.ext.Length], t.ext.FileOffset); err != nil {
			_ = f.Close()
			return err
		}
	}
	return f.Close()
}

// finish sets the attributes of a complete file. It stays writable for its owner until it has been
// renamed into place.
func (p *filePut) finish() {
	perm := filePerm(p.mode)
	_ = os.Chmod(p.tmpPath, perm|0o600)
	if p.mtimeNS > 0 {
		mt := time.Unix(0, p.mtimeNS)
		_ = os.Chtimes(p.tmpPath, mt, mt)
	}
	p.done.Store(true)
}

func filePerm(mode uint32) os.FileMode {
	if perm := os.FileMode(mode) & os.ModePerm; perm != 0 {
		return perm
	}
	return 0o644
}

type blobTarget struct {
	put *filePut
	ext hsync.ExtentRef
}

type fetchSpan struct {
	remoteID string
	start    int64
	end      int64
	blobs    []hsync.BlobRecord
}

// mergeSpans groups blobs by pack and joins neighbours into ranges.
func mergeSpans(records []hsync.BlobRecord) []fetchSpan {
	sort.Slice(records, func(i, j int) bool {
		if records[i].RemoteID != records[j].RemoteID {
			return records[i].RemoteID < records[j].RemoteID
		}
		return records[i].PackOffset < records[j].PackOffset
	})
	var spans []fetchSpan
	for len(records) > 0 {
		// One range without larger gaps.
		n, start, end := 0, records[0].PackOffset, records[0].PackOffset
		for n < len(records) && records[n].RemoteID == records[0].RemoteID && (n == 0 || records[n].PackOffset-end <= fetchMaxGap) {
			end = max(end, records[n].PackOffset+records[n].EncLen)
			n++
		}
		parts := (end - start + fetchMaxSpan - 1) / fetchMaxSpan
		size := (end - start + max(parts, 1) - 1) / max(parts, 1)
		for i, br := range records[:n] {
			last := len(spans) - 1
			if i == 0 || br.PackOffset-start >= size {
				start = br.PackOffset
				spans = append(spans, fetchSpan{remoteID: br.RemoteID, start: start})
				last++
			}
			spans[last].end = max(spans[last].end, br.PackOffset+br.EncLen)
			spans[last].blobs = append(spans[last].blobs, br)
		}
		records = records[n:]
	}
	return spans
}

// writeFiles assembles every put under its temporary name. Blobs come from the cache or from files
// already on this machine when possible; the rest is downloaded in merged ranges, in parallel, and
// each blob is verified and written as soon as it arrives. Nothing is durable yet on return.
//
// After an error the puts with done set are complete and may still be used.
func (f *blobFetcher) writeFiles(
	ctx context.Context,
	puts []*filePut,
	lookupBlob func(hash string) (hsync.BlobRecord, bool),
	localSources map[string]localBlobLoc,
) error {
	targets := make(map[string][]blobTarget)
	var records []hsync.BlobRecord
	var empty []*filePut
	adopted := make([][]bool, len(puts))
	if err := parallelEach(ctx, placeWorkers, len(puts), func(i int) error {
		if puts[i].resume {
			adopted[i] = puts[i].adopt()
		}
		return nil
	}); err != nil {
		return err
	}
	for i, p := range puts {
		p.missing.Store(int64(len(p.extents)))
		if len(p.extents) == 0 {
			empty = append(empty, p)
		}
		for j, ex := range p.extents {
			if adopted[i] != nil && adopted[i][j] {
				if p.missing.Add(-1) == 0 {
					p.finish()
				}
				continue
			}
			if _, seen := targets[ex.BlobHash]; !seen {
				br, ok := lookupBlob(ex.BlobHash)
				if !ok {
					return fmt.Errorf("blob %s not found in catalog", ex.BlobHash)
				}
				records = append(records, br)
			}
			targets[ex.BlobHash] = append(targets[ex.BlobHash], blobTarget{put: p, ext: ex})
		}
	}

	deliver := func(hash string, raw []byte) error {
		rest := targets[hash]
		for len(rest) > 0 {
			n := 0 // targets in the same file
			for n < len(rest) && rest[n].put == rest[0].put {
				if ex := rest[n].ext; ex.BlobOffset < 0 || ex.BlobOffset+ex.Length > int64(len(raw)) {
					return fmt.Errorf("blob %s has %d bytes, but %d from %d on are needed", hash, len(raw), ex.Length, ex.BlobOffset)
				}
				n++
			}
			put := rest[0].put
			if err := put.write(raw, rest[:n]); err != nil {
				return err
			}
			if put.missing.Add(int64(-n)) == 0 {
				put.finish()
			}
			rest = rest[n:]
		}
		return nil
	}

	if err := parallelEach(ctx, placeWorkers, len(empty), func(i int) error {
		if err := empty[i].write(nil, nil); err != nil {
			return err
		}
		empty[i].finish()
		return nil
	}); err != nil {
		return err
	}

	remote := make([]bool, len(records))
	if err := parallelEach(ctx, placeWorkers, len(records), func(i int) error {
		hash := records[i].Hash
		raw, ok := f.blobCache.Get(hash)
		if !ok {
			if loc, have := localSources[hash]; have {
				raw, ok = readVerifiedLocalBlob(loc, hash)
			}
		}
		if !ok {
			remote[i] = true
			return nil
		}
		return deliver(hash, raw)
	}); err != nil {
		return err
	}
	var wanted []hsync.BlobRecord
	for i, br := range records {
		if remote[i] {
			wanted = append(wanted, br)
		}
	}
	return f.fetchSpans(ctx, mergeSpans(wanted), deliver)
}

// readFile returns the content of a small file.
func (f *blobFetcher) readFile(ctx context.Context, pe *hsync.ProjectedEntry, lookupBlob func(hash string) (hsync.BlobRecord, bool)) ([]byte, error) {
	var mu sync.Mutex
	blobs := make(map[string][]byte)
	var wanted []hsync.BlobRecord
	for _, ex := range pe.Extents {
		if _, seen := blobs[ex.BlobHash]; seen {
			continue
		}
		raw, ok := f.blobCache.Get(ex.BlobHash)
		blobs[ex.BlobHash] = raw
		if !ok {
			br, ok := lookupBlob(ex.BlobHash)
			if !ok {
				return nil, fmt.Errorf("blob %s not found in catalog", ex.BlobHash)
			}
			wanted = append(wanted, br)
		}
	}
	if err := f.fetchSpans(ctx, mergeSpans(wanted), func(hash string, raw []byte) error {
		f.blobCache.Put(hash, raw) // it is put in place next
		mu.Lock()
		blobs[hash] = bytes.Clone(raw)
		mu.Unlock()
		return nil
	}); err != nil {
		return nil, err
	}
	out := make([]byte, pe.Size)
	for _, ex := range pe.Extents {
		raw := blobs[ex.BlobHash]
		if ex.BlobOffset < 0 || ex.BlobOffset+ex.Length > int64(len(raw)) || ex.FileOffset < 0 || ex.FileOffset+ex.Length > pe.Size {
			return nil, fmt.Errorf("blob %s does not fit", ex.BlobHash)
		}
		copy(out[ex.FileOffset:], raw[ex.BlobOffset:ex.BlobOffset+ex.Length])
	}
	return out, nil
}

// fetchSpans stops starting downloads after the first error, but lets the running ones finish: on
// a shaky connection their files are progress worth keeping.
func (f *blobFetcher) fetchSpans(ctx context.Context, spans []fetchSpan, deliver func(hash string, raw []byte) error) error {
	starting, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	maxSlots := f.maxDownloads * int(fetchMaxSpan/fetchSlot)
	slots := make(chan struct{}, maxSlots)
	var wg sync.WaitGroup
dispatch:
	for _, sp := range spans {
		// Only this goroutine takes slots, so a span can wait for several without a deadlock.
		need := min(int((sp.end-sp.start+fetchSlot-1)/fetchSlot), maxSlots)
		for range need {
			select {
			case slots <- struct{}{}:
			case <-starting.Done():
				break dispatch
			}
		}
		if starting.Err() != nil {
			break
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() {
				for range need {
					<-slots
				}
			}()
			if err := f.fetchSpan(ctx, sp, deliver); err != nil {
				stop(err)
			}
		}()
	}
	wg.Wait()
	return context.Cause(starting)
}

func (f *blobFetcher) fetchSpan(ctx context.Context, sp fetchSpan, deliver func(hash string, raw []byte) error) error {
	enc, err := f.backend.GetRange(ctx, sp.remoteID, sp.start, sp.end-sp.start)
	if err != nil {
		return fmt.Errorf("fetch range %s [%d+%d]: %w", sp.remoteID, sp.start, sp.end-sp.start, err)
	}
	f.downBytes.Add(int64(len(enc)))
	for _, br := range sp.blobs {
		if err := ctx.Err(); err != nil {
			return err
		}
		off := br.PackOffset - sp.start
		if off < 0 || off+br.EncLen > int64(len(enc)) {
			return fmt.Errorf("short cloud range for blob %s", br.Hash)
		}
		h, err := crypto.ParseHashHex(br.Hash)
		if err != nil {
			return err
		}
		raw, err := crypto.DecryptBlob(f.masterKey, h, enc[off:off+br.EncLen], br.RawLen, br.Flags)
		if err != nil {
			return fmt.Errorf("decrypt blob %s: %w", br.Hash, err)
		}
		if crypto.HashHex(crypto.HashBytes(raw)) != br.Hash {
			return fmt.Errorf("integrity mismatch for blob %s", br.Hash)
		}
		if err := deliver(br.Hash, raw); err != nil {
			return err
		}
	}
	return nil
}

// parallelEach calls fn for 0..n-1 from several goroutines and returns the first error.
func parallelEach(ctx context.Context, workers, n int, fn func(i int) error) error {
	if n == 0 {
		return ctx.Err()
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var next atomic.Int64
	var wg sync.WaitGroup
	for range min(workers, n) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				i := int(next.Add(1)) - 1
				if i >= n {
					return
				}
				if err := fn(i); err != nil {
					cancel(err)
				}
			}
		}()
	}
	wg.Wait()
	return context.Cause(ctx)
}

// batchPuts splits n files into runs of at most placeBatchFiles files and about placeBatchBytes.
func batchPuts(n int, maxBytes int64, size func(i int) int64) [][2]int {
	if maxBytes <= 0 {
		maxBytes = placeBatchBytes
	}
	var out [][2]int
	start, bytes := 0, int64(0)
	for i := range n {
		bytes += size(i)
		if i+1-start >= placeBatchFiles || bytes >= maxBytes {
			out = append(out, [2]int{start, i + 1})
			start, bytes = i+1, 0
		}
	}
	if start < n {
		out = append(out, [2]int{start, n})
	}
	return out
}
