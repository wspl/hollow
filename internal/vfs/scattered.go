package vfs

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/meta"
)

// The parts of a file that keeps changing end up in many packs. In a backup of a database,
// neighbouring pages can have changed at very different times: reading 1 MiB can take dozens of
// blobs, each from another pack. One after the other, every one of them costs a round trip.

const (
	scatteredWorkers  = 8
	maxScatteredAhead = 64          // fetches waiting in the queue, and blobs added to it at once
	scatteredRunBytes = 1024 * 1024 // a run of blobs from this size on is worth a prefetch of its own
	// With fewer fetches than this, a request does without the blobs it does not need as a whole.
	minScatteredFetches = 4
)

// blobRun is a range of a pack.
type blobRun struct {
	blobs      []meta.Blob
	start, end int64
	first      int // place of the first of the blobs in the file
}

// blobRuns joins blobs that are close to each other in a pack. The runs are in the order of the blobs.
func blobRuns(blobs []meta.Blob) []blobRun {
	order := make([]int, len(blobs))
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(i, j int) bool {
		a, b := &blobs[order[i]], &blobs[order[j]]
		if a.PackID != b.PackID {
			return a.PackID < b.PackID
		}
		return a.PackOffset < b.PackOffset
	})
	var runs []blobRun
	for _, i := range order {
		b := blobs[i]
		end := b.PackOffset + b.EncLen
		if n := len(runs); n > 0 {
			r := &runs[n-1]
			if r.blobs[0].PackID == b.PackID && b.PackOffset-r.end <= fileRunMaxGapBytes && end-r.start <= fileRunMaxWindowBytes {
				r.blobs = append(r.blobs, b)
				r.end = max(r.end, end)
				r.first = min(r.first, i)
				continue
			}
		}
		runs = append(runs, blobRun{[]meta.Blob{b}, b.PackOffset, end, i})
	}
	sort.Slice(runs, func(i, j int) bool { return runs[i].first < runs[j].first })
	return runs
}

// scatteredFetch is a run that readers already wait for instead of fetching it themselves.
type scatteredFetch struct {
	blobRun
	kind cache.PutKind
	done func()
}

func (f *FS) scatteredFetches(runs []blobRun, kind cache.PutKind) []scatteredFetch {
	fetches := make([]scatteredFetch, len(runs))
	for i, r := range runs {
		fetches[i] = scatteredFetch{r, kind, f.registerFileRunBlobs(r.blobs)}
	}
	return fetches
}

func (f *FS) fetchScattered(ctx context.Context, t scatteredFetch) {
	defer t.done()
	missing := false
	for _, b := range t.blobs {
		missing = missing || !f.cache.HasBlob(b.Hash) // another stream can have been faster
	}
	if missing && ctx.Err() == nil {
		_, _ = f.fetchFilePackRun(ctx, t.blobs[0].PackID, t.blobs[0].RemoteID, t.blobs, t.start, t.end, t.kind)
	}
}

// fetchScatteredOf fetches the small blobs of the extents before end that are not in the cache, all at
// once, if that takes many requests. Whatever fails here is fetched again where it is read.
func (f *FS) fetchScatteredOf(ctx context.Context, exts, all []meta.ExtentWithBlob, end int64, isSequential bool, kind cache.PutKind) {
	missing := f.missingSmallBlobs(exts, all, end, isSequential)
	if len(missing) < minScatteredFetches {
		return
	}
	if runs := blobRuns(missing); len(runs) >= minScatteredFetches {
		f.fetchRuns(ctx, runs, kind)
	}
}

// fetchSmallFile fetches all that is missing of a file of up to wholeFileBytes, unless its blobs are
// mostly parts of other files.
func (f *FS) fetchSmallFile(ctx context.Context, exts []meta.ExtentWithBlob) {
	missing := f.missingSmallBlobs(exts, exts, extentsEndSize(exts), false)
	var size int64
	for _, b := range missing {
		size += b.EncLen
	}
	if size > 0 && size <= 2*wholeFileBytes {
		f.fetchRuns(ctx, blobRuns(missing), cache.KindNormal)
	}
}

func (f *FS) missingSmallBlobs(exts, all []meta.ExtentWithBlob, end int64, isSequential bool) []meta.Blob {
	var missing []meta.Blob
	seen := make(map[string]struct{})
	for _, ex := range exts {
		if ex.FileOffset >= end {
			break
		}
		b := ex.Blob
		if _, dup := seen[b.Hash]; dup || b.RawLen > fileRunMaxBlobRawBytes || b.EncLen <= 0 {
			continue
		}
		seen[b.Hash] = struct{}{}
		if f.cache.HasBlob(b.Hash) || f.isFileRunBlobInFlight(b.Hash) {
			continue
		}
		if isSequential && !b.PartlyUsed && f.streamsWholePack(all, b.PackID) {
			continue
		}
		missing = append(missing, b)
	}
	return missing
}

// fetchRuns fetches the runs at the same time and returns when all are done.
func (f *FS) fetchRuns(ctx context.Context, runs []blobRun, kind cache.PutKind) {
	queue := make(chan scatteredFetch, len(runs))
	for _, t := range f.scatteredFetches(runs, kind) {
		queue <- t
	}
	close(queue)
	var wg sync.WaitGroup
	for range min(scatteredWorkers, len(runs)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for t := range queue {
				f.fetchScattered(ctx, t)
			}
		}()
	}
	wg.Wait()
}

// scatteredQueue has what is fetched ahead of all streams.
type scatteredQueue struct {
	mu      sync.Mutex
	waiting []scatteredFetch
	workers int
}

func (q *scatteredQueue) next() (scatteredFetch, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.waiting) == 0 {
		q.workers--
		return scatteredFetch{}, false
	}
	t := q.waiting[0]
	q.waiting = q.waiting[1:]
	return t, true
}

// prefetchScattered fetches blobs in the background. A stream calls it with a few more blobs for every
// request, so that they share the workers instead of taking one prefetch each.
func (f *FS) prefetchScattered(blobs []meta.Blob, kind cache.PutKind) {
	if len(blobs) == 0 {
		return
	}
	q := &f.scattered
	runs := blobRuns(blobs)
	q.mu.Lock()
	runs = runs[:min(len(runs), max(0, maxScatteredAhead-len(q.waiting)))]
	q.waiting = append(q.waiting, f.scatteredFetches(runs, kind)...)
	start := min(scatteredWorkers-q.workers, len(q.waiting))
	q.workers += start
	q.mu.Unlock()
	for range start {
		work := func(base context.Context) {
			for t, ok := q.next(); ok; t, ok = q.next() {
				ctx, cancel := context.WithTimeout(base, 2*time.Minute)
				f.fetchScattered(ctx, t)
				cancel()
			}
		}
		if !f.goPrefetch(work) { // stopped: only tell those who wait
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			work(ctx)
		}
	}
}
