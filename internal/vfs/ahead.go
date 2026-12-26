package vfs

import (
	"cmp"
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/meta"
)

// The small files of a directory can be spread over many packs, such as those of a cache that several
// machines fill. Read in any order, they take a request each, while one request could bring hundreds.
//
// So each of these reads earns its directory as much time of a connection as the read waits for. That is
// spent on what else is missing in the directory, beginning with the requests that bring the most files per
// second. If nobody reads any of it, the network has been busy for about twice as long as without. A read
// that would have had to wait earns more, because the next ones will not have to either.

const (
	aheadMaxFiles  = 200_000   // in a directory; listing more would take too long
	aheadMaxGap    = 256 << 10 // downloading that much takes a small part of a round trip
	aheadMaxRun    = 8 << 20
	aheadRequests  = 32       // at once, for all directories together
	aheadBytes     = 96 << 20 // on their way at once
	aheadHitPays   = 3        // times what a miss earns
	aheadMaxCredit = time.Minute
	aheadAgain     = 30 * time.Second // between two plans for a directory
	aheadIdle      = 5 * time.Minute  // what a directory has earned is lost after that time
	aheadMisses    = 4                // the last ones, which have to be in
	aheadScattered = 3                // so many packs
	aheadMaxDirs   = 64
)

// aheadRun is a request for missing files that are close to each other in a pack.
type aheadRun struct {
	blobs      []meta.Blob
	start, end int64
	value      float64 // files per second
}

func (r *aheadRun) size() int64 { return r.end - r.start }

type aheadDir struct {
	ino    int64
	last   []string // packs of the last misses
	used   time.Time
	credit time.Duration

	planned time.Time
	ready   bool       // there is a plan
	runs    []aheadRun // the best ones first
	next    int
	unread  map[string]struct{} // blobs that have been fetched for this directory
}

type aheads struct {
	mu       sync.Mutex
	dirs     map[int64]*aheadDir
	plans    atomic.Int32 // directories that have one
	requests int
	bytes    int64
	waiting  bool // for the backend to have time
}

func (a *aheads) reset() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.dirs = nil
	a.plans.Store(0)
}

// endPlanLocked forgets the plan for a directory. The next misses are about something else.
func (a *aheads) endPlanLocked(d *aheadDir) {
	if d.ready && a.dirs[d.ino] == d {
		a.plans.Add(-1)
	}
	d.ready, d.runs, d.last = false, nil, nil
}

// aheadPlans reports whether there is a plan for a directory.
func (f *FS) aheadPlans(parentIno int64) bool {
	if f.ahead.plans.Load() == 0 {
		return false
	}
	f.ahead.mu.Lock()
	defer f.ahead.mu.Unlock()
	d := f.ahead.dirs[parentIno]
	return d != nil && d.ready
}

// aheadHit tells that a small file was read from the cache.
func (f *FS) aheadHit(parentIno int64, hash string) {
	a := &f.ahead
	if a.plans.Load() == 0 {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	d := a.dirs[parentIno]
	if d == nil {
		return
	}
	if _, ok := d.unread[hash]; !ok {
		return
	}
	delete(d.unread, hash)
	f.Metrics.PrefetchHits.Add(1)
	d.used = time.Now()
	d.credit = min(d.credit+aheadHitPays*f.roundTrip(), aheadMaxCredit)
	f.spendLocked(d)
}

// aheadMiss tells that a small file has to be fetched. The caller waits for waitFileRunBlob first, because
// the file may come with others now.
func (f *FS) aheadMiss(parentIno int64, b meta.Blob) {
	if parentIno <= 0 || isSnapIno(parentIno) || isBackupIno(parentIno) || !f.isHighRTT() {
		return
	}
	a, now, rtt := &f.ahead, time.Now(), f.roundTrip()
	a.mu.Lock()
	defer a.mu.Unlock()
	d := a.dirs[parentIno]
	if d == nil {
		if a.dirs == nil {
			a.dirs = make(map[int64]*aheadDir)
		}
		if len(a.dirs) >= aheadMaxDirs {
			var oldest int64
			for ino, o := range a.dirs {
				if oldest == 0 || o.used.Before(a.dirs[oldest].used) {
					oldest = ino
				}
			}
			a.endPlanLocked(a.dirs[oldest])
			delete(a.dirs, oldest)
		}
		d = &aheadDir{ino: parentIno}
		a.dirs[parentIno] = d
	} else if now.Sub(d.used) > aheadIdle {
		d.credit, d.last = 0, nil
	}
	d.used = now
	d.credit = min(d.credit+rtt, aheadMaxCredit)

	if !d.ready {
		d.last = append(d.last, b.PackID)
		d.last = d.last[max(0, len(d.last)-aheadMisses):]
		packs := slices.Compact(slices.Sorted(slices.Values(d.last)))
		if len(d.last) == aheadMisses && len(packs) >= aheadScattered && now.Sub(d.planned) >= aheadAgain {
			d.planned = now
			f.goPrefetch(func(context.Context) { f.planAhead(d) })
		}
		return
	}
	f.spendLocked(d)
}

func (f *FS) runCost(r *aheadRun) time.Duration {
	return f.roundTrip() + time.Duration(float64(r.size())/f.connSpeed()*float64(time.Second))
}

func (f *FS) planAhead(d *aheadDir) {
	blobs, err := f.meta.SmallFileBlobs(d.ino, smallFileBytes, aheadMaxFiles)
	if err != nil || len(blobs) == 0 {
		return
	}
	blobs = slices.DeleteFunc(blobs, func(b meta.Blob) bool { return b.EncLen <= 0 || f.cache.HasBlob(b.Hash) })
	runs := aheadRuns(blobs, aheadMaxGap, aheadMaxRun)
	for i := range runs {
		runs[i].value = float64(len(runs[i].blobs)) / f.runCost(&runs[i]).Seconds()
	}
	slices.SortStableFunc(runs, func(x, y aheadRun) int { return cmp.Compare(y.value, x.value) })
	room, n := f.cache.RoomAhead(), 0
	for ; n < len(runs); n++ {
		for _, b := range runs[n].blobs {
			room -= b.RawLen
		}
		if room < 0 {
			break
		}
	}
	runs = slices.Clip(runs[:n])

	a := &f.ahead
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.dirs[d.ino] != d || len(runs) == 0 {
		return
	}
	if d.unread == nil {
		d.unread = make(map[string]struct{})
	}
	d.ready, d.runs, d.next = true, runs, 0
	a.plans.Add(1)
	f.spendLocked(d)
}

// aheadRuns joins blobs that are close to each other. They are in the order in which they are in the packs.
func aheadRuns(blobs []meta.Blob, maxGap, maxRun int64) []aheadRun {
	var runs []aheadRun
	for _, b := range blobs {
		end := b.PackOffset + b.EncLen
		if n := len(runs); n > 0 {
			r := &runs[n-1]
			if r.blobs[0].PackID == b.PackID && b.PackOffset-r.end <= maxGap && end-r.start <= maxRun {
				r.blobs = append(r.blobs, b)
				r.end = max(r.end, end)
				continue
			}
		}
		runs = append(runs, aheadRun{blobs: []meta.Blob{b}, start: b.PackOffset, end: end})
	}
	return runs
}

// spendLocked begins as many requests as the directory has earned.
func (f *FS) spendLocked(d *aheadDir) {
	a := &f.ahead
	for d.ready {
		if d.next == len(d.runs) {
			a.endPlanLocked(d)
			return
		}
		r := &d.runs[d.next]
		if f.runCost(r) > d.credit || a.requests >= aheadRequests || a.requests > 0 && a.bytes+r.size() > aheadBytes {
			return
		}
		if b, ok := f.backend.(interface{ Busy() bool }); ok && b.Busy() {
			f.spendLaterLocked()
			return
		}
		d.next++
		f.beginRunLocked(d, r)
	}
}

// spendLaterLocked tries again when the readers leave the backend some requests per second.
func (f *FS) spendLaterLocked() {
	a := &f.ahead
	if a.waiting {
		return
	}
	a.waiting = f.goPrefetch(func(ctx context.Context) {
		select {
		case <-time.After(50 * time.Millisecond):
		case <-ctx.Done():
		}
		a.mu.Lock()
		defer a.mu.Unlock()
		a.waiting = false
		if ctx.Err() == nil {
			f.spendAllLocked()
		}
	})
}

func (f *FS) spendAllLocked() {
	for _, d := range f.ahead.dirs {
		f.spendLocked(d)
	}
}

// beginRunLocked starts a request. From now on, readers wait for it instead of fetching its files.
func (f *FS) beginRunLocked(d *aheadDir, r *aheadRun) {
	a := &f.ahead
	missing := make([]meta.Blob, 0, len(r.blobs)) // the others have come one by one
	for _, b := range r.blobs {
		if !f.cache.HasBlob(b.Hash) && !f.isFileRunBlobInFlight(b.Hash) {
			missing = append(missing, b)
		}
	}
	if len(missing) == 0 {
		return
	}
	d.credit -= f.runCost(r)
	size, start, end := r.size(), missing[0].PackOffset, int64(0)
	for _, b := range missing {
		end = max(end, b.PackOffset+b.EncLen)
	}
	a.requests++
	a.bytes += size
	release := f.registerFileRunBlobs(missing)
	fetch := func(base context.Context) {
		ctx, cancel := context.WithTimeout(base, 2*time.Minute)
		defer cancel()
		got, err := f.fetchFilePackRun(ctx, missing[0].PackID, missing[0].RemoteID, missing, start, end, cache.KindAhead)
		a.mu.Lock()
		a.requests--
		a.bytes -= size
		if err != nil {
			a.endPlanLocked(d) // such as after a repack: the plan is about what was there before
		} else {
			f.Metrics.AheadFetches.Add(1)
			for hash := range got {
				d.unread[hash] = struct{}{}
			}
		}
		a.mu.Unlock()
		release()
		a.mu.Lock()
		f.spendAllLocked()
		a.mu.Unlock()
	}
	if !f.goPrefetch(fetch) { // stopped
		a.requests--
		a.bytes -= size
		release()
	}
}
