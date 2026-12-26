package vfs

import (
	"cmp"
	"context"
	"maps"
	"math"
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
//
// In a tree of small directories, each of them can be in one pack. When reads miss in several directories, in
// several packs, that is about the directory that has them all.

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
	aheadMisses    = 4                // so many are needed for a plan,
	aheadScattered = 3                // in so many packs,
	aheadBranches  = 2                // and in so many of the directories in it, unless they are its own files
	aheadMaxDirs   = 128
	aheadMaxDepth  = 16
)

// aheadRun is a request for missing files that are close to each other in a pack.
type aheadRun struct {
	blobs      []meta.Blob
	start, end int64
	value      int  // twice the logarithm of the files per second
	order      int  // in which they were uploaded
	missed     bool // somebody had to fetch one of the files alone
	begun      bool
}

func (r *aheadRun) size() int64 { return r.end - r.start }

type aheadDir struct {
	ino      int64
	misses   int      // since the last plan
	packs    []string // of these; not more than aheadScattered
	branches []int64  // the directories in it with misses; not more than aheadBranches
	used     time.Time
	credit   time.Duration

	planning bool
	again    time.Time  // no plan before
	ready    bool       // there is a plan
	runs     []aheadRun // the best ones first
	next     int        // those before it have begun
	at       int        // the order of the run that somebody reads
	urgent   *aheadRun  // he reads more than one file of it, so it does not wait until it is earned
}

type aheads struct {
	mu       sync.Mutex
	dirs     map[int64]*aheadDir
	unread   map[string]*aheadDir // blobs that have been fetched, by hash, and for which directory
	plans    atomic.Int32         // directories that have one
	requests int
	bytes    int64
	waiting  bool // for the backend to have time
}

func (a *aheads) reset() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.dirs, a.unread = nil, nil
	a.plans.Store(0)
}

// endPlanLocked forgets the plan for a directory. The next misses are about something else.
func (a *aheads) endPlanLocked(d *aheadDir) {
	if d.ready && a.dirs[d.ino] == d {
		a.plans.Add(-1)
	}
	d.ready, d.runs, d.urgent = false, nil, nil
	d.forget()
}

func (d *aheadDir) forget() { d.misses, d.packs, d.branches = 0, nil, nil }

// aheadHit tells that a small file was read from the cache.
func (f *FS) aheadHit(hash string) {
	a := &f.ahead
	if a.plans.Load() == 0 {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	d := a.unread[hash]
	if d == nil {
		return
	}
	delete(a.unread, hash)
	f.Metrics.PrefetchHits.Add(1)
	d.used = time.Now()
	d.credit = min(d.credit+aheadHitPays*f.roundTrip(), aheadMaxCredit)
	f.spendLocked(d)
}

// aheadMiss tells that a small file has to be fetched, and reports whether there is a plan that others will
// come with. The caller waits for waitFileRunBlob first, because the file may be on its way now.
func (f *FS) aheadMiss(parentIno int64, b meta.Blob) bool {
	if parentIno <= 0 || isSnapIno(parentIno) || isBackupIno(parentIno) || !f.isHighRTT() {
		return false
	}
	chain := make([]int64, 0, aheadMaxDepth) // the directory, the one that has it, and so on
	for ino := parentIno; ino > 0 && len(chain) < aheadMaxDepth; {
		chain = append(chain, ino)
		up, _, err := f.meta.LookupParentOf(ino)
		if err != nil {
			break
		}
		ino = up
	}
	a, now, rtt := &f.ahead, time.Now(), f.roundTrip()
	a.mu.Lock()
	defer a.mu.Unlock()
	for i, ino := range chain {
		d := a.dirLocked(ino, now)
		d.credit = min(d.credit+rtt, aheadMaxCredit)
		if d.ready {
			d.missLocked(b)
			f.spendLocked(d)
			return true
		}
		if d.planning {
			return false
		}
		// Several readers that go through the files in order miss many in one pack, then many in the next.
		if d.misses++; len(d.packs) < aheadScattered && !slices.Contains(d.packs, b.PackID) {
			d.packs = append(d.packs, b.PackID)
		}
		if i > 0 && len(d.branches) < aheadBranches && !slices.Contains(d.branches, chain[i-1]) {
			d.branches = append(d.branches, chain[i-1])
		}
		if d.misses < aheadMisses || len(d.packs) < aheadScattered || i > 0 && len(d.branches) < aheadBranches || now.Before(d.again) {
			continue
		}
		for _, other := range chain { // what these misses have earned is spent once
			if o := a.dirs[other]; o != nil && o != d {
				o.credit = 0
			}
		}
		d.planning = f.goPrefetch(func(context.Context) { f.planAhead(d, i > 0, b) })
		return false
	}
	return false
}

// missLocked looks which request would have brought a file.
func (d *aheadDir) missLocked(b meta.Blob) {
	for i := range d.runs {
		r := &d.runs[i]
		if r.blobs[0].PackID != b.PackID || b.PackOffset < r.start || b.PackOffset >= r.end {
			continue
		}
		d.at = r.order
		if r.missed && !r.begun {
			d.urgent = r
		}
		r.missed = true
		return
	}
}

// bestLocked returns the request to make next, or nil. Of those that are about as good, it is the one that
// was uploaded after what somebody reads: whoever goes through a tree in order needs that next, because it was
// uploaded in that order, too.
func (d *aheadDir) bestLocked() *aheadRun {
	if d.urgent != nil && !d.urgent.begun {
		return d.urgent
	}
	for ; d.next < len(d.runs); d.next++ {
		if !d.runs[d.next].begun {
			break
		}
	}
	if d.next == len(d.runs) {
		return nil
	}
	first := &d.runs[d.next]
	for i := d.next; i < len(d.runs) && d.runs[i].value == first.value; i++ {
		if r := &d.runs[i]; !r.begun && r.order >= d.at {
			return r
		}
	}
	return first
}

// dirLocked returns what is known about a directory that is used now.
func (a *aheads) dirLocked(ino int64, now time.Time) *aheadDir {
	d := a.dirs[ino]
	if d == nil {
		if a.dirs == nil {
			a.dirs, a.unread = make(map[int64]*aheadDir), make(map[string]*aheadDir)
		}
		if len(a.dirs) >= aheadMaxDirs {
			var oldest *aheadDir
			for _, o := range a.dirs {
				if oldest == nil || o.used.Before(oldest.used) {
					oldest = o
				}
			}
			a.endPlanLocked(oldest)
			delete(a.dirs, oldest.ino)
			maps.DeleteFunc(a.unread, func(_ string, o *aheadDir) bool { return o == oldest })
		}
		d = &aheadDir{ino: ino}
		a.dirs[ino] = d
	} else if now.Sub(d.used) > aheadIdle {
		d.credit = 0
		d.forget()
	}
	d.used = now
	return d
}

func (f *FS) runCost(r *aheadRun) time.Duration {
	return f.roundTrip() + time.Duration(float64(r.size())/f.connSpeed()*float64(time.Second))
}

// planAhead looks for all that is missing in a directory, or in the tree below it, after a miss.
func (f *FS) planAhead(d *aheadDir, tree bool, b meta.Blob) {
	begin := time.Now()
	runs := f.missingRuns(d.ino, tree)
	a := &f.ahead
	a.mu.Lock()
	defer a.mu.Unlock()
	d.planning = false
	d.forget()
	d.again = time.Now().Add(max(aheadAgain, 20*time.Since(begin)))
	if a.dirs[d.ino] != d || len(runs) == 0 {
		return
	}
	d.ready, d.runs, d.next, d.at = true, runs, 0, 0
	d.missLocked(b)
	a.plans.Add(1)
	f.spendLocked(d)
}

// missingRuns returns requests for what is missing, the best ones first.
func (f *FS) missingRuns(ino int64, tree bool) []aheadRun {
	blobs, err := f.meta.SmallFileBlobs(ino, tree, smallFileBytes, aheadMaxFiles)
	if err != nil {
		return nil
	}
	blobs = slices.DeleteFunc(blobs, func(b meta.Blob) bool { return b.EncLen <= 0 || f.cache.HasBlob(b.Hash) })
	runs := aheadRuns(blobs, aheadMaxGap, aheadMaxRun)
	for i := range runs {
		runs[i].order = i
		runs[i].value = int(math.Round(2 * math.Log2(float64(len(runs[i].blobs))/f.runCost(&runs[i]).Seconds())))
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
	return slices.Clip(runs[:n])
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
		r := d.bestLocked()
		if r == nil {
			a.endPlanLocked(d)
			return
		}
		if f.runCost(r) > d.credit && r != d.urgent || a.requests >= aheadRequests || a.requests > 0 && a.bytes+r.size() > aheadBytes {
			return
		}
		if b, ok := f.backend.(interface{ Busy() bool }); ok && b.Busy() {
			f.spendLaterLocked()
			return
		}
		r.begun = true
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
				if a.dirs[d.ino] == d {
					a.unread[hash] = d
				}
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
