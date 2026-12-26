package vfs

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/meta"
)

const (
	fetchRequests = 48        // at once, when somebody waits for all of them
	fetchBytes    = 128 << 20 // on their way at once
)

// FetchResult says what Fetch has done.
type FetchResult struct {
	Files    int      `json:"files"`
	Bytes    int64    `json:"bytes"`              // of these files
	Fetched  int64    `json:"fetched"`            // of them; the others were there already
	LeftOut  int64    `json:"left_out,omitempty"` // of them, because the cache is too small
	Missing  int      `json:"missing,omitempty"`  // paths that do not exist
	Examples []string `json:"examples,omitempty"` // of these
}

// Fetch downloads files and everything in directories into the cache on the disk, so that nobody has to wait
// for them later. They can be evicted like everything else there.
func (f *FS) Fetch(ctx context.Context, paths []string) (res FetchResult, err error) {
	if err := f.awaitIndex(); err != nil {
		return res, err
	}
	seen := make(map[string]struct{})
	var blobs []meta.Blob
	for _, p := range paths {
		if ctx.Err() != nil {
			return res, ctx.Err()
		}
		n, err := f.meta.LookupPath(p)
		if errors.Is(err, meta.ErrNotFound) {
			if res.Missing++; len(res.Examples) < 3 {
				res.Examples = append(res.Examples, p)
			}
			continue
		}
		if err != nil {
			return res, err
		}
		found, files, err := f.meta.SubtreeBlobs(n.Ino)
		if err != nil {
			return res, err
		}
		res.Files += files
		for _, b := range found {
			if _, dup := seen[b.Hash]; dup {
				continue
			}
			seen[b.Hash] = struct{}{}
			res.Bytes += b.RawLen
			if !f.cache.OnDisk(b.Hash) {
				blobs = append(blobs, b)
			}
		}
	}
	var size int64
	for _, b := range blobs {
		size += b.RawLen
	}
	if room := f.cache.MakeRoom(size); room < size { // what was asked for first goes first
		n := 0
		for ; n < len(blobs) && blobs[n].RawLen <= room; n++ {
			room -= blobs[n].RawLen
		}
		blobs = blobs[:n]
	}
	if res.Fetched, err = f.fetchOntoDisk(ctx, blobs); err == nil {
		res.LeftOut = size - res.Fetched
	}
	return res, err
}

// quickestRuns joins blobs to requests. Fewer requests download more that nobody wants, but they are quicker
// if there may only be so many per second.
func (f *FS) quickestRuns(blobs []meta.Blob) []aheadRun {
	perSecond := 1e6
	if b, ok := f.backend.(interface{ RequestsPerSecond() float64 }); ok {
		perSecond = b.RequestsPerSecond()
	}
	var best []aheadRun
	var least float64
	for gap := int64(aheadMaxGap); gap <= aheadMaxRun/2; gap *= 2 {
		runs := aheadRuns(blobs, gap, aheadMaxRun)
		var busy time.Duration // of all connections together
		var size int64
		for i := range runs {
			busy += f.runCost(&runs[i])
			size += runs[i].size()
		}
		const conns = 8 // which can be expected to fill the line
		took := max(busy.Seconds()/fetchRequests, float64(len(runs))/perSecond, float64(size)/f.connSpeed()/conns)
		if best == nil || took < least*0.9 {
			best, least = runs, took
		}
	}
	return best
}

// fetchOntoDisk downloads blobs, and returns how much of them is on the disk now. A gc may move them meanwhile.
func (f *FS) fetchOntoDisk(ctx context.Context, blobs []meta.Blob) (int64, error) {
	size, err := f.fetchFrom(ctx, blobs)
	for try := 0; err != nil && ctx.Err() == nil && try < maxMoves; try++ {
		var left []meta.Blob
		moved := false
		for _, b := range blobs {
			if f.cache.OnDisk(b.Hash) {
				continue
			}
			fresh, ok := f.movedBlob(b)
			moved = moved || ok
			left = append(left, fresh)
		}
		if !moved {
			break
		}
		blobs = left
		var more int64
		more, err = f.fetchFrom(ctx, blobs)
		size += more
	}
	return size, err
}

// fetchFrom downloads blobs with as many requests at once as make sense.
func (f *FS) fetchFrom(ctx context.Context, blobs []meta.Blob) (int64, error) {
	slices.SortFunc(blobs, func(a, b meta.Blob) int {
		return cmp.Or(cmp.Compare(a.PackID, b.PackID), cmp.Compare(a.PackOffset, b.PackOffset))
	})

	var (
		mu     sync.Mutex
		free   = sync.NewCond(&mu)
		onWay  int64
		failed error
		wg     sync.WaitGroup
		done   atomic.Int64
	)
	requests := 0
	defer context.AfterFunc(ctx, func() {
		mu.Lock()
		defer mu.Unlock()
		free.Broadcast()
	})()
	for _, r := range f.quickestRuns(blobs) {
		mu.Lock()
		for ctx.Err() == nil && failed == nil && requests > 0 && (requests >= fetchRequests || onWay+r.size() > fetchBytes) {
			free.Wait()
		}
		if ctx.Err() != nil || failed != nil {
			mu.Unlock()
			break
		}
		requests++
		onWay += r.size()
		mu.Unlock()
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, err := f.fetchFilePackRun(ctx, r.blobs[0].PackID, r.blobs[0].RemoteID, r.blobs, r.start, r.end, cache.KindAhead)
			for _, b := range r.blobs {
				if _, ok := got[b.Hash]; !ok && err == nil {
					err = fmt.Errorf("blob %s of pack %s is damaged", b.Hash, b.PackID)
				} else if ok && f.cache.OnDisk(b.Hash) {
					done.Add(b.RawLen)
				}
			}
			mu.Lock()
			defer mu.Unlock()
			requests--
			onWay -= r.size()
			if failed == nil {
				failed = err
			}
			free.Broadcast()
		}()
	}
	wg.Wait()
	return done.Load(), cmp.Or(ctx.Err(), failed)
}
