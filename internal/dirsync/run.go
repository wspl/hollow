package dirsync

import (
	"context"
	"errors"
	"io"
	"log"
	"os"
	"runtime/debug"
	"slices"
	"sync"
	"time"

	"github.com/wspl/hollow/internal/store"
)

const (
	checkpointInterval = 15 * time.Minute
	rewatchInterval    = time.Minute
	maxRetryDelay      = 30 * time.Second
	maxDeniedDelay     = 5 * time.Minute // when only what needs somebody to change something is left
	idleTrimDelay      = 10 * time.Second
	// Reading a directory may take up at most one part in scanRestFactor+1 of the time.
	scanRestFactor = 5
)

// folderLoop schedules the scans of one folder.
type folderLoop struct {
	fc       FolderConfig
	wake     chan<- struct{}
	view     *diskView
	watch    io.Closer
	matcher  *folderIgnoreMatcher // rules the watch was started with
	outdated bool                 // they have changed since

	mu      sync.Mutex
	dirtyAt time.Time // first event since the last scan began
	lost    error

	nextRecent time.Time // next look at files that change without an event
	lastScan   time.Time
	lastFull   time.Time
	readCost   time.Duration
	retryAt    time.Time // for files that were just written, locked, or edited while syncing
	retryDelay time.Duration
	rewatchAt  time.Time

	paused    string // why the last pass left this folder out
	pausedAs  string // rootState then
	nextCheck time.Time
}

// markDirty schedules a scan.
func (f *folderLoop) markDirty() {
	f.mu.Lock()
	first := f.dirtyAt.IsZero()
	if first {
		f.dirtyAt = time.Now()
	}
	f.mu.Unlock()
	if first {
		f.poke()
	}
}

func (f *folderLoop) poke() {
	select {
	case f.wake <- struct{}{}:
	default:
	}
}

// startWatch subscribes to file events. Hooks may depend on running regularly, so folders that
// have some keep being scanned on the clock.
func (f *folderLoop) startWatch(watch func(string, watchHandler) (io.Closer, error)) error {
	if f.fc.PreHook != "" || f.fc.PostHook != "" {
		return errNoFileEvents
	}
	if _, err := os.Stat(f.fc.LocalDir); err != nil {
		return err
	}
	if f.fc.Mode == ModeBidirectional {
		f.view = newDiskView(f.fc.LocalDir)
	}
	f.matcher = loadFolderIgnoreMatcher(f.fc)
	view, matcher := f.view, f.matcher
	w, err := watch(f.fc.LocalDir, watchHandler{
		changed: func(rel string, recursive bool) {
			if view != nil {
				view.mark(rel, recursive)
			}
			f.markDirty()
		},
		skip: func(rel string) bool { return ignoredPath(matcher, rel) },
		lost: func(err error) {
			f.mu.Lock()
			f.lost = err
			f.mu.Unlock()
			f.poke()
		},
	})
	if err != nil {
		f.view = nil
		return err
	}
	f.watch = w
	return nil
}

func (f *folderLoop) stopWatch() {
	if f.watch != nil {
		_ = f.watch.Close()
	}
	f.watch, f.view = nil, nil
	f.mu.Lock()
	f.lost = nil
	f.mu.Unlock()
}

// rested returns when the folder may be scanned again without taking up the machine.
func (f *folderLoop) rested(scanInterval time.Duration) time.Time {
	return f.lastScan.Add(max(scanInterval, scanRestFactor*f.readCost))
}

// nextScan returns when this folder should be scanned next.
func (f *folderLoop) nextScan(cfg *Config, scanInterval, settle time.Duration) time.Time {
	if f.paused != "" {
		return f.retryAt
	}
	rested := f.rested(scanInterval)
	next := f.lastFull.Add(cfg.FullScanInterval)
	if f.watch == nil {
		next = earliest(next, rested)
	}
	f.mu.Lock()
	dirtyAt := f.dirtyAt
	f.mu.Unlock()
	if !dirtyAt.IsZero() {
		at := dirtyAt.Add(settle)
		if at.Before(rested) {
			at = rested
		}
		next = earliest(next, at)
	}
	return earliest(next, f.retryAt)
}

// earliest ignores zero times, which stand for "never".
func earliest(ts ...time.Time) time.Time {
	var out time.Time
	for _, t := range ts {
		if !t.IsZero() && (out.IsZero() || t.Before(out)) {
			out = t
		}
	}
	return out
}

// Run keeps the folders in sync until ctx is canceled. Local changes arrive as file events, remote
// ones by polling. While neither brings anything, it reads no directory, writes nothing, and asks
// the cloud only for changes. Every FullScanInterval it reads the folders completely as well.
func (m *Manager) Run(ctx context.Context, opts SyncOptions, onSync func(*SyncReport)) error {
	opts.UseQuiescence = true
	report := func(rep *SyncReport) {
		if onSync != nil && rep != nil {
			onSync(rep)
		}
	}

	scanInterval := min(m.cfg.ScanInterval, m.cfg.SyncInterval)
	pollInterval := m.cfg.SyncInterval
	if lp, ok := m.backend.(store.LocalPoller); ok && lp.PollIsLocal() {
		pollInterval = scanInterval / 4 // no more than a few stat calls
	}
	// A file has to rest for Quiescence before it is uploaded. Looking earlier would find it busy.
	settle := min(m.cfg.Quiescence+20*time.Millisecond, scanInterval)

	m.mu.Lock()
	folders, err := m.selectFoldersLocked(opts)
	for _, fc := range folders {
		if fc.Mode == ModeBidirectional {
			if fs, err := m.folderStateLocked(fc); err == nil {
				_ = fs.openRoot(fc.LocalDir) // a new folder needs its directory before it can be watched
			}
		}
	}
	m.mu.Unlock()
	if err != nil {
		return err
	}
	wake := make(chan struct{}, 1)
	loops := make([]*folderLoop, len(folders))
	for i, fc := range folders {
		loops[i] = &folderLoop{fc: fc, wake: wake, retryDelay: settle}
		if err := loops[i].startWatch(m.cfg.watch); err != nil {
			if !errors.Is(err, errNoFileEvents) {
				loops[i].rewatchAt = time.Now().Add(rewatchInterval)
			}
			log.Printf("dirsync: %s: %v; scanning it every %s instead", fc.LocalDir, err, scanInterval)
		}
		m.attachView(loops[i])
	}

	var background sync.WaitGroup
	sweepCtx, stopSweep := context.WithCancel(ctx)
	background.Add(1)
	go func() {
		defer background.Done()
		m.sweepOwnHeartbeats(sweepCtx)
	}()
	defer func() {
		stopSweep()
		background.Wait()
		for _, f := range loops {
			f.stopWatch()
			m.attachView(f)
		}
		// The time of the last poll decides whether remote packs may still be reused after a
		// restart. It is not worth a write of its own while running.
		m.mu.Lock()
		_ = m.commitLocked(commitOptions{engine: true})
		m.mu.Unlock()
	}()

	started := time.Now()
	for _, f := range loops {
		f.beginScan(started, true)
	}
	rep, err := m.SyncOnce(ctx, opts)
	report(rep)

	var (
		failures       int
		blockedUntil   time.Time       // no pass and no poll before this time
		redo           map[string]bool // folders whose last pass failed
		nextPoll       = started.Add(pollInterval)
		lastCheckpoint = started
		trimAt         = time.Now().Add(idleTrimDelay)
	)
	failed := func(what string, err error) {
		if ctx.Err() != nil {
			return
		}
		delay := min(scanInterval<<min(failures, 10), maxRetryDelay)
		failures++
		blockedUntil = time.Now().Add(delay)
		log.Printf("dirsync: %s warning, next try in %s: %v", what, delay, err)
	}
	if err != nil {
		failed("initial sync", err)
		redo = make(map[string]bool)
		for _, f := range loops {
			redo[f.fc.ID] = true
		}
	} else {
		m.endScans(loops, nil, rep, scanInterval, settle)
	}

	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		next := earliest(nextPoll, trimAt)
		for _, f := range loops {
			next = earliest(next, f.nextScan(&m.cfg, scanInterval, settle), f.nextRecent, f.rewatchAt, f.nextCheck)
		}
		if redo != nil || next.Before(blockedUntil) {
			next = blockedUntil
		}
		timer.Reset(time.Until(next))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-wake:
		case <-timer.C:
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		now := time.Now()
		for _, f := range loops {
			f.checkRoot(now, scanInterval)
			m.checkWatch(f, now)
			f.checkRecent(now, scanInterval)
		}
		if now.Before(blockedUntil) {
			continue
		}

		plan := &passPlan{scan: make(map[string]bool), pull: redo != nil}
		for id := range redo {
			plan.scan[id] = true
		}
		if !now.Before(nextPoll) {
			news, err := m.pollCloud(ctx)
			nextPoll = time.Now().Add(pollInterval)
			if err != nil {
				failed("cloud poll", err)
				continue
			}
			plan.pull = plan.pull || news
		}
		for _, f := range loops {
			full := !now.Before(f.lastFull.Add(m.cfg.FullScanInterval))
			if plan.pull && f.fc.Mode == ModeBidirectional || !now.Before(f.nextScan(&m.cfg, scanInterval, settle)) {
				plan.scan[f.fc.ID] = true
			}
			if plan.scan[f.fc.ID] {
				f.beginScan(now, full)
				if full {
					m.unsettle(f)
				}
			}
		}
		if len(plan.scan) > 0 || plan.pull {
			passOpts := opts
			passOpts.ForceSnapshot = false
			passOpts.plan = plan
			m.mu.Lock()
			rep, _, err := m.syncPassLocked(ctx, passOpts)
			m.mu.Unlock()
			trimAt = time.Now().Add(idleTrimDelay)
			if err != nil {
				if reportHasActivity(rep) {
					report(rep)
				}
				failed("sync pass", err)
				redo = plan.scan
				continue
			}
			redo = nil
			m.endScans(loops, plan.scan, rep, scanInterval, settle)
			if reportHasActivity(rep) {
				report(rep)
			}
		}
		failures = 0

		// A compacted checkpoint lets newly joining devices bootstrap fast.
		if now.Sub(lastCheckpoint) >= checkpointInterval {
			lastCheckpoint = now
			if m.eng.CheckpointDue() {
				if _, err := m.WriteCheckpoint(ctx); err != nil && ctx.Err() == nil {
					log.Printf("dirsync: checkpoint warning: %v", err)
				}
			}
		}
		if !trimAt.IsZero() && !now.Before(trimAt) {
			trimAt = time.Time{}
			m.eng.DropCaches()
			debug.FreeOSMemory()
		}
	}
}

// checkRoot looks whether the root of a paused folder has changed, such as after a disk was mounted.
func (f *folderLoop) checkRoot(now time.Time, interval time.Duration) {
	if f.paused == "" || now.Before(f.nextCheck) {
		return
	}
	f.nextCheck = now.Add(interval)
	if s := rootState(f.fc.LocalDir); s != f.pausedAs {
		f.pausedAs, f.retryAt = s, now
	}
}

// pause notes that the last pass left the folder out, or with "" that it took part again.
func (f *folderLoop) pause(reason string, now time.Time, interval time.Duration) {
	was := f.paused
	f.paused = reason
	if reason == "" {
		if was != "" {
			log.Printf("dirsync: %s: %s is back, syncing again", f.fc.ID, f.fc.LocalDir)
			f.nextCheck, f.outdated = time.Time{}, true // needs a new watch
			f.poke()
		}
		return
	}
	if reason != was {
		log.Printf("dirsync: %s is paused: %s", f.fc.ID, reason)
	}
	f.stopWatch()
	f.outdated, f.rewatchAt, f.nextRecent = false, time.Time{}, time.Time{}
	f.pausedAs, f.nextCheck = rootState(f.fc.LocalDir), now.Add(interval)
}

func (f *folderLoop) checkRecent(now time.Time, interval time.Duration) {
	switch {
	case f.view == nil:
		f.nextRecent = time.Time{}
	case !now.Before(f.nextRecent):
		if f.view.checkRecent() {
			f.markDirty()
		}
		f.nextRecent = now.Add(interval)
	}
}

func (f *folderLoop) beginScan(now time.Time, full bool) {
	f.mu.Lock()
	f.dirtyAt = time.Time{} // events from here on are for the next scan
	f.mu.Unlock()
	f.lastScan = now
	f.retryAt = time.Time{}
	if full {
		f.lastFull = now
		if f.view != nil {
			f.view.markAll()
		}
	}
}

// endScans notes for each scanned folder what that cost and whether it has to be repeated.
// A nil map means that all of them were scanned.
func (m *Manager) endScans(loops []*folderLoop, scanned map[string]bool, rep *SyncReport, scanInterval, settle time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	byID := make(map[string]*FolderReport, len(rep.Folders))
	for i := range rep.Folders {
		byID[rep.Folders[i].FolderID] = &rep.Folders[i]
	}
	now := time.Now()
	for _, f := range loops {
		fs, fr := m.states[f.fc.ID], byID[f.fc.ID]
		if scanned != nil && !scanned[f.fc.ID] && (fr == nil || fr.Error == "") {
			continue
		}
		if fr != nil {
			f.pause(fr.Error, now, scanInterval)
		}
		if f.paused != "" {
			if fs != nil {
				fs.view = nil
			}
			f.retryAt = now.Add(f.retryDelay)
			f.retryDelay = min(2*max(f.retryDelay, scanInterval), maxRetryDelay)
			continue
		}
		if f.watch != nil && !slices.Equal(loadFolderIgnoreMatcher(f.fc).patterns, f.matcher.patterns) {
			f.outdated = true
			f.poke()
		}
		if f.fc.Mode == ModeBackup || fs == nil {
			// A backup also looks into files to find databases, so its whole pass counts as reading.
			f.readCost = min(now.Sub(f.lastScan), time.Minute)
		} else {
			f.readCost = fs.readCost
		}
		if fr != nil && fr.resting > 0 {
			f.retryAt = fr.restedAt
			if rested := f.rested(scanInterval); f.retryAt.Before(rested) {
				f.retryAt = rested
			}
		}
		if fr == nil || len(fr.DeferredLocked) == fr.resting && (fs == nil || fs.settled) {
			f.retryDelay = settle
			continue
		}
		longest := maxRetryDelay
		if fr.denied > 0 && len(fr.DeferredLocked) == fr.resting+fr.denied {
			longest = maxDeniedDelay
		}
		f.retryDelay = min(f.retryDelay, longest)
		f.retryAt = earliest(f.retryAt, now.Add(f.retryDelay))
		f.retryDelay = min(2*f.retryDelay, longest)
	}
}

// checkWatch replaces a watch that ended or was started with outdated ignore rules.
func (m *Manager) checkWatch(f *folderLoop, now time.Time) {
	f.mu.Lock()
	lost := f.lost
	f.mu.Unlock()
	switch {
	case lost != nil:
		log.Printf("dirsync: %s: %v; scanning it regularly until events are back", f.fc.LocalDir, lost)
	case f.outdated:
	case f.watch == nil && !f.rewatchAt.IsZero() && !now.Before(f.rewatchAt):
	default:
		return
	}
	f.stopWatch()
	f.outdated, f.rewatchAt = false, time.Time{}
	if err := f.startWatch(m.cfg.watch); err != nil {
		if !errors.Is(err, errNoFileEvents) {
			f.rewatchAt = now.Add(rewatchInterval)
		}
	} else {
		f.markDirty() // whatever happened without a watch
	}
	m.attachView(f)
}

func (m *Manager) attachView(f *folderLoop) {
	if f.fc.Mode != ModeBidirectional {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.state == nil {
		return
	}
	if fs, err := m.folderStateLocked(f.fc); err == nil {
		fs.view = f.view
	}
}

// unsettle makes the next pass compare every projected file with the disk.
func (m *Manager) unsettle(f *folderLoop) {
	m.mu.Lock()
	if fs := m.states[f.fc.ID]; fs != nil {
		fs.settled = false
	}
	m.mu.Unlock()
}

// pollCloud asks whether other devices published something, and shows this one is alive when that
// is due. It writes to disk only if one of the two happened.
func (m *Manager) pollCloud(ctx context.Context) (news bool, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if news, err = m.eng.Poll(ctx); err != nil || news {
		return news, err
	}
	if _, err := m.eng.PublishHeartbeatIfDue(ctx, daemonHeartbeatGap); err != nil {
		return false, err
	}
	return false, m.commitLocked(commitOptions{placed: []string{}})
}

// sweepOwnHeartbeats clears the heartbeats that this device left behind before v0.4.3.
func (m *Manager) sweepOwnHeartbeats(ctx context.Context) {
	for {
		n, err := m.eng.SweepHeartbeats(ctx, m.eng.DeviceID(), 4)
		if n > 0 {
			log.Printf("dirsync: removed %d outdated heartbeats of this device from the cloud", n)
		}
		if err == nil || ctx.Err() != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(10 * time.Minute):
		}
	}
}
