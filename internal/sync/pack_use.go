package hsync

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/wspl/hollow/internal/store"
)

// OrphanMinAge is how long a pack stays in the vault although nothing uses it. Every upload comes
// before the metadata that names it.
const OrphanMinAge = 72 * time.Hour

const readRetryDelay = 500 * time.Millisecond

// VaultReader finds out which packs of a vault are in use. It remembers what cannot change, so
// reading again costs little more than listing the vault.
type VaultReader struct {
	Backend   store.Backend
	Store     ObjectStore // nil when the backend has only packs and the metadata of drives
	MasterKey [32]byte
	// Self is the drive that asks. Its own list is not read.
	Self *DriveList
	// ReadDrive returns the packs in a metadata snapshot of a drive. It is for drives without a
	// list: v0.5.2 and older did not write one.
	ReadDrive func(ctx context.Context, snapshot string) ([]string, error)
	// Spans, if set, gets all blobs of backup snapshots when they are read.
	Spans *PackSpans

	mu        sync.Mutex
	names     map[string]string   // interned pack IDs
	snapshots map[string]rootUse  // by objectKey
	shards    map[string][]string // by hash
	lists     map[string]*DriveList
	bases     map[string][]string // by the name of the newest file that belongs to the base
}

// objectKey tells versions of an object apart, also on backends that replace it in place.
func objectKey(o CloudObject) string { return o.RemoteID + " " + o.ModTime.String() }

type rootUse struct {
	obj   CloudObject
	snap  *BackupSnapshot // without Entries and Blobs
	packs []string        // of Blobs
}

// PackUse tells what the packs of a vault are used for.
type PackUse struct {
	Backups map[string]bool // named by a backup snapshot
	Drives  []*DriveList
	Devices map[string]bool // known to sync

	unlisted []timeSpan // a drive may have uploaded packs then that no list has
}

type timeSpan struct{ from, to time.Time } // without an end if to is zero

func (s timeSpan) has(t time.Time) bool {
	return !t.Before(s.from) && (s.to.IsZero() || t.Before(s.to))
}

// What VaultReader.Read looks at besides backups and the lists of drives.
type ReadScope struct {
	OldDrives bool // drives without a list
	Devices   bool // packs that sync knows
}

// Outside returns the packs that sync must not remove, although no synced file needs them.
func (u *PackUse) Outside() map[string]bool {
	out := u.DrivesAlone()
	for id := range u.Backups {
		out[id] = true
	}
	return out
}

// DrivesAlone returns the packs of drives that do not take part in sync. Nobody else may move what
// is in them.
func (u *PackUse) DrivesAlone() map[string]bool {
	out := make(map[string]bool)
	for _, d := range u.Drives {
		if d.Synced {
			continue // it says in the journals what it needs
		}
		for _, id := range d.Packs {
			out[id] = true
		}
	}
	return out
}

// All returns every pack that something uses, as far as it was in the scope of the read.
func (u *PackUse) All() map[string]bool {
	out := u.Outside()
	for _, d := range u.Drives {
		for _, id := range d.Packs {
			out[id] = true
		}
	}
	for id := range u.Devices {
		out[id] = true
	}
	return out
}

// Orphans are packs that nothing uses.
type Orphans struct {
	Packs   []PackRef
	Size    int64
	Recent  int // younger than the minimum age
	Unclear int // a drive may have uploaded them since it last said what it uses
}

type PackRef struct {
	PackID   string
	RemoteID string
	Size     int64
}

// Orphans returns the packs among listed that nothing uses. listed must be older than u, which must
// have been read with everything in its scope. known are packs that the caller answers for itself.
func (u *PackUse) Orphans(listed []store.SnapshotInfo, known func(packID string) bool, minAge time.Duration, now time.Time) Orphans {
	used := u.All()
	var out Orphans
	for _, p := range listed {
		id := strings.TrimSuffix(p.Name, ".hpk")
		switch {
		case used[id] || known(id):
		case now.Sub(p.ModTime) < minAge:
			out.Recent++
		case slices.ContainsFunc(u.unlisted, func(s timeSpan) bool { return s.has(p.ModTime) }):
			out.Unclear++
		default:
			out.Packs = append(out.Packs, PackRef{PackID: id, RemoteID: p.RemoteID, Size: p.Size})
			out.Size += p.Size
		}
	}
	return out
}

func (r *VaultReader) init() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.names == nil {
		r.names = make(map[string]string)
		r.snapshots = make(map[string]rootUse)
		r.shards = make(map[string][]string)
		r.lists = make(map[string]*DriveList)
		r.bases = make(map[string][]string)
	}
}

// packsOf returns the distinct packs of blobs. r.mu is held.
func (r *VaultReader) packsOf(blobs map[string]BlobRecord) []string {
	seen := make(map[string]bool)
	var out []string
	for _, b := range blobs {
		if b.PackID == "" {
			continue
		}
		if r.Spans != nil {
			r.Spans.Add(b)
		}
		if seen[b.PackID] {
			continue
		}
		id, ok := r.names[b.PackID]
		if !ok {
			id = strings.Clone(b.PackID)
			r.names[id] = id
		}
		seen[id] = true
		out = append(out, id)
	}
	return out
}

// Read reads the vault. If anything in it cannot be read, that is an error: nobody can tell then
// which packs are still needed.
func (r *VaultReader) Read(ctx context.Context, scope ReadScope) (*PackUse, error) {
	r.init()
	use := &PackUse{Backups: make(map[string]bool)}
	if r.Store != nil {
		if err := r.readBackups(ctx, use); err != nil {
			return nil, err
		}
		if err := r.readLists(ctx, use); err != nil {
			return nil, err
		}
		if scope.Devices {
			// A device that only looks: it publishes nothing.
			eng := NewEngine(EngineConfig{DeviceID: "gc", MasterKey: r.MasterKey}, r.Store)
			if _, err := eng.Pull(ctx); err != nil {
				return nil, fmt.Errorf("read the journals: %w", err)
			}
			use.Devices = make(map[string]bool)
			for _, p := range eng.KnownPacks() {
				use.Devices[p.PackID] = true
			}
		}
	}
	if scope.OldDrives {
		if err := r.readOldDrives(ctx, use); err != nil {
			return nil, err
		}
	}
	return use, nil
}

// readRoots reads the snapshots without their shards. One that goes away while it is read was deleted,
// or a gc has replaced it, and only another listing tells which.
func (r *VaultReader) readRoots(ctx context.Context) error {
	for try := 0; ; try++ {
		objs, err := r.Store.ListObjects(ctx, PrefixBackups)
		if err != nil {
			return fmt.Errorf("list backup snapshots: %w", err)
		}
		var fresh []CloudObject
		live := make(map[string]rootUse, len(objs))
		for _, o := range objs {
			if !strings.HasSuffix(o.Path, ".bsnap.enc") {
				continue
			}
			if u, ok := r.snapshots[objectKey(o)]; ok {
				live[objectKey(o)] = u
			} else {
				fresh = append(fresh, o)
			}
		}
		var gone error
		err = eachRoot(ctx, r.Store, r.MasterKey, fresh, func(o CloudObject, snap *BackupSnapshot, err error) error {
			if store.IsGone(err) {
				gone = err
				return nil
			}
			if err != nil {
				return err
			}
			r.mu.Lock()
			defer r.mu.Unlock()
			packs := r.packsOf(snap.Blobs)
			snap.Entries, snap.Blobs = nil, nil
			live[objectKey(o)] = rootUse{obj: o, snap: snap, packs: packs}
			return nil
		})
		if err != nil {
			return err
		}
		r.snapshots = live // the next listing needs only what is new
		if gone == nil || try == 50 {
			return gone
		}
	}
}

// Reading returns a function that reads the vault again and returns what pick finds in use.
func (r *VaultReader) Reading(scope ReadScope, pick func(*PackUse) map[string]bool) func(context.Context) (map[string]bool, error) {
	return func(ctx context.Context) (map[string]bool, error) {
		use, err := r.Read(ctx, scope)
		if err != nil {
			return nil, err
		}
		return pick(use), nil
	}
}

func (r *VaultReader) readBackups(ctx context.Context, use *PackUse) error {
	return retryIncomplete(ctx, func() error { return r.readBackupsOnce(ctx, use) })
}

// retryIncomplete calls read again while a snapshot is incomplete, or goes away while it is read: the
// backup that has just published it may be about to replace it.
func retryIncomplete(ctx context.Context, read func() error) error {
	for try := 0; ; try++ {
		err := read()
		if d := (*damagedShardError)(nil); try == 4 || !errors.As(err, &d) && !store.IsGone(err) {
			return err
		}
		select {
		case <-time.After(time.Duration(try) * readRetryDelay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (r *VaultReader) readBackupsOnce(ctx context.Context, use *PackUse) error {
	if err := r.readRoots(ctx); err != nil {
		return err
	}
	var hashes []string
	users := make(map[string]string) // shard to snapshot
	for _, u := range r.snapshots {
		for _, id := range u.packs {
			use.Backups[id] = true
		}
		for _, h := range u.snap.TreeShards {
			if users[h] == "" {
				users[h] = u.snap.ID
				if _, ok := r.shards[h]; !ok {
					hashes = append(hashes, h)
				}
			}
		}
	}
	if err := eachTreeShard(ctx, r.Store, r.MasterKey, hashes, nil, func(hash string, sh *BackupTreeShard) error {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.shards[hash] = r.packsOf(sh.Blobs)
		return nil
	}); err != nil {
		if d := (*damagedShardError)(nil); errors.As(err, &d) {
			return fmt.Errorf("backup snapshot %s is incomplete (%w). A backup that is running now may be about to replace it; otherwise delete it", users[d.hash], err)
		}
		return err
	}
	for h, packs := range r.shards {
		if users[h] == "" {
			delete(r.shards, h)
			continue
		}
		for _, id := range packs {
			use.Backups[id] = true
		}
	}
	return nil
}

func (r *VaultReader) readLists(ctx context.Context, use *PackUse) error {
	objs, err := r.Store.ListObjects(ctx, PrefixDrives)
	if err != nil {
		return fmt.Errorf("list drives: %w", err)
	}
	live := make(map[string]*DriveList)
	for _, o := range objs {
		if !isDriveList(o) || r.Self != nil && o.Path == driveListPath(r.Self.DriveID) {
			continue
		}
		key := objectKey(o)
		l, ok := r.lists[key]
		if !ok {
			if l, err = getDriveList(ctx, r.Store, r.MasterKey, o); err != nil {
				return err
			}
		}
		live[key] = l
		use.Drives = append(use.Drives, l)
		// The list was made a moment before it was stored. What the drive uploads later than
		// DriveListMaxAge comes with a new one.
		use.unlisted = append(use.unlisted, timeSpan{l.StoredAt.Add(-time.Hour), l.StoredAt.Add(DriveListMaxAge + 24*time.Hour)})
	}
	r.lists = live
	return nil
}

// readOldDrives reads the metadata of drives that have no list.
func (r *VaultReader) readOldDrives(ctx context.Context, use *PackUse) error {
	files, err := r.Backend.ListSnapshots(ctx)
	if err != nil {
		return fmt.Errorf("list the metadata of drives: %w", err)
	}
	listed := make(map[string]bool)
	for _, l := range append(slices.Clone(use.Drives), r.Self) {
		if l != nil {
			for _, b := range l.Bases {
				listed[b] = true
			}
		}
	}
	type base struct{ newest store.SnapshotInfo }
	bases := make(map[string]*base)
	for _, f := range files {
		id, ok := strings.CutSuffix(f.Name, ".db.enc")
		if !ok {
			if id, _, ok = strings.Cut(f.Name, "_d_"); !ok {
				continue
			}
		}
		id = strings.TrimPrefix(id, "snap_")
		if listed[id] {
			continue
		}
		// The names of the changes to a base contain its ID and increasing numbers.
		if b := bases[id]; b == nil {
			bases[id] = &base{f}
		} else if strings.HasSuffix(b.newest.Name, ".db.enc") || strings.HasSuffix(f.Name, ".delta.enc") && f.Name > b.newest.Name {
			b.newest = f
		}
	}
	live := make(map[string][]string)
	for id, b := range bases {
		packs, ok := r.bases[b.newest.Name]
		if !ok {
			if r.ReadDrive == nil {
				return errors.New("a drive uses this vault, and what it uses is not known")
			}
			if packs, err = r.ReadDrive(ctx, b.newest.Name); err != nil {
				return fmt.Errorf("read the metadata %s of a drive: %w", b.newest.Name, err)
			}
		}
		live[b.newest.Name] = packs
		use.Drives = append(use.Drives, &DriveList{Bases: []string{id}, Packs: packs, StoredAt: b.newest.ModTime})
		use.unlisted = append(use.unlisted, timeSpan{from: b.newest.ModTime.Add(-time.Hour)})
	}
	r.bases = live
	return nil
}

// Remove removes packs, or other files, that nothing uses. Something may have started to use one of
// them since that was found out, so they go to the trash first, and those that inUse then has are put
// back. Whoever starts to use a file looks whether it is still there after having said so: one of the
// two notices the other. With permanent, the files are deleted from the trash as well.
func (r *VaultReader) Remove(ctx context.Context, packs []PackRef, permanent bool, inUse func(context.Context) (map[string]bool, error)) (removed []PackRef, err error) {
	if len(packs) == 0 {
		return nil, nil
	}
	var mu sync.Mutex
	var trashed []PackRef
	trashErr := parallel(ctx, 16, packs, func(ctx context.Context, p PackRef) error {
		if err := r.Backend.Trash(ctx, p.RemoteID); err != nil {
			return fmt.Errorf("remove %s: %w", p.PackID, err)
		}
		mu.Lock()
		defer mu.Unlock()
		trashed = append(trashed, p)
		return nil
	})

	used, readErr := inUse(ctx)
	var back []PackRef
	for _, p := range trashed {
		if readErr != nil || used[p.PackID] {
			back = append(back, p)
		} else {
			removed = append(removed, p)
		}
	}
	// Also when ctx has been canceled.
	untrashErr := parallel(context.WithoutCancel(ctx), 16, back, func(ctx context.Context, p PackRef) error {
		err := r.Backend.Untrash(ctx, p.RemoteID)
		if err != nil && !store.IsGone(err) { // it was gone before
			return fmt.Errorf("take %s out of the trash, which is still in use: %w", p.PackID, err)
		}
		return nil
	})
	if err := errors.Join(trashErr, readErr, untrashErr); err != nil || !permanent {
		return removed, err
	}
	return removed, parallel(ctx, 16, removed, func(ctx context.Context, p PackRef) error {
		if err := r.Backend.Delete(ctx, p.RemoteID); err != nil {
			return fmt.Errorf("delete %s from the trash: %w", p.PackID, err)
		}
		return nil
	})
}

// PruneShards deletes the file lists that no backup snapshot has, and that are at least minAge old.
// It gives a snapshot that is being published the same chance as RemovePacks.
func (r *VaultReader) PruneShards(ctx context.Context, minAge time.Duration) (pruned int, err error) {
	objs, err := r.Store.ListObjects(ctx, PrefixBackupTrees)
	if err != nil {
		return 0, fmt.Errorf("list backup tree shards: %w", err)
	}
	r.init()
	used := func(ctx context.Context) (map[string]bool, error) {
		if err := r.readRoots(ctx); err != nil {
			return nil, err
		}
		out := make(map[string]bool)
		for _, u := range r.snapshots {
			for _, h := range u.snap.TreeShards {
				out[BackupTreeShardObjectPath(h)] = true
			}
		}
		return out, nil
	}
	inUse, err := used(ctx)
	if err != nil {
		return 0, err
	}
	var unused []PackRef
	for _, o := range objs {
		if strings.HasSuffix(o.Path, ".tree.enc") && !inUse[o.Path] && time.Since(o.ModTime) >= minAge {
			unused = append(unused, PackRef{PackID: o.Path, RemoteID: o.RemoteID})
		}
	}
	removed, err := r.Remove(ctx, unused, true, used)
	return len(removed), err
}

// eachRoot fetches snapshots without their shards in parallel. fn gets one at a time, or the error.
func eachRoot(ctx context.Context, st ObjectStore, masterKey [32]byte, objs []CloudObject, fn func(o CloudObject, snap *BackupSnapshot, err error) error) error {
	var mu sync.Mutex
	limit := newByteLimit(maxListsDecoded)
	return parallel(ctx, 8, objs, func(ctx context.Context, o CloudObject) error {
		defer limit.take(o.Size)()
		snap, err := getRoot(ctx, st, masterKey, o)
		mu.Lock()
		defer mu.Unlock()
		return fn(o, snap, err)
	})
}

func getRoot(ctx context.Context, st ObjectStore, masterKey [32]byte, o CloudObject) (*BackupSnapshot, error) {
	enc, err := st.GetObject(ctx, o.RemoteID)
	if err != nil {
		return nil, fmt.Errorf("read backup snapshot %s: %w", o.Path, err)
	}
	snap, err := DecodeBackupSnapshot(masterKey, enc)
	if err != nil {
		return nil, &damagedRootError{fmt.Errorf("decode backup snapshot %s: %w", o.Path, err)}
	}
	return snap, nil
}

type damagedRootError struct{ error }

func (e *damagedRootError) Unwrap() error { return e.error }

// EachBackupShard fetches the parts of all backup snapshots for which want returns true. fn gets one
// at a time, and those that snapshots share only once. What is damaged goes to damaged instead.
func EachBackupShard(ctx context.Context, st ObjectStore, masterKey [32]byte, want func(*BackupSnapshot) bool, damaged func(error), fn func(sh *BackupTreeShard) error) error {
	objs, err := st.ListObjects(ctx, PrefixBackups)
	if err != nil {
		return fmt.Errorf("list backup snapshots: %w", err)
	}
	var hashes []string
	seen := make(map[string]bool)
	if err := eachRoot(ctx, st, masterKey, dedupLatestBackupObjects(objs), func(_ CloudObject, snap *BackupSnapshot, err error) error {
		if store.IsGone(err) {
			return nil // deleted since it was listed
		}
		if d := (*damagedRootError)(nil); errors.As(err, &d) {
			damaged(err)
			return nil
		}
		if err != nil {
			return err
		}
		if !want(snap) {
			return nil
		}
		for _, h := range snap.TreeShards {
			if !seen[h] {
				seen[h] = true
				hashes = append(hashes, h)
			}
		}
		if len(snap.Entries) == 0 {
			return nil
		}
		return fn(&BackupTreeShard{Version: snap.Version, Entries: snap.Entries, Blobs: snap.Blobs})
	}); err != nil {
		return err
	}
	return eachTreeShard(ctx, st, masterKey, hashes, damaged, func(_ string, sh *BackupTreeShard) error { return fn(sh) })
}

// BrokenSnapshots returns which of the backup snapshots with these IDs lack a shard, or name one of
// the packs in lost. Without lost packs, it does not read the shards.
func BrokenSnapshots(ctx context.Context, st ObjectStore, masterKey [32]byte, ids []string, lost map[string]bool) (map[string]bool, error) {
	broken := make(map[string]bool)
	if len(ids) == 0 {
		return broken, nil
	}
	objs, err := st.ListObjects(ctx, PrefixBackups)
	if err != nil {
		return nil, fmt.Errorf("list backup snapshots: %w", err)
	}
	objs = slices.DeleteFunc(objs, func(o CloudObject) bool {
		return !slices.ContainsFunc(ids, func(id string) bool { return o.Path == BackupSnapshotObjectPath(id) })
	})
	trees, err := st.ListObjects(ctx, PrefixBackupTrees)
	if err != nil {
		return nil, fmt.Errorf("list backup tree shards: %w", err)
	}
	have := make(map[string]bool, len(trees))
	for _, o := range trees {
		have[o.Path] = true
	}
	namesLost := func(blobs map[string]BlobRecord) bool {
		for _, b := range blobs {
			if lost[b.PackID] {
				return true
			}
		}
		return false
	}

	users := make(map[string][]string) // of shards
	var hashes []string
	if err := eachRoot(ctx, st, masterKey, dedupLatestBackupObjects(objs), func(_ CloudObject, snap *BackupSnapshot, err error) error {
		if store.IsGone(err) {
			return nil
		}
		if err != nil {
			return err
		}
		broken[snap.ID] = namesLost(snap.Blobs)
		for _, h := range snap.TreeShards {
			if !have[BackupTreeShardObjectPath(h)] {
				broken[snap.ID] = true
			}
			if users[h] == nil {
				hashes = append(hashes, h)
			}
			users[h] = append(users[h], snap.ID)
		}
		return nil
	}); err != nil || len(lost) == 0 {
		return broken, err
	}
	breaks := func(hash string) {
		for _, id := range users[hash] {
			broken[id] = true
		}
	}
	return broken, eachTreeShard(ctx, st, masterKey, hashes, func(err error) {
		if d := (*damagedShardError)(nil); errors.As(err, &d) {
			breaks(d.hash)
		}
	}, func(hash string, sh *BackupTreeShard) error {
		if namesLost(sh.Blobs) {
			breaks(hash)
		}
		return nil
	})
}

type damagedShardError struct {
	hash string
	error
}

func (e *damagedShardError) Unwrap() error { return e.error }

// eachTreeShard fetches shards in parallel. fn gets one at a time. Without damaged, a shard that is
// missing or damaged is an error.
func eachTreeShard(ctx context.Context, st ObjectStore, masterKey [32]byte, hashes []string, damaged func(error), fn func(hash string, sh *BackupTreeShard) error) error {
	if len(hashes) == 0 {
		return nil
	}
	var mu sync.Mutex
	report := func(hash string, err error) error {
		err = &damagedShardError{hash, err}
		if damaged == nil {
			return err
		}
		mu.Lock()
		defer mu.Unlock()
		damaged(err)
		return nil
	}
	objs, err := st.ListObjects(ctx, PrefixBackupTrees)
	if err != nil {
		return fmt.Errorf("list backup tree shards: %w", err)
	}
	remote := make(map[string]CloudObject, len(objs))
	for _, o := range objs {
		remote[o.Path] = o
	}
	fetched, decoded := newByteLimit(maxListsFetched), newByteLimit(maxListsDecoded)
	return parallel(ctx, 8, hashes, func(ctx context.Context, h string) error {
		o, ok := remote[BackupTreeShardObjectPath(h)]
		if !ok {
			return report(h, fmt.Errorf("missing backup tree shard %s", h))
		}
		defer fetched.take(o.Size)()
		enc, err := st.GetObject(ctx, o.RemoteID)
		if store.IsGone(err) {
			return report(h, fmt.Errorf("missing backup tree shard %s", h))
		}
		if err != nil {
			return fmt.Errorf("read backup tree shard %s: %w", h, err)
		}
		defer decoded.take(int64(len(enc)))()
		sh, err := DecodeBackupTreeShard(masterKey, h, enc)
		if err != nil {
			return report(h, fmt.Errorf("decode backup tree shard %s: %w", h, err))
		}
		mu.Lock()
		defer mu.Unlock()
		return fn(h, sh)
	})
}

// The file lists of a server with large databases have more than 10 MB each, and take several times
// as much memory once decoded. So not only their number is limited.
const (
	maxListsFetched = 48 << 20
	maxListsDecoded = 12 << 20
)

// byteLimit limits how many bytes are in memory at the same time. What is larger gets in alone.
type byteLimit struct {
	mu        sync.Mutex
	released  sync.Cond
	all, free int64
}

func newByteLimit(n int64) *byteLimit {
	l := &byteLimit{all: n, free: n}
	l.released.L = &l.mu
	return l
}

// take waits until there is room for n bytes.
func (l *byteLimit) take(n int64) (release func()) {
	n = min(n, l.all)
	l.mu.Lock()
	defer l.mu.Unlock()
	for l.free < n {
		l.released.Wait()
	}
	l.free -= n
	return func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.free += n
		l.released.Broadcast()
	}
}

// parallel runs fn for all items and returns the first error, after which it starts no more.
func parallel[T any](ctx context.Context, workers int, items []T, fn func(context.Context, T) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	todo := make(chan T)
	var wg sync.WaitGroup
	for range min(workers, len(items)) {
		wg.Go(func() {
			for it := range todo {
				if err := fn(ctx, it); err != nil {
					cancel(err)
					return
				}
			}
		})
	}
	for _, it := range items {
		select {
		case todo <- it:
			continue
		case <-ctx.Done():
		}
		break
	}
	close(todo)
	wg.Wait()
	return context.Cause(ctx)
}
