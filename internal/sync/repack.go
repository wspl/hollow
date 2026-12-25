package hsync

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"

	"github.com/wspl/hollow/internal/store"
)

// What a repack needs to know about the backup snapshots of a vault, and how it changes them. Their
// lists can be much larger than the memory of the machine, so only one at a time is looked at.

// PackSpans remembers which parts of packs are in use. It needs 8 to 16 bytes for each blob.
type PackSpans struct {
	packs map[string]*packSpans
}

type packSpans struct {
	at     []uint64 // offset and length, 32 bits each
	merged int      // so many of them are sorted, without duplicates
	huge   bool     // one did not fit into 32 bits
}

func (s *PackSpans) Add(b BlobRecord) {
	p := s.packs[b.PackID]
	if p == nil {
		if s.packs == nil {
			s.packs = make(map[string]*packSpans)
		}
		p = new(packSpans)
		s.packs[strings.Clone(b.PackID)] = p
	}
	if b.PackOffset < 0 || b.EncLen < 0 || b.PackOffset+b.EncLen > math.MaxUint32 {
		p.huge = true
		return
	}
	// Most snapshots use the same blobs as the one before.
	if len(p.at) == cap(p.at) && len(p.at) >= p.merged*3/2 {
		p.merge()
	}
	p.at = append(p.at, uint64(b.PackOffset)<<32|uint64(b.EncLen))
}

func (p *packSpans) merge() {
	slices.Sort(p.at)
	p.at = slices.Compact(p.at)
	p.merged = len(p.at)
}

// Of returns the offsets and lengths of the blobs that are used in a pack, in their order. ok is false
// if the pack is larger than any that hollow makes.
func (s *PackSpans) Of(packID string) (spans []Span, ok bool) {
	p := s.packs[packID]
	if p == nil {
		return nil, true
	}
	p.merge()
	spans = make([]Span, len(p.at))
	for i, v := range p.at {
		spans[i] = Span{int64(v >> 32), int64(v & math.MaxUint32)}
	}
	return spans, !p.huge
}

// Packs returns the IDs of all packs in which something is used.
func (s *PackSpans) Packs() (ids []string) {
	for id := range s.packs {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

type Span struct{ Offset, Length int64 }

// usersOf returns the snapshots, newest first, and which of their shards name one of the packs. Of a
// snapshot that is being replaced, it returns only the newer version.
func (r *VaultReader) usersOf(packs map[string]bool) (roots []rootUse, shards []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var objs []CloudObject
	for _, u := range r.snapshots {
		objs = append(objs, u.obj)
	}
	seen := make(map[string]bool)
	for _, o := range dedupLatestBackupObjects(objs) {
		u := r.snapshots[objectKey(o)]
		roots = append(roots, u)
		for _, h := range u.snap.TreeShards {
			if !seen[h] {
				seen[h] = true
				if namesAny(r.shards[h], packs) {
					shards = append(shards, h)
				}
			}
		}
	}
	slices.SortFunc(roots, func(a, b rootUse) int {
		return cmp.Or(cmp.Compare(b.snap.CreatedNS, a.snap.CreatedNS), strings.Compare(b.snap.ID, a.snap.ID))
	})
	return roots, shards
}

func namesAny(ids []string, packs map[string]bool) bool {
	return slices.ContainsFunc(ids, func(id string) bool { return packs[id] })
}

// DeleteOldVersions deletes the versions of backup snapshots that have been replaced but are still
// there, because whoever replaced them was interrupted. They would keep the packs in use that only they
// name. It returns how many there were. Read has read, and so checked, the newer versions.
func (r *VaultReader) DeleteOldVersions(ctx context.Context) (int, error) {
	r.mu.Lock()
	var objs, old []CloudObject
	for _, u := range r.snapshots {
		objs = append(objs, u.obj)
	}
	r.mu.Unlock()
	newest := make(map[string]bool)
	for _, o := range dedupLatestBackupObjects(objs) {
		newest[o.RemoteID] = true
	}
	for _, o := range objs {
		if !newest[o.RemoteID] {
			old = append(old, o)
		}
	}
	return len(old), parallel(ctx, 8, old, func(ctx context.Context, o CloudObject) error {
		if err := r.Store.DeleteObject(ctx, o.RemoteID); err != nil && !store.IsGone(err) {
			return fmt.Errorf("delete the old version of backup snapshot %s: %w", o.Path, err)
		}
		return nil
	})
}

// EachUser calls fn, one call at a time, with every list of files that has blobs in one of the packs,
// and with the newest snapshot that has the list. age is 0 for the newest snapshot, 1 for the one
// before, and so on. The snapshot itself comes without entries and blobs. fn may get a list twice.
func (r *VaultReader) EachUser(ctx context.Context, packs map[string]bool, fn func(age int, snap *BackupSnapshot, sh *BackupTreeShard) error) error {
	return retryIncomplete(ctx, func() error {
		if err := r.readBackupsOnce(ctx, &PackUse{Backups: make(map[string]bool)}); err != nil {
			return err
		}
		roots, shards := r.usersOf(packs)
		ages := make(map[string]int) // by hash of a shard, and by path of a snapshot
		var inline []CloudObject
		for age, u := range roots {
			for _, h := range u.snap.TreeShards {
				if _, ok := ages[h]; !ok {
					ages[h] = age
				}
			}
			if namesAny(u.packs, packs) {
				ages[u.obj.Path] = age
				inline = append(inline, u.obj)
			}
		}
		if err := eachRoot(ctx, r.Store, r.MasterKey, inline, func(o CloudObject, snap *BackupSnapshot, err error) error {
			if store.IsGone(err) {
				return nil // deleted by now
			}
			if err != nil {
				return err
			}
			age := ages[o.Path]
			return fn(age, roots[age].snap, &BackupTreeShard{Entries: snap.Entries, Blobs: snap.Blobs})
		}); err != nil {
			return err
		}
		return eachTreeShard(ctx, r.Store, r.MasterKey, shards, nil, func(hash string, sh *BackupTreeShard) error {
			return fn(ages[hash], roots[ages[hash]].snap, sh)
		})
	})
}

// MovedBackups is what MoveBlobs has changed.
type MovedBackups struct {
	Snapshots int
	Folders   map[string]bool
	Shards    map[string]string // from the old hash to the new one
}

// MoveBlobs makes all backup snapshots find the blobs in packs where moved says, which several
// goroutines call. A snapshot is only replaced once all of its shards are in the vault, so that it can
// be restored at any time. The caller holds the lock of LockGC.
func (r *VaultReader) MoveBlobs(ctx context.Context, packs map[string]bool, moved func(BlobRecord) (BlobRecord, bool)) (out MovedBackups, err error) {
	out = MovedBackups{Folders: make(map[string]bool), Shards: make(map[string]string)}
	// There may be new snapshots by now.
	if err := r.readBackups(ctx, &PackUse{Backups: make(map[string]bool)}); err != nil {
		return out, err
	}
	roots, shards := r.usersOf(packs)
	move := func(blobs map[string]BlobRecord) (changed bool) {
		for h, b := range blobs {
			if !packs[b.PackID] {
				continue
			}
			if b, ok := moved(b); ok {
				blobs[h] = b
				changed = true
			}
		}
		return changed
	}

	objs, err := r.Store.ListObjects(ctx, PrefixBackupTrees)
	if err != nil {
		return out, fmt.Errorf("list backup tree shards: %w", err)
	}
	at := make(map[string]CloudObject, len(objs))
	for _, o := range objs {
		at[o.Path] = o
	}
	var mu sync.Mutex
	inFlight, decoded := newByteLimit(maxListsFetched), newByteLimit(maxListsDecoded)
	if err := parallel(ctx, 16, shards, func(ctx context.Context, old string) error {
		o := at[BackupTreeShardObjectPath(old)]
		defer inFlight.take(o.Size)()
		enc, err := r.Store.GetObject(ctx, o.RemoteID)
		if err != nil {
			return fmt.Errorf("read backup tree shard %s: %w", old, err)
		}
		hash, enc, packs, err := func() (string, []byte, []string, error) {
			defer decoded.take(int64(len(enc)))()
			sh, err := DecodeBackupTreeShard(r.MasterKey, old, enc)
			if err != nil {
				return "", nil, nil, fmt.Errorf("decode backup tree shard %s: %w", old, err)
			}
			if !move(sh.Blobs) {
				return old, nil, nil, nil
			}
			hash, enc, err := EncodeBackupTreeShard(r.MasterKey, sh)
			if err != nil {
				return "", nil, nil, fmt.Errorf("encode backup tree shard %s: %w", old, err)
			}
			r.mu.Lock()
			defer r.mu.Unlock()
			return hash, enc, r.packsOf(sh.Blobs), nil
		}()
		if err != nil || hash == old {
			return err
		}
		if _, err := r.Store.PutObject(ctx, BackupTreeShardObjectPath(hash), enc); err != nil {
			return fmt.Errorf("upload backup tree shard %s: %w", hash, err)
		}
		mu.Lock()
		out.Shards[old] = hash
		mu.Unlock()
		r.mu.Lock()
		r.shards[hash] = packs // need not be read again
		r.mu.Unlock()
		return nil
	}); err != nil {
		return out, err
	}

	roots = slices.DeleteFunc(roots, func(u rootUse) bool {
		return !namesAny(u.packs, packs) && !slices.ContainsFunc(u.snap.TreeShards, func(h string) bool { return out.Shards[h] != "" })
	})
	inFlight = newByteLimit(maxListsDecoded)
	err = parallel(ctx, 8, roots, func(ctx context.Context, u rootUse) error {
		snap := *u.snap
		if len(u.packs) > 0 {
			defer inFlight.take(u.obj.Size)()
			full, err := getRoot(ctx, r.Store, r.MasterKey, u.obj)
			if store.IsGone(err) {
				return nil // deleted by now
			}
			if err != nil {
				return err
			}
			snap = *full
			move(snap.Blobs)
		}
		snap.TreeShards = slices.Clone(snap.TreeShards)
		for i, h := range snap.TreeShards {
			if hash := out.Shards[h]; hash != "" {
				snap.TreeShards[i] = hash
			}
		}
		if _, err := ReplaceBackupSnapshot(ctx, r.Store, r.MasterKey, u.obj.RemoteID, &snap); err != nil {
			return fmt.Errorf("replace backup snapshot %s: %w", snap.ID, err)
		}
		mu.Lock()
		defer mu.Unlock()
		out.Snapshots++
		if snap.FolderID != "" {
			out.Folders[snap.FolderID] = true
		}
		return nil
	})
	return out, err
}
