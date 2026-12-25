package dirsync

import (
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"path/filepath"
	"strings"
	"time"

	"github.com/wspl/hollow/internal/store"
	hsync "github.com/wspl/hollow/internal/sync"
	"github.com/wspl/hollow/internal/vfs"
)

// The books of a machine (snapshot_blobs, snapshot_packs) say which blobs the vault has, and in
// which packs. Other machines change the vault too: they add backups, and their gc removes packs or
// moves blobs to other ones. This file brings the books in line with the vault.

const (
	maxRepairs = 2
	// While watching a folder, the vault is not listed after every change.
	packCheckInterval = time.Hour
)

// A listing may lack what was uploaded a moment ago. No gc removes packs that new. Tests change it.
var listingDelay = 10 * time.Minute

// errNotInBooks means that an entry needs a blob that the books do not have.
var errNotInBooks = errors.New("is not in the vault anymore")

var errKeepsLosing = errors.New("the vault keeps losing packs that this backup needs")

func (m *Manager) vaultReader() *hsync.VaultReader {
	return &hsync.VaultReader{
		Backend: m.backend, Store: m.syncStore, MasterKey: m.cfg.MasterKey,
		ReadDrive: func(ctx context.Context, name string) ([]string, error) {
			return vfs.ReadDrivePacks(ctx, m.cfg.MasterKey, m.backend, name, filepath.Join(m.cfg.DataDir, "dirsync"))
		},
	}
}

// presentPacks lists the packs in the vault.
func (m *Manager) presentPacks(ctx context.Context) (map[string]bool, error) {
	return packNames(m.backend.ListPacks(ctx))
}

func packNames(listed []store.SnapshotInfo, err error) (map[string]bool, error) {
	if err != nil {
		return nil, fmt.Errorf("list packs: %w", err)
	}
	names := make(map[string]bool, len(listed))
	for _, p := range listed {
		names[strings.TrimSuffix(p.Name, ".hpk")] = true
	}
	return names, nil
}

// keepGone keeps in packs only those that are not in the vault. That a pack is gone costs a lot to
// make up for, so it has to be missing in a careful listing too.
func (m *Manager) keepGone(ctx context.Context, packs map[string]bool) error {
	isPresent, err := m.presentPacks(ctx)
	if err != nil {
		return err
	}
	drop := func(id string, _ bool) bool { return isPresent[id] }
	maps.DeleteFunc(packs, drop)
	if careful, ok := m.backend.(store.CarefulLister); ok && len(packs) > 0 {
		if isPresent, err = packNames(careful.ListPacksOneByOne(ctx)); err != nil {
			return err
		}
		maps.DeleteFunc(packs, drop)
	}
	return nil
}

func damagedSnapshot(err error) { log.Printf("warning: %v", err) }

// learnVault puts what backups of other machines have uploaded into the books, before a folder is
// backed up for the first time. Without it, a new machine would upload all of a restored folder.
func (m *Manager) learnVault(ctx context.Context, fc FolderConfig) error {
	if gen, err := m.state.LoadKV(kvSnapGenPfx + fc.ID); err != nil || len(gen) > 0 {
		return err
	}
	return m.learnFrom(ctx, func(s *hsync.BackupSnapshot) bool { return s.DeviceID != m.eng.DeviceID() }, false)
}

// finishRepack corrects the books after a repack that was interrupted. Some snapshots may name its packs
// already, while the books still name the old ones, which go away without the blobs that nothing needs
// there anymore.
func (m *Manager) finishRepack(ctx context.Context) error {
	if mark, err := m.state.LoadKV(kvRepacking); err != nil || string(mark) != "1" {
		return err
	}
	if err := m.learnFrom(ctx, func(*hsync.BackupSnapshot) bool { return true }, true); err != nil {
		return err
	}
	return m.state.SaveKV(kvRepacking, []byte("0"))
}

// learnFrom adds the blobs of snapshots to the books. With replace, the snapshots are right about those
// that are in both.
func (m *Manager) learnFrom(ctx context.Context, want func(*hsync.BackupSnapshot) bool, replace bool) error {
	var present map[string]bool
	return hsync.EachBackupShard(ctx, m.syncStore, m.cfg.MasterKey, want, damagedSnapshot, func(sh *hsync.BackupTreeShard) (err error) {
		if present == nil {
			if present, err = m.presentPacks(ctx); err != nil {
				return err
			}
		}
		// These packs do not get into snapshot_packs, which has only those of this machine.
		return m.state.putBlobs(sh.Blobs, present, replace)
	})
}

// backUpFolder backs a folder up, and makes sure that everything the new snapshot needs is in the
// vault. When something is gone, it uploads that again and replaces the snapshot.
func (m *Manager) backUpFolder(ctx context.Context, fc FolderConfig, opts SyncOptions, rep *FolderReport) error {
	if err := m.learnVault(ctx, fc); err != nil {
		return fmt.Errorf("find out what the vault has: %w", err)
	}
	var dropped []string
	for try := 0; ; try++ {
		interrupted, _ := m.state.LoadKV(kvSnapInProgressPfx + fc.ID)
		pass := *rep
		pass.SnapshotID, pass.shards = "", nil
		err := m.runSnapshotOnlyCore(ctx, fc, opts, &pass)
		if try == 0 {
			*rep = pass
		} else {
			// What changed in the folder is known from the first time.
			pass.LocalCreated, pass.LocalModified, pass.LocalDeleted = rep.LocalCreated, rep.LocalModified, rep.LocalDeleted
			pass.UploadedPacks += rep.UploadedPacks
			pass.UploadedBytes += rep.UploadedBytes
			pass.RepackedBytes += rep.RepackedBytes
			pass.DedupSavedBytes = rep.DedupSavedBytes
			*rep = pass
		}
		if err != nil && !errors.Is(err, errNotInBooks) {
			return err
		}

		published := rep.SnapshotID != ""
		gone := true // the books lack something already
		if err == nil {
			if !published && string(interrupted) != "1" || opts.UseQuiescence && try == 0 && time.Since(m.packsChecked) < packCheckInterval {
				break
			}
			if gone, err = m.checkVault(ctx, fc, rep.SnapshotID, rep.shards); err != nil {
				return fmt.Errorf("check that the vault has all of the backup: %w", err)
			}
			if !gone {
				m.packsChecked = time.Now()
				break
			}
		}
		if try == maxRepairs {
			return errKeepsLosing // the next backup deletes what is not whole
		}
		log.Printf("backup %s: something it needs was removed from the vault; uploading that again", fc.ID)
		lost, err := m.repairEntries(ctx)
		if err != nil {
			return fmt.Errorf("find what is gone from the vault: %w", err)
		}
		dropped = append(dropped, lost[fc.ID]...)
	}
	if err := m.deleteBroken(ctx, fc); err != nil {
		return err
	}
	if err := m.warnOfLost(fc, dropped); err != nil {
		return err
	}
	if err := m.state.forgetRestored(fc.LocalDir); err != nil {
		return err
	}
	return m.state.SaveKV(kvSnapInProgressPfx+fc.ID, []byte("0"))
}

// uncheckedSnapshot is a snapshot that may have been published, but nobody has looked yet whether
// the vault had everything it needs.
type uncheckedSnapshot struct {
	Folder string    `json:"folder"`
	At     time.Time `json:"at"`
	Broken bool      `json:"broken,omitempty"` // it had not
}

// deleteBroken deletes the broken snapshots of a folder, which has a new one now. No gc can tell what
// they need, so none would run as long as they are there.
func (m *Manager) deleteBroken(ctx context.Context, fc FolderConfig) error {
	all, err := m.state.unchecked()
	if err != nil {
		return err
	}
	for id, s := range all {
		if s.Folder != fc.ID || !s.Broken {
			continue
		}
		if err := m.DeleteBackupSnapshot(ctx, id); err != nil && !errors.Is(err, hsync.ErrNoSnapshot) {
			return fmt.Errorf("remove the incomplete snapshot %s: %w", id, err)
		}
		if err := m.state.editUnchecked(func(all map[string]uncheckedSnapshot) { delete(all, id) }); err != nil {
			return err
		}
	}
	return nil
}

// checkVault removes from the books what is no longer in the vault, and reports whether the snapshot
// that fc has just published, or would publish, needs any of that. shards are those of the snapshot,
// and when they were uploaded. It also checks what was published since the last time.
func (m *Manager) checkVault(ctx context.Context, fc FolderConfig, snapID string, shards map[string]time.Time) (gone bool, err error) {
	objs, err := m.syncStore.ListObjects(ctx, hsync.PrefixBackupTrees)
	if err != nil {
		return false, fmt.Errorf("list backup tree shards: %w", err)
	}
	have := make(map[string]bool, len(objs))
	for _, o := range objs {
		have[o.Path] = true
	}
	for h, uploaded := range shards {
		if !have[hsync.BackupTreeShardObjectPath(h)] && time.Since(uploaded) >= listingDelay {
			if err := m.state.requireRebuild(fc.ID); err != nil {
				return false, err
			}
			gone = true
			break
		}
	}
	lost, err := m.state.packsInBooks(m.cfg.NowFn().Add(-listingDelay).UnixNano())
	if err != nil {
		return false, err
	}
	if err := m.keepGone(ctx, lost); err != nil {
		return false, err
	}

	// Before the books forget what is lost: afterwards, nothing tells to look into the snapshots.
	unchecked, err := m.state.unchecked()
	if err != nil {
		return false, err
	}
	var earlier []string
	for id, s := range unchecked {
		if id != snapID && !s.Broken && (len(lost) > 0 || time.Since(s.At) >= listingDelay) {
			earlier = append(earlier, id)
		}
	}
	broken, err := hsync.BrokenSnapshots(ctx, m.syncStore, m.cfg.MasterKey, earlier, lost)
	if err != nil {
		return false, fmt.Errorf("check earlier snapshots: %w", err)
	}
	for id, is := range broken {
		if folder := unchecked[id].Folder; is && folder != fc.ID {
			if err := m.state.requireRebuild(folder); err != nil { // it needs a new one
				return false, err
			}
		}
	}
	if err := m.state.editUnchecked(func(all map[string]uncheckedSnapshot) {
		for _, id := range earlier {
			if s := all[id]; broken[id] {
				s.Broken = true
				all[id] = s
			} else if time.Since(s.At) >= listingDelay {
				delete(all, id)
			}
		}
	}); err != nil {
		return false, err
	}

	if len(lost) > 0 {
		hit, err := m.forgetPacks(lost)
		if err != nil {
			return false, err
		}
		gone = gone || hit[fc.ID]
	}
	return gone, m.state.editUnchecked(func(all map[string]uncheckedSnapshot) {
		if s, ok := all[snapID]; ok && gone {
			s.Broken = true
			all[snapID] = s
		} else {
			delete(all, snapID)
		}
	})
}

// forgetPacks removes packs from the books. It returns the folders with entries that need them, whose
// next backup goes through repairEntries.
func (m *Manager) forgetPacks(packs map[string]bool) (hit map[string]bool, err error) {
	blobs, err := m.state.blobsIn(packs)
	if err != nil {
		return nil, err
	}
	hit = make(map[string]bool)
	if len(blobs) > 0 {
		if err := m.state.eachEntryWithBlobs(func(folder, rel string, hashes []string) error {
			for _, h := range hashes {
				if blobs[h] {
					hit[folder] = true
					break
				}
			}
			return nil
		}); err != nil {
			return nil, err
		}
	}
	// First, so that a crash cannot leave a folder that looks complete.
	for folder := range hit {
		if isBookkeeping(folder) {
			continue
		}
		if err := m.state.requireRebuild(folder); err != nil {
			return nil, err
		}
	}
	return hit, m.state.deletePacks(packs)
}

// repairEntries deals with entries that need blobs the books do not have. A backup snapshot may name
// another pack with the blob: after a gc on another machine, all of them do. The other entries are
// dropped, so that the next pass takes their files for new ones. It returns those by folder.
func (m *Manager) repairEntries(ctx context.Context) (dropped map[string][]string, err error) {
	known, err := m.state.blobSet()
	if err != nil {
		return nil, err
	}
	type entry struct {
		folder, rel string
		needs       []string
	}
	var entries []entry
	missing := make(map[string]bool)
	if err := m.state.eachEntryWithBlobs(func(folder, rel string, hashes []string) error {
		var needs []string
		for _, h := range hashes {
			if !known.has(h) {
				needs = append(needs, h)
				missing[h] = true
			}
		}
		if len(needs) > 0 {
			entries = append(entries, entry{folder, rel, needs})
		}
		return nil
	}); err != nil || len(entries) == 0 {
		return nil, err
	}
	rebuild := make(map[string]bool)
	for _, e := range entries {
		if !isBookkeeping(e.folder) && !rebuild[e.folder] {
			rebuild[e.folder] = true
			if err := m.state.requireRebuild(e.folder); err != nil {
				return nil, err
			}
		}
	}

	present, err := m.presentPacks(ctx)
	if err != nil {
		return nil, err
	}
	if err := hsync.EachBackupShard(ctx, m.syncStore, m.cfg.MasterKey, func(*hsync.BackupSnapshot) bool { return true }, damagedSnapshot, func(sh *hsync.BackupTreeShard) error {
		found := make(map[string]hsync.BlobRecord)
		for h, b := range sh.Blobs {
			if missing[h] && present[b.PackID] {
				found[h] = b
				delete(missing, h)
			}
		}
		return m.state.putBlobs(found, present, false)
	}); err != nil {
		return nil, err
	}

	dropped = make(map[string][]string)
	for _, e := range entries {
		for _, h := range e.needs {
			if missing[h] {
				dropped[e.folder] = append(dropped[e.folder], e.rel)
				break
			}
		}
	}
	for folder, rels := range dropped {
		if err := m.state.dropEntries(folder, rels); err != nil {
			return nil, err
		}
	}
	return dropped, nil
}

// warnOfLost logs which dropped entries did not come back: an append-only backup had them although
// the files were deleted here.
func (m *Manager) warnOfLost(fc FolderConfig, dropped []string) error {
	if fc.BackupPolicy != PolicyAppendOnly {
		return nil
	}
	var lost []string
	for _, rel := range dropped {
		if ok, err := m.state.hasEntry(fc.ID, rel); err != nil {
			return err
		} else if !ok {
			lost = append(lost, rel)
		}
	}
	if len(lost) > 0 {
		log.Printf("warning: backup %s: %d files that were only in the backup are gone from the vault, such as %s",
			fc.ID, len(lost), strings.Join(lost[:min(len(lost), 5)], ", "))
	}
	return nil
}
