package vfs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/store"
	hsync "github.com/wspl/hollow/internal/sync"
)

const (
	kvDriveID  = "drive_id"
	kvOwnBases = "snap_own_bases" // "snap_" keeps it out of the metadata deltas
)

// driveList returns what the drive with this metadata uses in the vault.
func driveList(m *meta.Store, synced bool) (*hsync.DriveList, error) {
	host, _ := os.Hostname()
	id, err := m.GetKV(kvDriveID)
	if errors.Is(err, meta.ErrNotFound) {
		// Nobody ever removes the list of a drive that has forgotten its ID.
		id = hsync.NewDeviceID(host)
		if err = m.SetKV(kvDriveID, id); err == nil {
			err = m.Flush()
		}
	}
	if err != nil {
		return nil, err
	}
	packs, err := m.PackIDs()
	if err != nil {
		return nil, err
	}
	bases, err := ownBases(m)
	if err != nil {
		return nil, err
	}
	return &hsync.DriveList{DriveID: id, Hostname: host, Synced: synced, Bases: bases, Packs: packs}, nil
}

// ownBases returns the IDs of the newest metadata snapshots of the drive.
func ownBases(m *meta.Store) ([]string, error) {
	var bases []string
	raw, err := m.GetKV(kvOwnBases)
	if err == nil {
		err = json.Unmarshal([]byte(raw), &bases)
	}
	if err != nil && !errors.Is(err, meta.ErrNotFound) {
		return nil, err
	}
	// The one that a recovered drive was made from does not have itself in its list.
	st, err := m.SnapshotState()
	if err != nil {
		return nil, err
	}
	if st.BaseID != "" && !slices.Contains(bases, st.BaseID) {
		bases = append(bases, st.BaseID)
	}
	return bases, nil
}

// storeDriveList tells the vault what the drive with this metadata uses.
func storeDriveList(ctx context.Context, st hsync.ObjectStore, masterKey [32]byte, m *meta.Store, synced bool) error {
	l, err := driveList(m, synced)
	if err != nil {
		return err
	}
	return hsync.PutDriveList(ctx, st, masterKey, *l)
}

// ensureListed runs before every upload of a pack. Until the vault has a recent list from this
// drive, others could take the pack for one that nobody uses.
func (f *FS) ensureListed(ctx context.Context) error {
	f.listMu.Lock()
	defer f.listMu.Unlock()
	if !f.listedAt.IsZero() && time.Since(f.listedAt) < hsync.DriveListMaxAge {
		return nil
	}
	return f.listLocked(ctx)
}

func (f *FS) listLocked(ctx context.Context) error {
	if st := f.backupSyncStore(); st != nil {
		if err := storeDriveList(ctx, st, f.masterKey, f.meta, f.syncEng != nil); err != nil {
			return err
		}
	}
	f.listedAt = time.Now()
	return nil
}

// refreshList keeps the list recent also while nothing is uploaded, so that others need not wonder
// whether newer packs belong to this drive.
func (f *FS) refreshList(ctx context.Context) {
	if packs, err := f.meta.PackIDs(); err == nil && len(packs) == 0 {
		return
	}
	if err := f.ensureListed(ctx); err != nil && ctx.Err() == nil && time.Since(f.listWarned) > time.Hour {
		f.listWarned = time.Now()
		log.Printf("warning: %v", err)
	}
}

// listBase adds a metadata snapshot, before it is uploaded, to those the vault knows as this drive's.
func (f *FS) listBase(ctx context.Context, baseID string) {
	bases, err := ownBases(f.meta)
	if err == nil {
		bases = append(bases, baseID)
		raw, _ := json.Marshal(bases[max(0, len(bases)-8):])
		err = f.meta.SetKV(kvOwnBases, string(raw))
	}
	if err == nil {
		f.listMu.Lock()
		err = f.listLocked(ctx)
		f.listMu.Unlock()
	}
	if err != nil {
		log.Printf("warning: %v", err)
	}
}

// vaultReader returns the reader that finds out what else uses the packs of the vault.
func (f *FS) vaultReader() (*hsync.VaultReader, error) {
	self, err := driveList(f.meta, f.syncEng != nil)
	if err != nil {
		return nil, err
	}
	if f.vault == nil {
		f.vault = &hsync.VaultReader{Backend: f.backend, Store: f.backupSyncStore(), MasterKey: f.masterKey}
		f.vault.ReadDrive = func(ctx context.Context, name string) ([]string, error) {
			return ReadDrivePacks(ctx, f.masterKey, f.backend, name, f.cache.StagingDir())
		}
	}
	f.vault.Self = self
	return f.vault, nil
}

// ReadDrivePacks returns the packs in a metadata snapshot of a drive. It needs space in tmpDir for
// all of the metadata.
func ReadDrivePacks(ctx context.Context, masterKey [32]byte, backend store.Backend, snapshot, tmpDir string) ([]string, error) {
	dir, err := os.MkdirTemp(tmpDir, ".tmp_drive_*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "meta.db")
	if _, err := RecoverMetaDBWithReport(ctx, masterKey, backend, path, snapshot); err != nil {
		return nil, err
	}
	m, err := meta.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open metadata: %w", err)
	}
	defer m.Close()
	return m.PackIDs()
}
