package dirsync

import (
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	hsync "github.com/wspl/hollow/internal/sync"
	"github.com/wspl/hollow/internal/vfs"
)

// Several machines back up to one vault while each of them deletes snapshots and collects garbage,
// without any of the waiting times that usually keep them apart. Every snapshot that is there in the
// end must have all of its files, and a drive that was made from a backup must keep working.
func TestVaultWithManyMachinesAndGCs(t *testing.T) {
	defer func(a, b time.Duration) { listingDelay, uploadRecheckAge = a, b }(listingDelay, uploadRecheckAge)
	listingDelay, uploadRecheckAge = 0, 0
	if os.Getenv("HOLLOW_TEST_DRIVE") != "" { // where each request takes a second
		tortureVault(t, 5, 10)
		return
	}
	seeds := 8
	if testing.Short() {
		seeds = 1
	}
	for seed := range seeds {
		t.Run(fmt.Sprint(seed), func(t *testing.T) { tortureVault(t, int64(seed), 30) })
	}
}

func tortureVault(t *testing.T, seed int64, rounds int) {
	const machines = 3
	l := newVaultLab(t)
	l.tweak = func(cfg *Config) { cfg.PackGrace, cfg.TombstoneGrace = 1, 1 }

	// All machines take their files from the same pool, so they share blobs.
	pool := t.TempDir()
	l.fill(pool, 24)
	content := make([][]byte, 24)
	for i := range content {
		var err error
		content[i], err = os.ReadFile(filepath.Join(pool, fmt.Sprintf("f%03d.bin", i)))
		l.must(err)
	}

	imported := l.backup(l.machine(pool, func(fc *FolderConfig) { fc.RemotePrefix = "/pool" })).SnapshotID
	drive := l.importBackup(imported)
	l.must(hsync.DeleteBackupSnapshot(l.ctx, l.machine(t.TempDir()).syncStore, imported))

	var mu sync.Mutex
	want := make(map[string]map[string]int) // by snapshot, the pool file that each file is
	var wg sync.WaitGroup
	var all []*Manager
	for i := range machines {
		dir := t.TempDir()
		m := l.machine(dir, func(fc *FolderConfig) {
			fc.RemotePrefix = fmt.Sprintf("/m%d", i)
			fc.SnapshotOnly = seed>>i&1 == 0 // the others take part in sync
		})
		all = append(all, m)
		rng := rand.New(rand.NewSource(seed*100 + int64(i)))
		wg.Go(func() {
			files := make(map[string]int)
			for range rounds {
				for range 1 + rng.Intn(4) {
					name := fmt.Sprintf("a%d.bin", rng.Intn(12))
					p := filepath.Join(dir, name)
					if _, ok := files[name]; ok && rng.Intn(3) == 0 {
						_ = os.Remove(p)
						delete(files, name)
						continue
					}
					n := rng.Intn(len(content))
					if err := os.WriteFile(p, content[n], 0o644); err != nil {
						t.Error(err)
						return
					}
					// Unchanged files are recognized by their time, as after a day without changes.
					at := time.Now().Add(-time.Hour + time.Duration(rng.Intn(1e9)))
					_ = os.Chtimes(p, at, at)
					files[name] = n
				}
				rep, err := m.SyncOnce(l.ctx, SyncOptions{})
				if err == nil {
					err = rep.Err()
				}
				if err != nil && strings.Contains(err.Error(), errKeepsLosing.Error()) {
					continue // several gcs without a grace period in a few milliseconds
				}
				if err != nil {
					t.Errorf("machine %d: backup: %v", i, err)
					return
				}
				if id := rep.Folders[0].SnapshotID; id != "" {
					mu.Lock()
					want[id] = make(map[string]int)
					for k, v := range files {
						want[id][k] = v
					}
					mu.Unlock()
				}
				if rng.Intn(3) == 0 {
					mu.Lock()
					var ids []string
					for id := range want {
						ids = append(ids, id)
					}
					slices.Sort(ids)
					id := ids[rng.Intn(len(ids))]
					delete(want, id)
					mu.Unlock()
					if err := m.DeleteBackupSnapshot(l.ctx, id); err != nil {
						t.Errorf("machine %d: delete %s: %v", i, id, err)
					}
				}
				if rng.Intn(2) == 0 {
					_, err := m.RunGCWithOptions(l.ctx, GCOptions{
						AllowRepack: rng.Intn(4) > 0, MinPackSize: 512 << 10, TargetPackSize: 1 << 20,
						ScanOrphans: rng.Intn(2) == 0, Permanent: rng.Intn(2) == 0, GracePeriod: new(time.Duration),
					})
					if err != nil && !errors.Is(err, hsync.ErrGCRunning) {
						t.Errorf("machine %d: gc: %v", i, err)
					}
				}
			}
		})
	}
	wg.Go(func() {
		for range rounds / 2 {
			_, err := drive.RunGC(l.ctx, vfs.GCOptions{ScanCloudOrphans: true, OrphanMinAge: new(time.Duration), Permanent: true, SkipSnapshot: true})
			if err != nil && !errors.Is(err, hsync.ErrGCRunning) {
				t.Errorf("drive: gc: %v", err)
			}
			time.Sleep(20 * time.Millisecond)
		}
	})
	// A drive that is in use, and says only once a day which packs it has.
	busy, busyDir := l.drive(), t.TempDir()
	wg.Go(func() {
		rng := rand.New(rand.NewSource(seed*100 + 99))
		for i := range rounds {
			name := fmt.Sprintf("d%02d.bin", i)
			b := make([]byte, 40<<10)
			_, _ = rng.Read(b)
			l.must(os.WriteFile(filepath.Join(busyDir, name), b, 0o644))
			n, err := busy.CreateFile(1, name, 0o644)
			if err == nil {
				_, err = busy.WriteAt(l.ctx, n.Ino, b, 0)
				busy.CloseFile(n.Ino)
			}
			if err == nil {
				err = busy.FlushAll(l.ctx)
			}
			if err != nil {
				t.Errorf("drive: write: %v", err)
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	})
	wg.Wait()

	_, _, err := busy.Evict("/")
	l.must(err)
	l.reads(busy, busyDir)
	l.reads(drive, pool)
	// Whatever went wrong before, the next backup puts it right.
	ours := make(map[string]bool)
	for _, m := range all {
		ours[l.backup(m).SnapshotID] = true
	}
	reader := l.machine(t.TempDir())
	_, err = reader.RunGC(l.ctx, false)
	l.must(err)
	list, err := reader.ListBackupSnapshots(l.ctx, "")
	l.must(err)
	for _, s := range list {
		files, ok := want[s.ID]
		if !ok && !ours[s.ID] {
			t.Errorf("snapshot %s was deleted, or was not whole, and is there", s.ID)
		}
		delete(want, s.ID)
		dst := t.TempDir()
		if _, err := reader.RestoreBackupSnapshot(l.ctx, s.ID, dst); err != nil {
			t.Errorf("snapshot %s of %s: %v", s.ID, s.RemotePrefix, err)
			continue
		}
		for name, n := range files {
			if got, err := os.ReadFile(filepath.Join(dst, name)); err != nil || string(got) != string(content[n]) {
				t.Errorf("snapshot %s has a wrong %s (%v)", s.ID, name, err)
			}
		}
	}
	for id := range want {
		t.Errorf("snapshot %s is gone, but nobody deleted it", id)
	}
	t.Logf("%d snapshots restored", len(list))
}
