package dirsync

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
	hsync "github.com/wspl/hollow/internal/sync"
	"github.com/wspl/hollow/internal/vfs"
)

// vaultLab is a vault in a directory that several machines use.
type vaultLab struct {
	t     *testing.T
	ctx   context.Context
	cloud string
	key   [32]byte
	tweak func(*Config) // of new machines
}

func newVaultLab(t *testing.T) *vaultLab {
	l := &vaultLab{t: t, ctx: context.Background(), cloud: filepath.Join(t.TempDir(), "cloud")}
	_, _ = rand.Read(l.key[:])
	return l
}

func (l *vaultLab) store() *store.LocalDir {
	l.t.Helper()
	b, err := store.NewLocalDir(l.cloud, 0)
	l.must(err)
	return b
}

// backend is store, or with HOLLOW_TEST_DRIVE="<rclone.conf>:<section>:<folder>" an empty folder on Google
// Drive, for the tests that can do with either.
func (l *vaultLab) backend() store.Backend {
	l.t.Helper()
	at := strings.Split(os.Getenv("HOLLOW_TEST_DRIVE"), ":")
	if len(at) != 3 {
		return l.store()
	}
	cfg, err := store.LoadRcloneGDriveConfig(at[0], at[1], at[2])
	l.must(err)
	b, err := store.NewGDrive(l.ctx, *cfg)
	l.must(err)
	return b
}

func (l *vaultLab) must(err error) {
	l.t.Helper()
	if err != nil {
		l.t.Fatal(err)
	}
}

// machine opens hollow on a new machine that backs up dir.
func (l *vaultLab) machine(dir string, edit ...func(*FolderConfig)) *Manager {
	l.t.Helper()
	return l.machineOn(l.backend(), dir, edit...)
}

// removeAll removes a kind of files from the vault.
func (l *vaultLab) removeAll(kind string) {
	l.t.Helper()
	p := filepath.Join(l.cloud, kind)
	if kind != "packs" {
		p = filepath.Join(l.cloud, "sync", kind)
	}
	l.must(os.RemoveAll(p))
	l.must(os.MkdirAll(p, 0o700))
}

func (l *vaultLab) machineOn(b store.Backend, dir string, edit ...func(*FolderConfig)) *Manager {
	l.t.Helper()
	fc := FolderConfig{LocalDir: dir, RemotePrefix: "/backups/data", Mode: ModeBackup, AutoSnapshot: true, SnapshotOnly: true}
	for _, e := range edit {
		e(&fc)
	}
	cfg := DefaultConfig(l.t.TempDir(), l.key)
	cfg.TargetPackSize = 256 << 10
	if l.tweak != nil {
		l.tweak(&cfg)
	}
	m, err := NewManager(cfg, b, []FolderConfig{fc})
	l.must(err)
	l.t.Cleanup(func() { _ = m.Close() })
	return m
}

// fill writes n files of 64 KiB that do not compress, as if they had been there for a while.
func (l *vaultLab) fill(dir string, n int) {
	l.t.Helper()
	l.must(os.MkdirAll(dir, 0o755))
	for i := range n {
		b := make([]byte, 64<<10)
		_, _ = rand.Read(b)
		name := filepath.Join(dir, fmt.Sprintf("f%03d.bin", i))
		l.must(os.WriteFile(name, b, 0o644))
		at := time.Now().Add(-time.Hour)
		l.must(os.Chtimes(name, at, at))
	}
}

func (l *vaultLab) backup(m *Manager) FolderReport {
	l.t.Helper()
	rep, err := m.SyncOnce(l.ctx, SyncOptions{})
	l.must(err)
	l.must(rep.Err())
	return rep.Folders[0]
}

// restores checks that a new machine can restore a backup, and that it has the content of dir.
func (l *vaultLab) restores(snapID, dir string) {
	l.t.Helper()
	dst := l.t.TempDir()
	m := l.machine(l.t.TempDir())
	if _, err := m.RestoreBackupSnapshot(l.ctx, snapID, dst); err != nil {
		l.t.Fatalf("restore %s: %v", snapID, err)
	}
	l.same(dir, dst)
}

func (l *vaultLab) same(dir, dst string) {
	l.t.Helper()
	ents, err := os.ReadDir(dir)
	l.must(err)
	for _, e := range ents {
		want, err := os.ReadFile(filepath.Join(dir, e.Name()))
		l.must(err)
		if got, err := os.ReadFile(filepath.Join(dst, e.Name())); err != nil || !bytes.Equal(got, want) {
			l.t.Fatalf("%s differs (%v)", e.Name(), err)
		}
	}
}

func (l *vaultLab) packs() map[string]bool {
	l.t.Helper()
	list, err := l.store().ListPacks(l.ctx)
	l.must(err)
	out := make(map[string]bool)
	for _, p := range list {
		out[p.Name] = true
	}
	return out
}

// age makes everything in the vault look as if it had been uploaded earlier, by the machines given.
func (l *vaultLab) age(by time.Duration, machines ...*Manager) {
	l.t.Helper()
	for _, m := range machines {
		_, err := m.state.db.Exec(`UPDATE snapshot_packs SET created_ns = created_ns - ?`, int64(by))
		l.must(err)
	}
	l.must(filepath.Walk(l.cloud, func(p string, fi os.FileInfo, err error) error {
		if err != nil || fi.IsDir() {
			return err
		}
		at := fi.ModTime().Add(-by)
		return os.Chtimes(p, at, at)
	}))
}

// drive mounts the vault without a file system on top.
func (l *vaultLab) drive(edit ...func(*vfs.Config)) *vfs.FS {
	l.t.Helper()
	dir := l.t.TempDir()
	m, err := meta.Open(filepath.Join(dir, "meta.db"))
	l.must(err)
	c, err := cache.New(filepath.Join(dir, "staging"), filepath.Join(dir, "cache"), 64<<20)
	l.must(err)
	cfg := vfs.Config{}
	for _, e := range edit {
		e(&cfg)
	}
	f := vfs.New(cfg, pack.Config{}, l.key, m, c, l.backend())
	l.t.Cleanup(func() { f.Stop(); _ = m.Close() })
	return f
}

func TestDriveScanForOrphansKeepsBackups(t *testing.T) {
	l := newVaultLab(t)
	dir := t.TempDir()
	l.fill(dir, 20)
	snap := l.backup(l.machine(dir)).SnapshotID
	l.age(30 * 24 * time.Hour)

	rep, err := l.drive().RunGC(l.ctx, vfs.GCOptions{ScanCloudOrphans: true, Permanent: true})
	l.must(err)
	if rep.CloudOrphans != 0 {
		t.Errorf("%d packs of a backup are taken for orphans", rep.CloudOrphans)
	}
	l.restores(snap, dir)
}

func TestNewMachineDoesNotUploadWhatTheVaultHas(t *testing.T) {
	l := newVaultLab(t)
	dir := t.TempDir()
	l.fill(dir, 20)
	snap := l.backup(l.machine(dir)).SnapshotID

	restored := t.TempDir()
	m := l.machine(restored)
	_, err := m.RestoreBackupSnapshot(l.ctx, snap, restored)
	l.must(err)
	rep := l.backup(m)
	if rep.UploadedBytes != 0 {
		t.Errorf("uploaded %d bytes that the vault has", rep.UploadedBytes)
	}
	l.restores(rep.SnapshotID, dir)
}

// What backups have of a database that changes are pieces of many sizes. A new machine has to
// find them again, also when the database is in use before the first backup.
func TestNewMachineBacksUpARestoredDatabaseIncrementally(t *testing.T) {
	l := newVaultLab(t)
	open := func(dir string) *sql.DB {
		db, err := sql.Open("sqlite", filepath.Join(dir, "app.sqlite"))
		l.must(err)
		db.SetMaxOpenConns(1)
		l.t.Cleanup(func() { _ = db.Close() })
		return db
	}
	row := func() []byte {
		b := make([]byte, 1000)
		_, _ = rand.Read(b)
		return b
	}
	dir := t.TempDir()
	db := open(dir)
	_, err := db.Exec(`PRAGMA journal_mode=WAL; CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)`)
	l.must(err)
	tx, err := db.Begin()
	l.must(err)
	for i := range 8000 {
		_, err = tx.Exec(`INSERT INTO t VALUES(?,?)`, i, row())
		l.must(err)
	}
	l.must(tx.Commit())
	m := l.machine(dir)
	first := l.backup(m)
	var snap string
	for r := range 6 {
		for i := range 10 {
			_, err = db.Exec(`UPDATE t SET v=? WHERE id=?`, row(), (r*1009+i*797)%8000)
			l.must(err)
		}
		snap = l.backup(m).SnapshotID
	}

	for _, used := range []bool{false, true} {
		restored := t.TempDir()
		n := l.machine(restored)
		_, err = n.RestoreBackupSnapshot(l.ctx, snap, restored)
		l.must(err)
		if used {
			_, err = open(restored).Exec(`UPDATE t SET v=? WHERE id=4000`, row())
			l.must(err)
		}
		rep := l.backup(n)
		if rep.UploadedBytes > first.UploadedBytes/50 {
			t.Errorf("used=%v: uploaded %d KiB of %d KiB", used, rep.UploadedBytes>>10, first.UploadedBytes>>10)
		}
		again := t.TempDir()
		_, err = l.machine(t.TempDir()).RestoreBackupSnapshot(l.ctx, rep.SnapshotID, again)
		l.must(err)
		var got, want int
		l.must(open(again).QueryRow(`SELECT count(*) + sum(length(v)) FROM t`).Scan(&got))
		l.must(db.QueryRow(`SELECT count(*) + sum(length(v)) FROM t`).Scan(&want))
		if got != want {
			t.Errorf("used=%v: the restored database differs", used)
		}
		// Nothing of this is kept once the folder has a backup.
		if left, err := n.state.set(`SELECT rel_path FROM snapshot_entries WHERE folder_id = ? UNION SELECT rel_path FROM snapshot_pages WHERE folder_id = ?`, restoredFolder, restoredFolder); err != nil || len(left) != 0 {
			t.Errorf("used=%v: left behind: %v (%v)", used, left, err)
		}
	}
}

func TestGCFindsPacksOfMachinesThatAreGone(t *testing.T) {
	l := newVaultLab(t)
	dir := t.TempDir()
	l.fill(dir, 20)
	old := l.backup(l.machine(dir)).SnapshotID

	other := t.TempDir()
	l.fill(other, 4)
	m := l.machine(other)
	kept := l.backup(m).SnapshotID
	l.must(m.DeleteBackupSnapshot(l.ctx, old))
	l.age(30 * 24 * time.Hour)
	before := len(l.packs())

	rep, err := m.RunGCWithOptions(l.ctx, GCOptions{ScanOrphans: true})
	l.must(err)
	if rep.OrphanPacks == 0 || len(l.packs()) != before-rep.OrphanPacks {
		t.Errorf("removed %d packs of a machine that is gone; %d of %d packs are left", rep.OrphanPacks, len(l.packs()), before)
	}
	l.restores(kept, other)
}

// importBackup makes a backup the content of a new drive.
func (l *vaultLab) importBackup(snapID string, edit ...func(*vfs.Config)) *vfs.FS {
	l.t.Helper()
	f := l.drive(edit...)
	_, err := vfs.ImportBackupSnapshot(l.ctx, l.key, l.backend(), f.Meta(), vfs.ImportBackupOptions{SnapshotID: snapID})
	l.must(err)
	return f
}

// reads checks that a drive has the files of dir, all from the vault.
func (l *vaultLab) reads(f *vfs.FS, dir string) {
	l.t.Helper()
	ents, err := os.ReadDir(dir)
	l.must(err)
	for _, e := range ents {
		want, err := os.ReadFile(filepath.Join(dir, e.Name()))
		l.must(err)
		n, err := f.LookupPath("/" + e.Name())
		l.must(err)
		got := make([]byte, n.Size)
		if _, err := f.ReadAt(l.ctx, n.Ino, got, 0); err != nil || !bytes.Equal(got, want) {
			l.t.Fatalf("the drive cannot read %s (%v)", e.Name(), err)
		}
	}
}

func TestBackupGCKeepsWhatADriveUses(t *testing.T) {
	for _, repack := range []bool{false, true} {
		t.Run(fmt.Sprintf("repack=%v", repack), func(t *testing.T) {
			l := newVaultLab(t)
			dir := t.TempDir()
			l.fill(dir, 20)
			m := l.machine(dir)
			snap := l.backup(m).SnapshotID
			drive := l.importBackup(snap)
			if repack {
				// One of the files stays in a backup, so its pack is worth rewriting.
				want := t.TempDir()
				l.must(os.CopyFS(want, os.DirFS(dir)))
				for i := 1; i < 20; i++ {
					l.must(os.Remove(filepath.Join(dir, fmt.Sprintf("f%03d.bin", i))))
				}
				l.backup(m)
				dir = want
			}
			l.must(m.DeleteBackupSnapshot(l.ctx, snap))
			l.age(30 * 24 * time.Hour)
			_, err := m.RunGCWithOptions(l.ctx, GCOptions{AllowRepack: repack, ScanOrphans: true, Permanent: true})
			l.must(err)
			l.reads(drive, dir)
		})
	}
}

// put fills dir and writes its files to a drive, which keeps none of them here.
func (l *vaultLab) put(f *vfs.FS, dir string) {
	l.t.Helper()
	l.fill(dir, 5)
	ents, err := os.ReadDir(dir)
	l.must(err)
	for _, e := range ents {
		b, err := os.ReadFile(filepath.Join(dir, e.Name()))
		l.must(err)
		n, err := f.CreateFile(1, e.Name(), 0o644)
		l.must(err)
		_, err = f.WriteAt(l.ctx, n.Ino, b, 0)
		l.must(err)
		f.CloseFile(n.Ino)
	}
	l.must(f.FlushAll(l.ctx))
	_, _, err = f.Evict("/")
	l.must(err)
}

// v0.5.2 and older do not list the packs of a drive, but upload its metadata.
func TestGCKeepsWhatAnOldDriveUses(t *testing.T) {
	for _, delta := range []bool{false, true} {
		t.Run(fmt.Sprintf("delta=%v", delta), func(t *testing.T) {
			l := newVaultLab(t)
			old, dir := l.drive(), t.TempDir()
			l.put(old, dir)
			_, err := old.SnapshotMetaIncremental(l.ctx)
			l.must(err)
			if delta {
				l.must(old.Unlink(1, "f000.bin"))
				l.must(os.Remove(filepath.Join(dir, "f000.bin")))
				d, err := old.Mkdir(1, "more", 0o755)
				l.must(err)
				b := bytes.Repeat([]byte("later"), 1000)
				n, err := old.CreateFile(d.Ino, "late.bin", 0o644)
				l.must(err)
				_, err = old.WriteAt(l.ctx, n.Ino, b, 0)
				l.must(err)
				old.CloseFile(n.Ino)
				l.must(old.FlushAll(l.ctx))
				res, err := old.SnapshotMetaIncremental(l.ctx)
				l.must(err)
				if res.Kind != "delta" {
					t.Fatalf("uploaded a %s", res.Kind)
				}
			}
			before := len(l.packs())
			l.must(os.RemoveAll(filepath.Join(l.cloud, "sync", "drives")))
			l.age(30 * 24 * time.Hour)

			rep, err := l.machine(t.TempDir()).RunGCWithOptions(l.ctx, GCOptions{ScanOrphans: true, Permanent: true})
			l.must(err)
			drep, err := l.drive().RunGC(l.ctx, vfs.GCOptions{ScanCloudOrphans: true, Permanent: true})
			l.must(err)
			if rep.OrphansRemoved+rep.OrphansUnclear+drep.CloudOrphans+drep.OrphansUnclear != 0 || len(l.packs()) != before {
				t.Errorf("removed packs that the drive uses: %+v, %+v", rep, drep)
			}
			_, _, err = old.Evict("/")
			l.must(err)
			l.reads(old, dir)
		})
	}
}

// What a drive has uploaded since it last listed its packs is not taken for an orphan.
func TestGCLeavesAloneWhatADriveMayHaveUploaded(t *testing.T) {
	l := newVaultLab(t)
	f, dir := l.drive(), t.TempDir()
	l.put(f, dir) // the list was written before the first pack, so it is empty
	zero := new(time.Duration)
	rep, err := l.machine(t.TempDir()).RunGCWithOptions(l.ctx, GCOptions{ScanOrphans: true, GracePeriod: zero})
	l.must(err)
	if rep.OrphansRemoved != 0 || rep.OrphansUnclear == 0 {
		t.Errorf("%+v", rep)
	}
	l.reads(f, dir)
}

func TestGCMovesPacksToTheTrash(t *testing.T) {
	for _, permanent := range []bool{false, true} {
		l := newVaultLab(t)
		dir := t.TempDir()
		l.fill(dir, 8)
		m := l.machine(dir)
		l.must(m.DeleteBackupSnapshot(l.ctx, l.backup(m).SnapshotID))
		rep, err := m.RunGCWithOptions(l.ctx, GCOptions{Permanent: permanent})
		l.must(err)
		trash, err := filepath.Glob(filepath.Join(l.cloud, "trash", "*.hpk"))
		l.must(err)
		want := rep.HardDeleted
		if permanent {
			want = 0
		}
		if rep.HardDeleted == 0 || len(l.packs()) != 0 || len(trash) != want {
			t.Errorf("permanent=%v: removed %d packs, %d are in the trash", permanent, rep.HardDeleted, len(trash))
		}
	}
}

func TestNewMachineCanBackUpDespiteADamagedSnapshot(t *testing.T) {
	l := newVaultLab(t)
	dir := t.TempDir()
	l.fill(dir, 4)
	snap := l.backup(l.machine(dir)).SnapshotID
	l.must(os.WriteFile(filepath.Join(l.cloud, "sync", "backups", "other.bsnap.enc"), []byte("not a snapshot"), 0o600))
	restored := t.TempDir()
	m := l.machine(restored)
	_, err := m.RestoreBackupSnapshot(l.ctx, snap, restored)
	l.must(err)
	if rep := l.backup(m); rep.UploadedBytes != 0 {
		t.Errorf("uploaded %d bytes that the vault has", rep.UploadedBytes)
	}
	// Nobody can tell what the damaged one needs.
	before := l.packs()
	if _, err := m.RunGCWithOptions(l.ctx, GCOptions{ScanOrphans: true, Permanent: true}); err == nil {
		t.Error("gc ran although it could not read a snapshot")
	}
	if len(l.packs()) != len(before) {
		t.Error("gc removed packs although it could not read a snapshot")
	}
}

func TestDriveScanForOrphansKeepsOtherUsers(t *testing.T) {
	t.Run("drive", func(t *testing.T) {
		l := newVaultLab(t)
		dir := t.TempDir()
		other := l.drive()
		l.put(other, dir)
		l.age(30 * 24 * time.Hour)
		rep, err := l.drive().RunGC(l.ctx, vfs.GCOptions{ScanCloudOrphans: true, Permanent: true})
		l.must(err)
		if rep.CloudOrphans != 0 {
			t.Errorf("%d packs of another drive are taken for orphans", rep.CloudOrphans)
		}
		l.reads(other, dir)
	})
	t.Run("sync folder", func(t *testing.T) {
		l := newVaultLab(t)
		dir := t.TempDir()
		l.fill(dir, 5)
		sync := func(fc *FolderConfig) {
			fc.Mode, fc.SnapshotOnly, fc.AutoSnapshot, fc.RemotePrefix = ModeBidirectional, false, false, "/notes"
		}
		l.backup(l.machine(dir, sync))
		l.age(30 * 24 * time.Hour)
		rep, err := l.drive().RunGC(l.ctx, vfs.GCOptions{ScanCloudOrphans: true, Permanent: true})
		l.must(err)
		if rep.CloudOrphans != 0 {
			t.Errorf("%d packs of a sync folder are taken for orphans", rep.CloudOrphans)
		}
		joined := t.TempDir()
		l.backup(l.machine(joined, sync))
		for i := range 5 {
			name := fmt.Sprintf("f%03d.bin", i)
			want, _ := os.ReadFile(filepath.Join(dir, name))
			if got, err := os.ReadFile(filepath.Join(joined, name)); err != nil || !bytes.Equal(got, want) {
				t.Fatalf("a new device did not get %s (%v)", name, err)
			}
		}
	})
}

// hookedVault calls functions before something happens in the vault.
type hookedVault struct {
	*store.LocalDir
	putObject  func(path string)
	putErr     func() error // of objects
	listing    func(prefix string)
	listPacks  func() error
	removePack func()
}

func (v *hookedVault) PutObject(ctx context.Context, path string, data []byte) (string, error) {
	if v.putObject != nil {
		v.putObject(path)
	}
	if v.putErr != nil {
		if err := v.putErr(); err != nil {
			return "", err
		}
	}
	return v.LocalDir.PutObject(ctx, path, data)
}

func (v *hookedVault) ListObjects(ctx context.Context, prefix string) ([]store.SnapshotInfo, error) {
	if v.listing != nil {
		v.listing(prefix)
	}
	return v.LocalDir.ListObjects(ctx, prefix)
}

func (v *hookedVault) Trash(ctx context.Context, id string) error {
	if v.removePack != nil && strings.HasSuffix(id, ".hpk") {
		v.removePack()
	}
	return v.LocalDir.Trash(ctx, id)
}

func (v *hookedVault) ListPacks(ctx context.Context) ([]store.SnapshotInfo, error) {
	if v.listPacks != nil {
		if err := v.listPacks(); err != nil {
			return nil, err
		}
	}
	return v.LocalDir.ListPacks(ctx)
}

// A snapshot that lacks something must not stay: nobody could tell what it needs, and no gc would
// run anymore. It is published before that is known, and hollow may not get to look right away.
func TestIncompleteSnapshotIsDeletedLater(t *testing.T) {
	defer func(d time.Duration) { listingDelay = d }(listingDelay)
	listingDelay = 0
	for _, lose := range []string{"packs", "trees"} {
		for _, watching := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s watching=%v", lose, watching), func(t *testing.T) {
				l := newVaultLab(t)
				dir := t.TempDir()
				l.fill(dir, 20)
				v := &hookedVault{LocalDir: l.store()}
				m := l.machineOn(v, dir)
				whole := l.backup(m).SnapshotID

				// The files of the first snapshot are gone, and what the second one shares with it.
				l.must(os.WriteFile(filepath.Join(dir, "second.txt"), []byte("second"), 0o644))
				v.putObject = func(path string) {
					if strings.HasPrefix(path, hsync.PrefixBackups) {
						v.putObject = nil
						l.must(hsync.DeleteBackupSnapshot(l.ctx, l.machine(t.TempDir()).syncStore, whole))
						l.removeAll(lose)
					}
				}
				opts := SyncOptions{}
				if watching {
					m.packsChecked = time.Now()
					opts.UseQuiescence = true
				} else {
					v.listPacks = func() error {
						v.listPacks = nil
						return errOffline
					}
				}
				if _, err := m.SyncOnce(l.ctx, opts); watching && err != nil || !watching && !errors.Is(err, errOffline) {
					t.Fatalf("backup: %v", err)
				}
				if list, err := m.ListBackupSnapshots(l.ctx, ""); err != nil || len(list) != 1 {
					t.Fatalf("%d snapshots, %v", len(list), err)
				}

				m.packsChecked = time.Time{}
				l.must(os.WriteFile(filepath.Join(dir, "third.txt"), []byte("third"), 0o644))
				last := l.backup(m).SnapshotID
				list, err := m.ListBackupSnapshots(l.ctx, "")
				l.must(err)
				if len(list) != 1 || list[0].ID != last {
					t.Errorf("%d snapshots are left, one was expected", len(list))
				}
				l.restores(last, dir)
				_, err = l.machine(t.TempDir()).RunGC(l.ctx, false)
				l.must(err)
				if left, err := m.state.unchecked(); err != nil || len(left) != 0 {
					t.Errorf("not settled: %v, %v", left, err)
				}
			})
		}
	}
}

// One snapshot that lacks something is no reason for not repacking the others.
func TestGCRepacksDespiteABrokenSnapshot(t *testing.T) {
	l := newVaultLab(t)
	broken, whole := t.TempDir(), t.TempDir()
	l.fill(broken, 20)
	l.fill(whole, 20)
	m, other := l.machine(broken), l.machine(whole, func(fc *FolderConfig) { fc.RemotePrefix = "/backups/whole" })
	l.backup(m)
	files, err := filepath.Glob(filepath.Join(l.cloud, "packs", "*", "*.hpk"))
	l.must(err)
	if len(files) < 2 {
		t.Fatalf("%d packs", len(files))
	}
	for i, f := range files {
		if i%2 == 0 {
			l.must(os.Remove(f))
		}
	}
	snap := l.backup(other).SnapshotID
	l.age(48*time.Hour, m, other)
	rep, err := m.RunGCWithOptions(l.ctx, GCOptions{AllowRepack: true, MinPackSize: 4 << 20, TargetPackSize: 4 << 20})
	l.must(err)
	if rep.RepackedPacks == 0 {
		t.Error("nothing was repacked")
	}
	l.restores(snap, whole)
}

// Repacking writes snapshots again. One that is deleted meanwhile must not come back.
func TestSnapshotDeletedDuringGCStaysDeleted(t *testing.T) {
	l := newVaultLab(t)
	dir := t.TempDir()
	l.fill(dir, 20)
	m := l.machine(dir)
	first := l.backup(m).SnapshotID
	l.must(os.WriteFile(filepath.Join(dir, "second.txt"), []byte("second"), 0o644))
	second := l.backup(m).SnapshotID
	l.age(48*time.Hour, m)

	other := l.machine(t.TempDir())
	v := &hookedVault{LocalDir: l.store()}
	var once sync.Once
	v.putObject = func(path string) {
		if strings.HasPrefix(path, hsync.PrefixBackups) {
			once.Do(func() { l.must(other.DeleteBackupSnapshot(l.ctx, first)) })
		}
	}
	rep, err := l.machineOn(v, t.TempDir()).RunGCWithOptions(l.ctx, GCOptions{AllowRepack: true, MinPackSize: 4 << 20, TargetPackSize: 8 << 20, Permanent: true})
	l.must(err)
	if rep.RewrittenSnapshots != 2 {
		t.Fatalf("%d snapshots were written, the test expects 2", rep.RewrittenSnapshots)
	}
	list, err := m.ListBackupSnapshots(l.ctx, "")
	l.must(err)
	if len(list) != 1 || list[0].ID != second {
		t.Errorf("snapshots after the gc: %+v", list)
	}
	l.restores(second, dir)
	if left, _ := filepath.Glob(filepath.Join(l.cloud, "sync", "gc", "*")); len(left) != 0 {
		t.Errorf("left behind: %v", left)
	}
	if err := m.DeleteBackupSnapshot(l.ctx, first); !errors.Is(err, hsync.ErrNoSnapshot) {
		t.Errorf("deleted twice: %v", err)
	}
}

// viaSync makes a folder one whose backups go through sync, as without --snapshot-only.
func viaSync(fc *FolderConfig) { fc.SnapshotOnly = false }

// synced makes a folder one that is kept the same on several machines.
func synced(fc *FolderConfig) {
	fc.Mode, fc.SnapshotOnly, fc.AutoSnapshot = ModeBidirectional, false, false
}

func TestGCOfPacksThatSyncKnows(t *testing.T) {
	repack := GCOptions{AllowRepack: true, MinPackSize: 4 << 20, TargetPackSize: 8 << 20, Permanent: true}
	small := func(l *vaultLab, m *Manager, dir string) (snap string) {
		l.t.Helper()
		for i := range 5 {
			b := make([]byte, 50<<10)
			_, _ = rand.Read(b)
			l.must(os.WriteFile(filepath.Join(dir, fmt.Sprintf("s%d.bin", i)), b, 0o644))
			snap = l.backup(m).SnapshotID
		}
		return snap
	}

	// The old packs stay until all devices know the new ones. That is no reason to repack them again.
	t.Run("repacked once", func(t *testing.T) {
		l := newVaultLab(t)
		dir, otherDir := t.TempDir(), t.TempDir()
		m, other := l.machine(dir, viaSync), l.machine(otherDir, viaSync, func(fc *FolderConfig) { fc.RemotePrefix = "/other" })
		l.fill(otherDir, 1)
		l.backup(other)
		snap := small(l, m, dir)
		for i := range 3 {
			rep, err := m.RunGCWithOptions(l.ctx, repack)
			l.must(err)
			if (rep.RepackedPacks > 0) != (i == 0) {
				t.Errorf("gc %d repacked %d packs", i, rep.RepackedPacks)
			}
			l.restores(snap, dir)
		}
	})

	// Whoever joins the vault after a gc has only the vault to learn from where the blobs are.
	t.Run("killed after removing packs", func(t *testing.T) {
		l := newVaultLab(t)
		dir := t.TempDir()
		v := &hookedVault{LocalDir: l.store()}
		notes := func(fc *FolderConfig) {
			fc.Mode, fc.SnapshotOnly, fc.AutoSnapshot, fc.RemotePrefix = ModeBidirectional, false, false, "/notes"
		}
		m := l.machineOn(v, dir, notes)
		small(l, m, dir)
		var removed atomic.Int32
		v.removePack = func() { removed.Add(1) }
		v.putErr = func() error {
			if removed.Load() > 0 {
				return errOffline
			}
			return nil
		}
		_, err := m.RunGCWithOptions(l.ctx, repack)
		if removed.Load() == 0 {
			t.Fatalf("no pack was removed (%v)", err)
		}
		joined := t.TempDir()
		l.backup(l.machine(joined, notes))
		l.same(dir, joined)
	})

	// A first upload can take days, and nothing in the vault names its packs until it is done.
	t.Run("removed before they were published", func(t *testing.T) {
		defer func(d time.Duration) { uploadRecheckAge = d }(uploadRecheckAge)
		uploadRecheckAge = 0
		l := newVaultLab(t)
		dir := t.TempDir()
		l.fill(dir, 20)
		v := &hookedVault{LocalDir: l.store()}
		m := l.machineOn(v, dir, viaSync)
		removed := 0
		v.putObject = func(path string) {
			if strings.HasPrefix(path, "journals/") && removed == 0 {
				rep, err := l.drive().RunGC(l.ctx, vfs.GCOptions{ScanCloudOrphans: true, OrphanMinAge: new(time.Duration), Permanent: true})
				l.must(err)
				removed = rep.CloudOrphans
			}
		}
		snap := l.backup(m).SnapshotID
		if removed == 0 {
			t.Fatal("no pack was removed")
		}
		l.restores(snap, dir)
		joined := t.TempDir()
		l.backup(l.machine(joined, synced))
		l.same(dir, joined)
	})

	// A machine was interrupted after its uploads. Days later, it goes on while a gc is running.
	for when, kind := range map[string]func(*FolderConfig){
		"before it reads the snapshots": viaSync,
		"before it removes packs":       synced,
	} {
		t.Run("published by another machine "+when, func(t *testing.T) {
			l := newVaultLab(t)
			dir := t.TempDir()
			l.fill(dir, 20)
			theirs := &hookedVault{LocalDir: l.store(), putErr: func() error { return errOffline }}
			m := l.machineOn(theirs, dir, kind)
			if _, err := m.SyncOnce(l.ctx, SyncOptions{}); !errors.Is(err, errOffline) {
				t.Fatal(err)
			}
			theirs.putErr = nil
			l.age(100 * time.Hour)

			resumed := false
			resume := func() {
				if !resumed {
					resumed = true
					l.backup(m)
				}
			}
			ours := &hookedVault{LocalDir: l.store()}
			opts := repack
			if when == "before it removes packs" {
				opts.ScanOrphans = true
				var mu sync.Mutex
				ours.removePack = func() {
					mu.Lock()
					defer mu.Unlock()
					resume()
				}
			} else {
				ours.listing = func(prefix string) {
					if prefix == hsync.PrefixBackups {
						resume()
					}
				}
			}
			_, err := l.machineOn(ours, t.TempDir()).RunGCWithOptions(l.ctx, opts)
			l.must(err)
			if !resumed {
				t.Fatal("the other machine did not go on")
			}
			joined := t.TempDir()
			l.backup(l.machine(joined, synced))
			l.same(dir, joined)
		})
	}

	// To the gc, the content is dead until it hears that a file has it again.
	t.Run("used again meanwhile", func(t *testing.T) {
		l := newVaultLab(t)
		l.tweak = func(cfg *Config) { cfg.PackGrace, cfg.TombstoneGrace = 1, 1 }
		dir := t.TempDir()
		l.must(os.WriteFile(filepath.Join(dir, "stays.txt"), []byte("stays"), 0o644))
		v := &hookedVault{LocalDir: l.store()}
		m := l.machineOn(v, dir, viaSync)
		l.backup(m)
		l.fill(dir, 20)
		gc := l.machine(t.TempDir(), viaSync, func(fc *FolderConfig) { fc.RemotePrefix = "/other" })
		first := l.backup(m).SnapshotID
		l.backup(gc)

		away := t.TempDir()
		move := func(from, to string) {
			for i := range 20 {
				name := fmt.Sprintf("f%03d.bin", i)
				l.must(os.Rename(filepath.Join(from, name), filepath.Join(to, name)))
			}
		}
		move(dir, away)
		l.backup(m)
		l.must(m.DeleteBackupSnapshot(l.ctx, first))
		l.backup(gc)
		move(away, dir)
		dropped := 0
		v.putObject = func(path string) {
			if strings.HasPrefix(path, "journals/") && dropped == 0 {
				rep, err := gc.RunGCWithOptions(l.ctx, GCOptions{Permanent: true, GracePeriod: new(time.Duration)})
				l.must(err)
				dropped = rep.TombstonedPacks
			}
		}
		snap := l.backup(m).SnapshotID
		if dropped == 0 {
			t.Fatal("the gc did not drop the packs")
		}
		l.restores(snap, dir)
		for range 3 {
			_, err := gc.RunGCWithOptions(l.ctx, GCOptions{Permanent: true, GracePeriod: new(time.Duration)})
			l.must(err)
			l.backup(m)
		}
		l.restores(snap, dir)
		joined := t.TempDir()
		l.backup(l.machine(joined, synced))
		l.same(dir, joined)
	})

	// The machine that repacks does not know the other device yet, so it does not wait for it.
	t.Run("snapshot published meanwhile", func(t *testing.T) {
		l := newVaultLab(t)
		dir := t.TempDir()
		gc := l.machine(dir, viaSync)
		snap := small(l, gc, dir)
		restored := t.TempDir()
		v := &hookedVault{LocalDir: l.store()}
		m := l.machineOn(v, restored, viaSync, func(fc *FolderConfig) { fc.RemotePrefix = "/backups/second" })
		_, err := m.RestoreBackupSnapshot(l.ctx, snap, restored)
		l.must(err)
		ran := false
		v.putObject = func(path string) {
			if strings.HasPrefix(path, hsync.PrefixBackups) && !ran {
				ran = true
				l.must(os.RemoveAll(filepath.Join(l.cloud, "sync", "devices", m.eng.DeviceID())))
				rep, err := gc.RunGCWithOptions(l.ctx, repack)
				l.must(err)
				if rep.HardDeleted == 0 {
					t.Error("no pack was removed")
				}
			}
		}
		last := l.backup(m).SnapshotID
		if !ran {
			t.Fatal("no gc ran")
		}
		l.restores(last, restored)
		list, err := m.ListBackupSnapshots(l.ctx, "")
		l.must(err)
		for _, s := range list {
			_, err := l.machine(t.TempDir()).RestoreBackupSnapshot(l.ctx, s.ID, t.TempDir())
			if err != nil {
				t.Errorf("restore %s: %v", s.ID, err)
			}
		}
	})
}

// Another machine may remove packs that this one still has in its books: its snapshots with them
// were deleted, or they were repacked.
func TestBackupNoticesThatPacksAreGone(t *testing.T) {
	change := func(l *vaultLab, dir string) {
		l.must(os.WriteFile(filepath.Join(dir, "new.txt"), []byte("one more"), 0o644))
	}
	t.Run("snapshot deleted elsewhere", func(t *testing.T) {
		l := newVaultLab(t)
		dir := t.TempDir()
		l.fill(dir, 20)
		m := l.machine(dir)
		snap := l.backup(m).SnapshotID
		l.age(48*time.Hour, m)
		other := l.machine(t.TempDir())
		l.must(other.DeleteBackupSnapshot(l.ctx, snap))
		l.must(os.RemoveAll(filepath.Join(l.cloud, "packs")))
		l.store() // creates the empty folder
		change(l, dir)
		l.restores(l.backup(m).SnapshotID, dir)
	})
	t.Run("repacked elsewhere", func(t *testing.T) {
		l := newVaultLab(t)
		dir := t.TempDir()
		l.fill(dir, 20)
		m := l.machine(dir)
		l.backup(m)
		gc := func() int {
			rep, err := l.machine(t.TempDir()).RunGCWithOptions(l.ctx, GCOptions{AllowRepack: true, MinPackSize: 4 << 20, TargetPackSize: 8 << 20, Permanent: true})
			l.must(err)
			return rep.RepackedPacks
		}
		if n := gc(); n != 0 {
			t.Fatalf("repacked %d packs that another machine has just uploaded", n)
		}
		l.age(48*time.Hour, m)
		if gc() == 0 {
			t.Fatal("nothing was repacked")
		}
		change(l, dir)
		rep := l.backup(m)
		if rep.UploadedBytes > 64<<10 {
			t.Errorf("uploaded %d bytes again that the vault has in other packs", rep.UploadedBytes)
		}
		l.restores(rep.SnapshotID, dir)
	})
	t.Run("own snapshots deleted", func(t *testing.T) {
		l := newVaultLab(t)
		dir := t.TempDir()
		l.fill(dir, 20)
		m := l.machine(dir)
		l.must(m.DeleteBackupSnapshot(l.ctx, l.backup(m).SnapshotID))
		_, err := m.RunGCWithOptions(l.ctx, GCOptions{Permanent: true})
		l.must(err)
		change(l, dir)
		l.restores(l.backup(m).SnapshotID, dir)
	})
	t.Run("file lists pruned elsewhere", func(t *testing.T) {
		defer func(n int) { hsync.BackupMerkleShardThreshold = n }(hsync.BackupMerkleShardThreshold)
		hsync.BackupMerkleShardThreshold = 8
		l := newVaultLab(t)
		dir := t.TempDir()
		l.fill(dir, 20)
		m := l.machine(dir)
		l.backup(m)
		l.must(os.RemoveAll(filepath.Join(l.cloud, "sync", "trees")))
		change(l, dir)
		l.restores(l.backup(m).SnapshotID, dir)
	})
}
