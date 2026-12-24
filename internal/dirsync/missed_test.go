package dirsync

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/store"
)

// disks replaces the free space of every directory and the shared directories for temporary files.
type disks struct {
	free   map[string]int64 // of the directory or one above it
	shared []string
}

func fakeDisks(t *testing.T, d *disks) {
	space, dirs := diskSpace, sqliteSharedTmpDirs
	t.Cleanup(func() { diskSpace, sqliteSharedTmpDirs = space, dirs })
	sqliteSharedTmpDirs = func() []string { return d.shared }
	diskSpace = func(dir string) (int64, int64, error) {
		for p, n := range d.free {
			if dir == p || strings.HasPrefix(dir, p+string(filepath.Separator)) {
				return n, 1 << 40, nil
			}
		}
		return 0, 0, errors.New("no such disk")
	}
}

type backupTest struct {
	cfg   Config
	cloud store.Backend
	src   string
	fc    FolderConfig
}

// eachBackupMode runs a test for both ways to keep a backup, over a folder with a file and
// a database that has to be copied, because it is not in WAL mode.
func eachBackupMode(t *testing.T, test func(t *testing.T, b *backupTest)) {
	for _, snapshotOnly := range []bool{false, true} {
		t.Run(map[bool]string{false: "mirror", true: "snapshot-only"}[snapshotOnly], func(t *testing.T) {
			cloud, err := store.NewLocalDir(t.TempDir(), 0)
			if err != nil {
				t.Fatal(err)
			}
			b := &backupTest{cfg: DefaultConfig(t.TempDir(), [32]byte{1}), cloud: cloud, src: t.TempDir()}
			b.fc = FolderConfig{ID: "b", LocalDir: b.src, RemotePrefix: "/b", Mode: ModeBackup, BackupPolicy: PolicyMirror, AutoSnapshot: true, SnapshotOnly: snapshotOnly}
			db := openTestSQLiteDB(t, filepath.Join(b.src, "live.sqlite"), "DELETE")
			t.Cleanup(func() { _ = db.Close() })
			insertSQLiteRows(t, db, 200, 4096, 1)
			write(t, b.src, "notes", "v1")
			test(t, b)
		})
	}
}

// run is what "hollow backup run" does.
func (b *backupTest) run(t *testing.T) *FolderReport {
	t.Helper()
	m, err := NewManager(b.cfg, b.cloud, []FolderConfig{b.fc})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	rep, err := m.SyncOnce(context.Background(), SyncOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return &rep.Folders[0]
}

func (b *backupTest) restore(t *testing.T, snapshot string) string {
	t.Helper()
	m, err := NewManager(b.cfg, b.cloud, []FolderConfig{b.fc})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	dir := t.TempDir()
	if _, err := m.RestoreBackupSnapshot(context.Background(), snapshot, dir); err != nil {
		t.Fatal(err)
	}
	return dir
}

func countRows(t *testing.T, path string) (n int) {
	t.Helper()
	db, err := sql.Open("sqlite", sqliteFileURI(path, "mode=ro"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.QueryRow("SELECT count(*) FROM events").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func assertNoCopies(t *testing.T, dirs ...string) {
	t.Helper()
	for _, dir := range dirs {
		left, _ := filepath.Glob(filepath.Join(dir, "hollow-sqlite-*"))
		if len(left) > 0 {
			t.Errorf("copies left behind: %v", left)
		}
	}
}

// The state of hollow was on a small disk in memory. A database that had outgrown it was missing
// from every backup for 33 hours, and each of them reported success.
func TestDatabaseCopyGoesWhereThereIsRoom(t *testing.T) {
	eachBackupMode(t, func(t *testing.T, b *backupTest) {
		small, big := t.TempDir(), t.TempDir()
		fakeDisks(t, &disks{free: map[string]int64{b.cfg.DataDir: 100 << 10, small: 200 << 10, big: 1 << 39}, shared: []string{small, big}})
		rep := b.run(t)
		if len(rep.Missed) > 0 || len(rep.DeferredLocked) > 0 || rep.failedFiles() != nil || rep.SQLiteCopies != 1 {
			t.Fatalf("missed %v", rep.Missed)
		}
		assertNoCopies(t, sqliteTempDir(b.cfg.DataDir), small, big)
		if n := countRows(t, filepath.Join(b.restore(t, rep.SnapshotID), "live.sqlite")); n != 200 {
			t.Fatalf("%d rows restored", n)
		}
	})
}

func TestDatabaseWithoutRoomIsReportedAndTheRestIsBackedUp(t *testing.T) {
	eachBackupMode(t, func(t *testing.T, b *backupTest) {
		full := t.TempDir()
		d := &disks{free: map[string]int64{b.cfg.DataDir: 1 << 39, full: 1 << 20}, shared: []string{full}}
		fakeDisks(t, d)
		if rep := b.run(t); rep.failedFiles() != nil {
			t.Fatal(rep.failedFiles())
		}

		d.free[b.cfg.DataDir] = 1 << 20
		db := openTestSQLiteDB(t, filepath.Join(b.src, "live.sqlite"), "DELETE")
		defer db.Close()
		insertSQLiteRows(t, db, 50, 4096, 2)
		fresh := openTestSQLiteDB(t, filepath.Join(b.src, "new.sqlite"), "DELETE")
		defer fresh.Close()
		insertSQLiteRows(t, fresh, 300, 4096, 3)
		write(t, b.src, "notes", "v2")
		rep := b.run(t)
		if len(rep.Missed) != 2 || !rep.Missed[0].Failed || !rep.Missed[0].HasOlder || !rep.Missed[1].Failed || rep.Missed[1].HasOlder {
			t.Fatalf("missed %+v", rep.Missed)
		}
		err := (&SyncReport{Folders: []FolderReport{*rep}}).Err()
		for _, want := range []string{"live.sqlite", "new.sqlite", "MiB of temporary space", full + " has 1.0 MiB free", "older version", "no version"} {
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("the error does not mention %q: %v", want, err)
			}
		}
		if got := MissedFiles(b.cfg.DataDir, b.fc); len(got) != 2 || got[0].Passes != 1 {
			t.Fatalf("another process sees %+v", got)
		}
		dir := b.restore(t, rep.SnapshotID)
		if got := mustReadFile(t, filepath.Join(dir, "notes")); got != "v2" {
			t.Fatalf("the other file was not backed up: %q", got)
		}
		if n := countRows(t, filepath.Join(dir, "live.sqlite")); n != 200 {
			t.Fatalf("the older version is gone: %d rows", n)
		}

		if rep = b.run(t); len(rep.Missed) != 2 || rep.Missed[0].Passes != 2 {
			t.Fatalf("missed %+v", rep.Missed)
		}
		d.free[b.cfg.DataDir] = 1 << 39
		if rep = b.run(t); len(rep.Missed) > 0 || rep.failedFiles() != nil || len(MissedFiles(b.cfg.DataDir, b.fc)) > 0 {
			t.Fatalf("still missed: %+v", rep.Missed)
		}
		dir = b.restore(t, rep.SnapshotID)
		if live, fresh := countRows(t, filepath.Join(dir, "live.sqlite")), countRows(t, filepath.Join(dir, "new.sqlite")); live != 250 || fresh != 300 {
			t.Fatalf("restored %d and %d rows", live, fresh)
		}
	})
}

// A database that is busy for a moment is nothing to worry about, one that always is must be.
func TestBusyDatabaseFailsTheBackupOnlyAfterAWhile(t *testing.T) {
	timeout := sqliteBusyTimeout
	sqliteBusyTimeout = 20 * time.Millisecond
	t.Cleanup(func() { sqliteBusyTimeout = timeout })
	eachBackupMode(t, func(t *testing.T, b *backupTest) {
		now := time.Now()
		b.cfg.NowFn = func() time.Time { return now }
		db := openTestSQLiteDB(t, filepath.Join(b.src, "busy.sqlite"), "DELETE")
		defer db.Close()
		insertSQLiteRows(t, db, 20, 4096, 1)
		db.SetMaxOpenConns(1)
		if _, err := db.Exec("BEGIN EXCLUSIVE"); err != nil {
			t.Fatal(err)
		}
		for i, step := range []struct {
			after  time.Duration
			failed bool
		}{{0, false}, {time.Minute, false}, {time.Minute, false}, {time.Hour, true}} {
			now = now.Add(step.after)
			rep := b.run(t)
			if len(rep.Missed) != 1 || rep.Missed[0].Path != "busy.sqlite" || rep.Missed[0].Passes != i+1 || rep.Missed[0].Failed != step.failed || (rep.failedFiles() != nil) != step.failed {
				t.Fatalf("pass %d: %+v", i+1, rep.Missed)
			}
		}
		if _, err := db.Exec("COMMIT"); err != nil {
			t.Fatal(err)
		}
		if rep := b.run(t); len(rep.Missed) > 0 {
			t.Fatalf("still missed: %+v", rep.Missed)
		}
	})
}

func TestUnreadableFileDoesNotStopTheBackup(t *testing.T) {
	if runtime.GOOS == "windows" || os.Getuid() == 0 {
		t.Skip("everything is readable here")
	}
	eachBackupMode(t, func(t *testing.T, b *backupTest) {
		write(t, b.src, "a secret", "v1")
		b.run(t)
		write(t, b.src, "a secret", "v2, longer")
		write(t, b.src, "notes", "v2")
		p := filepath.Join(b.src, "a secret")
		if err := os.Chmod(p, 0); err != nil {
			t.Fatal(err)
		}
		rep := b.run(t)
		if err := rep.failedFiles(); err == nil || !strings.Contains(err.Error(), "a secret: cannot read it: permission denied") {
			t.Fatalf("missed %+v: %v", rep.Missed, err)
		}
		dir := b.restore(t, rep.SnapshotID)
		if secret, notes := mustReadFile(t, filepath.Join(dir, "a secret")), mustReadFile(t, filepath.Join(dir, "notes")); secret != "v1" || notes != "v2" {
			t.Fatalf("restored %q and %q", secret, notes)
		}
		if err := os.Chmod(p, 0o600); err != nil {
			t.Fatal(err)
		}
		if rep = b.run(t); len(rep.Missed) > 0 || mustReadFile(t, filepath.Join(b.restore(t, rep.SnapshotID), "a secret")) != "v2, longer" {
			t.Fatalf("still missed: %+v", rep.Missed)
		}
	})
}

// A copy that a crash left behind is removed by the next start, wherever it is, but never by a
// second process while the first one is working with it.
func TestDatabaseCopiesOfACrashAreRemoved(t *testing.T) {
	eachBackupMode(t, func(t *testing.T, b *backupTest) {
		shared := t.TempDir()
		fakeDisks(t, &disks{free: map[string]int64{b.cfg.DataDir: 1 << 10, shared: 1 << 39}, shared: []string{shared}})
		m, err := NewManager(b.cfg, b.cloud, []FolderConfig{b.fc})
		if err != nil {
			t.Fatal(err)
		}
		snap, err := copySQLite(context.Background(), b.cfg.DataDir, filepath.Join(b.src, "live.sqlite"))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(snap, shared) {
			t.Fatalf("the copy went to %s", snap)
		}
		own := filepath.Join(sqliteTempDir(b.cfg.DataDir), sqliteTempPrefix+"1.db")
		if err := os.WriteFile(own, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if other, err := NewManager(b.cfg, b.cloud, []FolderConfig{b.fc}); err == nil {
			_ = other.Close()
			t.Fatal("two processes work with the same state")
		}
		for _, p := range []string{snap, own} {
			if _, err := os.Stat(p); err != nil {
				t.Fatalf("a second process removed the copy: %v", err)
			}
		}
		_ = m.Close() // the process dies without removing them
		b.run(t)
		assertNoCopies(t, shared, sqliteTempDir(b.cfg.DataDir))
	})
}

func TestHasRoomKeepsDisksUsable(t *testing.T) {
	const gb = 1 << 30
	for _, c := range []struct {
		need, avail, total int64
		want               bool
	}{
		{5 * gb, 36 * gb, 96 * gb, true},
		{5 * gb, 5*gb + gb/2, 96 * gb, false},
		{39 * gb / 10, 39 * gb / 10, 39 * gb / 10, false}, // the case above, just before it failed
		{gb / 1000, gb / 2, 96 * gb, true},                // little space, but the copy hardly takes any
		{gb / 2, 6 * gb / 10, 2 * gb, true},
		{1, 0, gb, false},
	} {
		if got := hasRoom(c.need, c.avail, c.total); got != c.want {
			t.Errorf("hasRoom(%d, %d, %d) = %v", c.need, c.avail, c.total, got)
		}
	}
}

func TestMissedFilesSurviveJSON(t *testing.T) {
	in := MissedFile{Path: "a", Reason: "r", Since: time.Now().UTC().Truncate(time.Second), Passes: 2, HasOlder: true, Failed: true}
	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	var out MissedFile
	if err := json.Unmarshal(raw, &out); err != nil || !out.Since.Equal(in.Since) || out.Path != "a" || !out.Failed {
		t.Fatalf("%s -> %+v, %v", raw, out, err)
	}
}
