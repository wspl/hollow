package dirsync

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// bank is a database in which any consistent state has the same total, spread over many pages.
type bank struct {
	*sql.DB
	path string
}

const (
	bankAccounts = 4000
	bankTotal    = bankAccounts * 1000
)

func openBank(t *testing.T, path string, pageSize int) bank {
	t.Helper()
	db, err := sql.Open("sqlite", sqliteFileURI(path, fmt.Sprintf("_pragma=page_size(%d)&_pragma=journal_mode(WAL)&_pragma=busy_timeout(10000)&_pragma=synchronous(OFF)", pageSize)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	db.SetMaxOpenConns(1)
	for _, q := range []string{
		"CREATE TABLE accounts (id INTEGER PRIMARY KEY, balance INTEGER, note BLOB)",
		"CREATE INDEX by_balance ON accounts(balance)",
		fmt.Sprintf("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<%d) INSERT INTO accounts SELECT i, 1000, randomblob(900) FROM n", bankAccounts),
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	return bank{db, path}
}

// transfer moves money between accounts far apart, and changes the size of their rows.
func (b bank) transfer(t *testing.T, r *rand.Rand) {
	tx, err := b.Begin()
	if err != nil {
		t.Error(err)
		return
	}
	defer tx.Rollback()
	n := r.Intn(500)
	for _, q := range []string{"balance-?", "balance+?"} {
		if _, err := tx.Exec("UPDATE accounts SET balance="+q+", note=randomblob(?) WHERE id=?", n, 500+r.Intn(900), 1+r.Intn(bankAccounts)); err != nil {
			t.Error(err)
			return
		}
	}
	if err := tx.Commit(); err != nil {
		t.Error(err)
	}
}

// checkpoint fails if anybody still reads an older state.
func (b bank) checkpoint(t *testing.T) (free bool) {
	t.Helper()
	var busy, log, moved int
	if err := b.QueryRow("PRAGMA wal_checkpoint(TRUNCATE)").Scan(&busy, &log, &moved); err != nil {
		t.Fatal(err)
	}
	return busy == 0
}

func checkBank(t *testing.T, path string) {
	t.Helper()
	db, err := sql.Open("sqlite", sqliteFileURI(path, "mode=ro"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var state, mode string
	var n, sum int
	if err := db.QueryRow("PRAGMA integrity_check").Scan(&state); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow("PRAGMA journal_mode").Scan(&mode); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow("SELECT count(*), sum(balance) FROM accounts").Scan(&n, &sum); err != nil {
		t.Fatal(err)
	}
	if state != "ok" || mode != "delete" || n != bankAccounts || sum != bankTotal {
		t.Fatalf("integrity %s, mode %s, %d accounts with %d in total", state, mode, n, sum)
	}
}

func readStream(t *testing.T, path string, atMost int, between func()) []byte {
	t.Helper()
	s, err := openSQLiteStream(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	var out []byte
	buf := make([]byte, atMost)
	for off := int64(0); off < s.size; {
		p := buf[:min(int64(1+rand.Intn(atMost)), s.size-off)]
		n, err := s.ReadAt(p, off)
		if err != nil || n != len(p) {
			t.Fatalf("read %d of %d bytes at %d of %d: %v", n, len(p), off, s.size, err)
		}
		out = append(out, p...)
		off += int64(n)
		if between != nil {
			between()
		}
	}
	if n, err := s.ReadAt(buf, s.size); n != 0 || err != io.EOF {
		t.Fatalf("read %d bytes behind the end: %v", n, err)
	}
	return out
}

// Backups made before from copies must keep sharing their content with new ones.
func TestDatabaseStreamEqualsTheCopy(t *testing.T) {
	for _, pageSize := range []int{512, 4096, 65536} {
		t.Run(fmt.Sprint(pageSize), func(t *testing.T) {
			name := "a b#?%.db"
			if runtime.GOOS == "windows" {
				name = "a b#%.db"
			}
			b := openBank(t, filepath.Join(t.TempDir(), name), pageSize)
			if _, err := b.Exec("PRAGMA wal_autocheckpoint=0"); err != nil {
				t.Fatal(err)
			}
			b.checkpoint(t)
			for r := rand.New(rand.NewSource(1)); fileSize(b.path+"-wal") < 1<<20; {
				b.transfer(t, r)
			}
			snap, err := copySQLite(context.Background(), t.TempDir(), b.path)
			if err != nil {
				t.Fatal(err)
			}
			want, err := os.ReadFile(snap)
			if err != nil {
				t.Fatal(err)
			}
			got := readStream(t, b.path, 3*pageSize, nil)
			if len(got) != len(want) || !bytes.Equal(got[:18], want[:18]) || !bytes.Equal(got[100:], want[100:]) {
				t.Fatalf("%d bytes differ from the %d of the copy", len(got), len(want))
			}
			out := filepath.Join(t.TempDir(), "out.db")
			if err := os.WriteFile(out, got, 0o600); err != nil {
				t.Fatal(err)
			}
			checkBank(t, out)
		})
	}
}

func TestDatabaseStreamShowsOneMoment(t *testing.T) {
	b := openBank(t, filepath.Join(t.TempDir(), "bank.db"), 4096)
	r := rand.New(rand.NewSource(2))
	for round := 0; round < 3; round++ {
		n := 0
		got := readStream(t, b.path, 64<<10, func() {
			b.transfer(t, r)
			if n++; n%20 == 0 {
				_, _ = b.Exec("PRAGMA wal_checkpoint(PASSIVE)")
			}
		})
		if n < 50 {
			t.Fatalf("only %d writes meanwhile", n)
		}
		out := filepath.Join(t.TempDir(), "out.db")
		if err := os.WriteFile(out, got, 0o600); err != nil {
			t.Fatal(err)
		}
		checkBank(t, out)
		if !b.checkpoint(t) {
			t.Fatal("the database is still being read")
		}
	}
}

// eachBankBackup runs a test for both ways to keep a backup, over a folder with a busy database in
// WAL mode, on a machine where no copy of it fits.
func eachBankBackup(t *testing.T, test func(t *testing.T, b *backupTest, cloud *faultyCloud, db bank, d *disks)) {
	eachBackupMode(t, func(t *testing.T, b *backupTest) {
		b.src = t.TempDir()
		b.fc.LocalDir = b.src
		b.cfg.TargetPackSize = 256 << 10
		cloud := newFaultyCloud(t)
		b.cloud = cloud
		d := &disks{free: map[string]int64{b.cfg.DataDir: 0}}
		fakeDisks(t, d)
		test(t, b, cloud, openBank(t, filepath.Join(b.src, "bank.db"), 4096), d)
	})
}

func TestDatabaseInWALModeNeedsNoRoomForACopy(t *testing.T) {
	eachBankBackup(t, func(t *testing.T, b *backupTest, cloud *faultyCloud, db bank, d *disks) {
		stop, done := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(done)
			for r := rand.New(rand.NewSource(3)); ; {
				select {
				case <-stop:
					return
				default:
					db.transfer(t, r)
				}
			}
		}()
		for i := 0; i < 5; i++ {
			rep := b.run(t)
			if len(rep.Missed) > 0 || rep.SQLiteSnapshots != 1 || rep.SQLiteCopies != 0 {
				t.Fatalf("%d databases, %d copies, missed %+v", rep.SQLiteSnapshots, rep.SQLiteCopies, rep.Missed)
			}
			checkBank(t, filepath.Join(b.restore(t, rep.SnapshotID), "bank.db"))
		}
		close(stop)
		<-done
		if !db.checkpoint(t) {
			t.Fatal("the database is still being read")
		}
	})
}

// A server that opened hundreds of databases without changing them made every one of them be read again.
func TestOpeningADatabaseIsNoChange(t *testing.T) {
	eachBankBackup(t, func(t *testing.T, b *backupTest, cloud *faultyCloud, db bank, d *disks) {
		_ = db.Close() // removes the log
		now := time.Now().Add(time.Minute)
		b.cfg.NowFn = func() time.Time { return now }
		if rep := b.run(t); rep.SQLiteSnapshots != 1 {
			t.Fatalf("%d databases backed up", rep.SQLiteSnapshots)
		}
		again, err := sql.Open("sqlite", sqliteFileURI(db.path, "_pragma=busy_timeout(10000)"))
		if err != nil {
			t.Fatal(err)
		}
		defer again.Close()
		again.SetMaxOpenConns(1)
		var n int
		if err := again.QueryRow("SELECT count(*) FROM accounts").Scan(&n); err != nil {
			t.Fatal(err)
		}
		if fi, err := os.Stat(db.path + "-wal"); err != nil || fi.Size() != 0 {
			t.Fatalf("expected an empty log: %v %v", fi, err)
		}
		if rep := b.run(t); rep.SQLiteSnapshots != 0 || rep.SnapshotID != "" {
			t.Fatalf("%d databases backed up again, snapshot %q", rep.SQLiteSnapshots, rep.SnapshotID)
		}
		if _, err := again.Exec("UPDATE accounts SET note='x' WHERE id=1"); err != nil {
			t.Fatal(err)
		}
		rep := b.run(t)
		if rep.SQLiteSnapshots != 1 {
			t.Fatalf("a change in the log was missed: %+v", rep)
		}
		checkBank(t, filepath.Join(b.restore(t, rep.SnapshotID), "bank.db"))
	})
}

// A stuck upload must not keep the log of a busy database growing.
func TestStuckUploadLetsGoOfTheDatabase(t *testing.T) {
	size, interval := sqliteLogSize, sqliteLogInterval
	sqliteLogSize, sqliteLogInterval = 2<<20, 5*time.Millisecond
	t.Cleanup(func() { sqliteLogSize, sqliteLogInterval = size, interval })
	for _, room := range []bool{true, false} {
		t.Run(map[bool]string{true: "room for a copy", false: "no room"}[room], func(t *testing.T) {
			eachBankBackup(t, func(t *testing.T, b *backupTest, cloud *faultyCloud, db bank, d *disks) {
				first := b.run(t)
				if len(first.Missed) > 0 {
					t.Fatalf("missed %+v", first.Missed)
				}
				if _, err := db.Exec("UPDATE accounts SET note=randomblob(900)"); err != nil {
					t.Fatal(err)
				}
				db.checkpoint(t)
				if room {
					d.free[b.cfg.DataDir] = 1 << 39
				}
				var stuck atomic.Bool
				online := make(chan struct{})
				cloud.beforePut(func(int64) error {
					stuck.Store(true)
					<-online
					return nil
				})
				got := make(chan *FolderReport, 1)
				go func() {
					defer close(got) // if the run fails
					got <- b.run(t)
				}()
				eventually(t, "no upload", stuck.Load)
				r := rand.New(rand.NewSource(4))
				eventually(t, "the log cannot be emptied", func() bool { // writes go on, and at some point the log can be emptied
					for i := 0; i < 50; i++ {
						db.transfer(t, r)
					}
					var busy, log, moved int
					_, _ = db.Exec("PRAGMA busy_timeout=0")
					err := db.QueryRow("PRAGMA wal_checkpoint(TRUNCATE)").Scan(&busy, &log, &moved)
					_, _ = db.Exec("PRAGMA busy_timeout=10000")
					return err == nil && busy == 0
				})
				close(online)
				rep := <-got
				if rep == nil {
					t.FailNow()
				}
				if room {
					if len(rep.Missed) > 0 || rep.SQLiteCopies != 1 {
						t.Fatalf("%d copies, missed %+v", rep.SQLiteCopies, rep.Missed)
					}
				} else if len(rep.Missed) != 1 || !rep.Missed[0].Failed || !rep.Missed[0].HasOlder {
					t.Fatalf("missed %+v", rep.Missed)
				}
				cloud.beforePut(nil)
				id := rep.SnapshotID
				if id == "" {
					id = first.SnapshotID
				}
				checkBank(t, filepath.Join(b.restore(t, id), "bank.db"))
				if rep = b.run(t); len(rep.Missed) > 0 || rep.SQLiteCopies != 0 {
					t.Fatalf("%d copies, missed %+v", rep.SQLiteCopies, rep.Missed)
				}
				checkBank(t, filepath.Join(b.restore(t, rep.SnapshotID), "bank.db"))
			})
		})
	}
}

// Losing the cloud is not a problem of the database: the backup fails instead of leaving it out.
func TestFailedUploadOfADatabaseFailsTheBackup(t *testing.T) {
	eachBankBackup(t, func(t *testing.T, b *backupTest, cloud *faultyCloud, db bank, d *disks) {
		cloud.beforePut(func(int64) error { return errOffline })
		m, err := NewManager(b.cfg, b.cloud, []FolderConfig{b.fc})
		if err != nil {
			t.Fatal(err)
		}
		rep, err := m.SyncOnce(context.Background(), SyncOptions{})
		if !errors.Is(err, errOffline) {
			t.Fatalf("report %+v, error %v", rep, err)
		}
		_ = m.Close()
		if !db.checkpoint(t) {
			t.Fatal("the database is still being read")
		}
		cloud.beforePut(nil)
		checkBank(t, filepath.Join(b.restore(t, b.run(t).SnapshotID), "bank.db"))
	})
}

func TestLogOfADatabaseHasOneLimit(t *testing.T) {
	const mb = 1 << 20
	for _, c := range []struct {
		size, start, database, avail int64
		want                         bool
	}{
		{9 * mb, 9 * mb, 5000 * mb, 36000 * mb, false},
		{300 * mb, 9 * mb, 5000 * mb, 36000 * mb, false},
		{1300 * mb, 9 * mb, 5000 * mb, 36000 * mb, true},
		{200 * mb, 0, mb, 36000 * mb, false},
		{300 * mb, 0, mb, 36000 * mb, true},
		{400 * mb, 400 * mb, mb, 36000 * mb, false}, // left by an earlier backup, and now reused
		{401 * mb, 400 * mb, mb, 36000 * mb, true},  // but it must not grow any further
		{60 * mb, 9 * mb, 5000 * mb, 100 * mb, true},
	} {
		if got := logTooLarge(c.size, c.start, c.database, c.avail); got != c.want {
			t.Errorf("logTooLarge(%d, %d, %d, %d) = %v", c.size/mb, c.start/mb, c.database/mb, c.avail/mb, got)
		}
	}
}

// The number of pages and the pages themselves are two queries. A write in between must not matter.
func TestDatabaseStreamAgreesOnItsSize(t *testing.T) {
	path := filepath.Join(t.TempDir(), "grows.db")
	db := openTestSQLiteDB(t, path, "WAL")
	defer db.Close()
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
				_, _ = db.Exec("INSERT INTO events(payload) VALUES(randomblob(9000))")
			}
		}
	}()
	defer func() { close(stop); <-done }()
	sizes := map[int64]bool{}
	for i := 0; i < 300; i++ {
		s, err := openSQLiteStream(context.Background(), path)
		if err != nil {
			t.Fatal(err)
		}
		var head [100]byte
		if _, err := s.ReadAt(head[:], 0); err != nil {
			t.Fatal(err)
		}
		if n := int64(binary.BigEndian.Uint32(head[28:])) * 4096; n != s.size {
			t.Fatalf("round %d: the size is %d, but the database says %d", i, s.size, n)
		}
		sizes[s.size] = true
		s.close()
	}
	if len(sizes) < 20 {
		t.Fatalf("the database hardly changed: %d sizes", len(sizes))
	}
}

// The last chunks can wait for the network long after the last page was read.
func TestDatabaseStreamLetsGoAfterTheLastPage(t *testing.T) {
	db := openBank(t, filepath.Join(t.TempDir(), "bank.db"), 4096)
	s, err := openSQLiteStream(context.Background(), db.path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	buf := make([]byte, s.size)
	if _, err := s.ReadAt(buf[:s.size-1], 0); err != nil {
		t.Fatal(err)
	}
	db.transfer(t, rand.New(rand.NewSource(6)))
	if _, err := db.Exec("PRAGMA busy_timeout=0"); err != nil {
		t.Fatal(err)
	}
	if db.checkpoint(t) {
		t.Fatal("the log was emptied while the database was being read")
	}
	if _, err := s.ReadAt(buf[s.size-1:], s.size-1); err != nil {
		t.Fatal(err)
	}
	if !db.checkpoint(t) {
		t.Fatal("the database is still being read")
	}
}

func TestCanceledDatabaseStreamLetsGoOfTheDatabase(t *testing.T) {
	db := openBank(t, filepath.Join(t.TempDir(), "bank.db"), 4096)
	before := runtime.NumGoroutine()
	for i := 0; i < 20; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		s, err := openSQLiteStream(ctx, db.path)
		if err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 100<<10)
		if _, err := s.ReadAt(buf, 0); err != nil {
			t.Fatal(err)
		}
		db.transfer(t, rand.New(rand.NewSource(5)))
		cancel()
		if _, err := s.ReadAt(buf, int64(len(buf))); !errors.Is(err, context.Canceled) {
			t.Fatalf("read after the end: %v", err)
		}
		s.close()
		if !db.checkpoint(t) {
			t.Fatal("the database is still being read")
		}
	}
	eventually(t, "goroutines are left", func() bool { return runtime.NumGoroutine() <= before+1 })
}

func TestDatabaseStreamNeedsWALMode(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.db")
	db := openTestSQLiteDB(t, path, "DELETE")
	defer db.Close()
	insertSQLiteRows(t, db, 10, 100, 1)
	if _, err := openSQLiteStream(context.Background(), path); err != errNotWAL {
		t.Fatal(err)
	}
	fake := filepath.Join(t.TempDir(), "fake.db")
	if err := os.WriteFile(fake, []byte(sqliteHeaderMagic+strings.Repeat("no database", 100)), 0o600); err != nil {
		t.Fatal(err)
	}
	if s, err := openSQLiteStream(context.Background(), fake); err == nil {
		s.close()
		t.Fatal("read what is not a database")
	}
}
