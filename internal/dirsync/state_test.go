package dirsync

import (
	"path/filepath"
	"testing"
	"time"
)

// A command and the daemon can write at the same time. One of them waits.
func TestProcessesWaitForTheState(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dirsync.db")
	a, err := openStateDB(path)
	if err != nil {
		t.Fatal(err)
	}
	defer a.db.Close()
	b, err := openStateDB(path)
	if err != nil {
		t.Fatal(err)
	}
	defer b.db.Close()
	tx, err := a.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`INSERT INTO sync_kv(k, v) VALUES('n', '1')`); err != nil {
		t.Fatal(err)
	}
	done := make(chan error)
	go func() {
		done <- func() error { // reads first, and writes what depends on that
			tx, err := b.db.Begin()
			if err != nil {
				return err
			}
			defer tx.Rollback()
			var n int
			if err := tx.QueryRow(`SELECT COALESCE(MAX(CAST(v AS INTEGER)), 0) FROM sync_kv WHERE k = 'n'`).Scan(&n); err != nil {
				return err
			}
			if _, err := tx.Exec(`INSERT OR REPLACE INTO sync_kv(k, v) VALUES('n', ?)`, n+1); err != nil {
				return err
			}
			return tx.Commit()
		}()
	}()
	select {
	case err := <-done:
		t.Fatalf("it did not wait: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if v, err := a.LoadKV("n"); err != nil || string(v) != "2" {
		t.Errorf("%q, %v", v, err)
	}
}
