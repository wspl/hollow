package durable

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	_ "modernc.org/sqlite"
)

func TestNoSpace(t *testing.T) {
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "x.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`CREATE TABLE t(v BLOB); PRAGMA max_page_count = 5`); err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`INSERT INTO t VALUES(zeroblob(1000000))`)
	if err == nil || !NoSpace(fmt.Errorf("create x: %w", err)) {
		t.Fatalf("%v", err)
	}
	if _, err = db.Exec(`INSERT INTO nothing VALUES(1)`); err == nil || NoSpace(err) {
		t.Fatalf("%v", err)
	}
	if !NoSpace(&os.PathError{Op: "write", Path: "x", Err: noSpace[0]}) || NoSpace(nil) || NoSpace(errors.New("x")) || NoSpace(os.ErrNotExist) {
		t.Fatal()
	}
}
