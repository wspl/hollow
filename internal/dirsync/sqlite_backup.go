package dirsync

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	sqlite "modernc.org/sqlite"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/durable"
)

const (
	sqliteHeaderMagic = "SQLite format 3\x00"
	sqliteMinFileSize = 100

	sqliteErrBusy   = 5
	sqliteErrLocked = 6
	sqliteErrNotADB = 26
)

type sqliteBackuper interface {
	NewBackup(dstUri string) (*sqlite.Backup, error)
}

// isSQLiteFile checks whether absPath begins with the 16-byte SQLite 3 header magic
// and has at least a full 100-byte SQLite database header.
func isSQLiteFile(absPath string, size int64) bool {
	if size < sqliteMinFileSize {
		return false
	}
	f, err := openShared(absPath)
	if err != nil {
		return false
	}
	defer f.Close()
	var hdr [16]byte
	if _, err := io.ReadFull(f, hdr[:]); err != nil {
		return false
	}
	return string(hdr[:]) == sqliteHeaderMagic
}

// sqliteSiblingBase strips -wal / -shm / -journal from rel if present.
func sqliteSiblingBase(rel string) (base string, ok bool) {
	for _, suf := range []string{"-wal", "-shm", "-journal"} {
		if strings.HasSuffix(rel, suf) && len(rel) > len(suf) {
			return rel[:len(rel)-len(suf)], true
		}
	}
	return "", false
}

// sqliteSourceStamp computes an exact composite fingerprint covering the main SQLite file
// plus its -wal and -journal siblings so uncheckpointed WAL writes are always detected while
// untouched databases skip online backup completely.
func sqliteSourceStamp(absPath string, mainSize, mainMtimeNS int64) (stamp string, maxMtimeNS int64) {
	maxMtimeNS = mainMtimeNS
	var walSize, walMT, jrnSize, jrnMT int64
	// An empty log contains nothing. It appears when a program only opens the database.
	if fi, err := os.Stat(absPath + "-wal"); err == nil && fi.Mode().IsRegular() && fi.Size() > 0 {
		walSize = fi.Size()
		walMT = fi.ModTime().UnixNano()
		if walMT > maxMtimeNS {
			maxMtimeNS = walMT
		}
	}
	if fi, err := os.Stat(absPath + "-journal"); err == nil && fi.Mode().IsRegular() && fi.Size() > 0 {
		jrnSize = fi.Size()
		jrnMT = fi.ModTime().UnixNano()
		if jrnMT > maxMtimeNS {
			maxMtimeNS = jrnMT
		}
	}
	stamp = fmt.Sprintf("%d:%d:%d:%d:%d:%d", mainSize, mainMtimeNS, walSize, walMT, jrnSize, jrnMT)
	return stamp, maxMtimeNS
}

// sqliteFileURI builds an RFC-compliant SQLite file: URI valid on Unix and Windows.
func sqliteFileURI(absPath string, query string) string {
	slashed := filepath.ToSlash(absPath)
	repl := strings.NewReplacer("%", "%25", "?", "%3f", "#", "%23")
	esc := repl.Replace(slashed)
	var u string
	switch {
	case strings.HasPrefix(esc, "//"):
		u = "file:" + esc
	case strings.HasPrefix(esc, "/"):
		u = "file://" + esc
	default:
		u = "file:///" + esc
	}
	if query != "" {
		u += "?" + query
	}
	return u
}

func cleanupSQLiteTemp(snapPath string) {
	if snapPath == "" {
		return
	}
	_ = os.Remove(snapPath)
	_ = os.Remove(snapPath + "-wal")
	_ = os.Remove(snapPath + "-shm")
	_ = os.Remove(snapPath + "-journal")
	if dir := filepath.Dir(snapPath); strings.HasPrefix(filepath.Base(dir), sqliteTempDirPrefix) {
		_ = os.Remove(dir)
	}
}

const (
	sqliteTempPrefix    = "hollow-sqlite-snap-"
	sqliteTempDirPrefix = "hollow-sqlite-dir-" // made for one copy in a directory shared with others
	sqliteElsewhere     = "elsewhere"          // in the own directory: names the last one of those
)

var ( // replaced by tests
	diskSpace           = cache.DiskSpace
	sqliteSharedTmpDirs = func() []string {
		if runtime.GOOS == "windows" {
			return []string{os.TempDir()}
		}
		return []string{"/var/tmp", os.TempDir()} // /tmp is often in memory
	}
	sqliteBusyTimeout = 10 * time.Second
)

func sqliteTempDir(dataDir string) string { return filepath.Join(dataDir, "dirsync", "tmp") }

// noRoomError means that no disk can hold the copy of a database.
type noRoomError struct {
	need   int64
	places []string
}

func (e *noRoomError) Error() string {
	return fmt.Sprintf("the copy needs %s of temporary space, but %s", gib(e.need), strings.Join(e.places, " and "))
}

func gib(n int64) string {
	if n < 1<<30 {
		return fmt.Sprintf("%.1f MiB", float64(n)/(1<<20))
	}
	return fmt.Sprintf("%.1f GiB", float64(n)/(1<<30))
}

// hasRoom reports whether need bytes can be written to a disk without filling it up: 1 GiB, or 5 %
// of a small disk, stays free. A copy that takes little of what is there is always fine.
func hasRoom(need, avail, total int64) bool {
	return need <= avail/10 || avail-need >= min(1<<30, total/20)
}

// copySQLite makes a consistent copy of a live database. The copy is as large as the database, so it
// goes to the first disk with enough room: the one with the state of hollow, or else one that has a
// directory for temporary files. The caller removes it with cleanupSQLiteTemp.
func copySQLite(ctx context.Context, dataDir, src string) (string, error) {
	var need int64
	for _, p := range []string{src, src + "-wal"} { // the copy contains what is in the log
		if fi, err := os.Stat(p); err == nil {
			need += fi.Size()
		}
	}
	own := sqliteTempDir(dataDir)
	if err := os.MkdirAll(own, 0o700); err != nil {
		return "", err
	}
	noRoom := &noRoomError{need: need}
	for _, dir := range append([]string{own}, sqliteSharedTmpDirs()...) {
		avail, total, err := diskSpace(dir)
		if err != nil {
			continue
		}
		if !hasRoom(need, avail, total) {
			noRoom.places = append(noRoom.places, fmt.Sprintf("%s has %s free", dir, gib(avail)))
			continue
		}
		tmp := dir
		if dir != own {
			if tmp, err = os.MkdirTemp(dir, sqliteTempDirPrefix); err != nil {
				continue
			}
			// A crash must not leave gigabytes behind where nobody looks for them.
			if err := os.WriteFile(filepath.Join(own, sqliteElsewhere), []byte(tmp), 0o600); err != nil {
				_ = os.Remove(tmp)
				return "", err
			}
		}
		snap, err := sqliteOnlineBackup(ctx, src, tmp)
		if err != nil && tmp != dir {
			_ = os.Remove(tmp)
		}
		if durable.NoSpace(err) {
			noRoom.places = append(noRoom.places, dir+" is full")
			continue
		}
		if err != nil {
			if _, serr := os.Lstat(src); os.IsNotExist(serr) {
				return "", serr
			}
		}
		return snap, err
	}
	return "", noRoom
}

func sqlitePrimaryCode(err error) (int, bool) {
	if err == nil {
		return 0, false
	}
	var se *sqlite.Error
	if errors.As(err, &se) {
		return se.Code() & 0xff, true
	}
	return 0, false
}

func isSQLiteBusyErr(err error) bool {
	if code, ok := sqlitePrimaryCode(err); ok {
		return code == sqliteErrBusy || code == sqliteErrLocked
	}
	return false
}

// isSQLiteNotADB reports whether StageDatabase has failed because the file only looks like a database.
func isSQLiteNotADB(err error) bool {
	var de *databaseError
	code, ok := sqlitePrimaryCode(err)
	return ok && code == sqliteErrNotADB && errors.As(err, &de)
}

// openLiveSQLite connects to a database that others use. The connection never changes the content
// but takes part in the locking of SQLite, so that it sees a consistent state.
func openLiveSQLite(ctx context.Context, path string) (*sql.DB, *sql.Conn, error) {
	var err error
	// mode=rw keeps SQLite from creating the database anew if it has just been deleted. A file that
	// cannot be written is opened with mode=ro.
	for _, mode := range []string{"rw", "ro"} {
		var db *sql.DB
		db, err = sql.Open("sqlite", sqliteFileURI(path, fmt.Sprintf("mode=%s&_pragma=busy_timeout(%d)&_pragma=query_only(ON)", mode, sqliteBusyTimeout.Milliseconds())))
		if err != nil {
			return nil, nil, err
		}
		db.SetMaxOpenConns(1)
		var conn *sql.Conn
		if conn, err = db.Conn(ctx); err == nil {
			return db, conn, nil
		}
		_ = db.Close()
	}
	return nil, nil, err
}

// sqliteOnlineBackup creates a transactionally consistent, page-for-page snapshot of a live
// SQLite database (WAL or rollback journal) into a temporary file using SQLite's online
// backup API (sqlite3_backup_init / sqlite3_backup_step / sqlite3_backup_finish).
//
// Unlike VACUUM INTO, sqlite3_backup preserves exact B-tree page offsets so unchanged 64-256 KiB
// FastCDC chunks deduplicate cleanly across backups while folding all committed WAL frames into
// a single self-contained database file.
func sqliteOnlineBackup(ctx context.Context, srcPath string, tmpDir string) (string, error) {
	tmpFile, err := os.CreateTemp(tmpDir, sqliteTempPrefix+"*.db")
	if err != nil {
		return "", fmt.Errorf("create temp sqlite snapshot: %w", err)
	}
	snapPath := tmpFile.Name()
	if err := tmpFile.Close(); err != nil {
		cleanupSQLiteTemp(snapPath)
		return "", err
	}

	srcDB, conn, err := openLiveSQLite(ctx, srcPath)
	if err != nil {
		cleanupSQLiteTemp(snapPath)
		return "", err
	}
	defer srcDB.Close()
	defer conn.Close()

	dstURI := sqliteFileURI(snapPath, "_pragma=synchronous(OFF)&_pragma=journal_mode(OFF)")

	const stepPages int32 = 4096 // ~16 MiB per step
	rawErr := conn.Raw(func(driverConn any) error {
		bkr, ok := driverConn.(sqliteBackuper)
		if !ok {
			return errors.New("sqlite driver connection does not support online backup")
		}
		bk, err := bkr.NewBackup(dstURI)
		if err != nil {
			return err
		}
		var stepErr error
		prevRem := -1
		restarts := 0
		steps := 0
		busyDeadline := time.Now().Add(sqliteBusyTimeout * 3 / 2)

		for {
			if err := ctx.Err(); err != nil {
				_ = bk.Finish()
				return err
			}
			nPages := stepPages
			// If an aggressive external writer keeps resetting incremental backup progress,
			// switch to a single atomic pass so the snapshot finishes deterministically.
			if restarts >= 2 || steps >= 64 {
				nPages = -1
			}
			more, err := bk.Step(nPages)
			if err != nil {
				if isSQLiteBusyErr(err) && time.Now().Before(busyDeadline) {
					select {
					case <-ctx.Done():
						_ = bk.Finish()
						return ctx.Err()
					case <-time.After(25 * time.Millisecond):
						continue
					}
				}
				stepErr = err
				break
			}
			steps++
			if !more {
				break
			}
			busyDeadline = time.Now().Add(sqliteBusyTimeout * 3 / 2) // it counts from the last progress
			rem := bk.Remaining()
			if prevRem >= 0 && rem >= prevRem {
				restarts++
			}
			prevRem = rem
		}

		finErr := bk.Finish()
		if stepErr != nil {
			return stepErr
		}
		return finErr
	})
	if rawErr != nil {
		cleanupSQLiteTemp(snapPath)
		return "", rawErr
	}
	normalizeSQLiteSnapshotJournalMode(ctx, snapPath)
	return snapPath, nil
}

// cleanStaleSQLiteTemps removes the copies that a crash left behind. The caller holds the process
// lock, or it would delete the copy another process is working with.
func cleanStaleSQLiteTemps(dataDir string) {
	own := sqliteTempDir(dataDir)
	if raw, err := os.ReadFile(filepath.Join(own, sqliteElsewhere)); err == nil {
		if dir := string(raw); filepath.IsAbs(dir) && strings.HasPrefix(filepath.Base(dir), sqliteTempDirPrefix) {
			_ = os.RemoveAll(dir)
		}
		_ = os.Remove(filepath.Join(own, sqliteElsewhere))
	}
	entries, _ := os.ReadDir(own)
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), sqliteTempPrefix) {
			_ = os.Remove(filepath.Join(own, e.Name()))
		}
	}
}

// normalizeSQLiteSnapshotJournalMode switches a standalone WAL-mode backup copy (header bytes 18..19 == 2,2)
// to rollback DELETE mode (1,1) via SQLite's own PRAGMA. Because sqlite3_backup already folded all WAL frames
// into snapPath with no -wal file, normalizing to DELETE preserves every B-tree page offset (keeping FastCDC
// dedup intact) while allowing plain `sqlite3` / apps to query historical backups directly on read-only mounts
// (such as /.backups/<snap-id>/) without needing write permission for a -shm file or `immutable=1`.
func normalizeSQLiteSnapshotJournalMode(ctx context.Context, snapPath string) {
	f, err := os.Open(snapPath)
	if err != nil {
		return
	}
	var hdr [20]byte
	_, rerr := io.ReadFull(f, hdr[:])
	_ = f.Close()
	if rerr != nil || string(hdr[:16]) != sqliteHeaderMagic || (hdr[18] != 2 && hdr[19] != 2) {
		return
	}
	dstURI := sqliteFileURI(snapPath, "_pragma=synchronous(OFF)")
	db, err := sql.Open("sqlite", dstURI)
	if err != nil {
		return
	}
	db.SetMaxOpenConns(1)
	_, _ = db.ExecContext(ctx, `PRAGMA journal_mode=DELETE;`)
	_ = db.Close()
	_ = os.Remove(snapPath + "-wal")
	_ = os.Remove(snapPath + "-shm")
	_ = os.Remove(snapPath + "-journal")
}

// runFolderHook executes an optional shell command before or after scanning a folder.
// For stage == "post", the hook runs under context.WithoutCancel(ctx) with a bounded timeout
// so Ctrl+C / SIGTERM / scan errors still unmount or thaw LVM/ZFS/APFS snapshots reliably.
func runFolderHook(ctx context.Context, fc FolderConfig, stage, hookCmd string, timeout time.Duration) error {
	hookCmd = strings.TrimSpace(hookCmd)
	if hookCmd == "" {
		return nil
	}
	if timeout <= 0 {
		timeout = 5 * time.Minute
	}
	baseCtx := ctx
	if stage == "post" {
		baseCtx = context.WithoutCancel(ctx)
		if ctx.Err() != nil && timeout > 60*time.Second {
			timeout = 60 * time.Second
		}
	}
	hctx, cancel := context.WithTimeout(baseCtx, timeout)
	defer cancel()

	cmd := shellCommandContext(hctx, hookCmd)
	if fi, err := os.Stat(fc.LocalDir); err == nil && fi.IsDir() {
		cmd.Dir = fc.LocalDir
	}
	cmd.Env = append(os.Environ(),
		"HOLLOW_FOLDER_ID="+fc.ID,
		"HOLLOW_LOCAL_DIR="+fc.LocalDir,
		"HOLLOW_REMOTE_PREFIX="+fc.RemotePrefix,
		"HOLLOW_MODE="+string(fc.Mode),
		"HOLLOW_HOOK_STAGE="+stage,
	)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(out.String())
		if len(msg) > 512 {
			msg = msg[:512] + "..."
		}
		if msg != "" {
			return &hookError{fmt.Errorf("%s-hook failed (%w): %s", stage, err, msg)}
		}
		return &hookError{fmt.Errorf("%s-hook failed: %w", stage, err)}
	}
	return nil
}

// hookError is the failure of a command that the user has set for one folder.
type hookError struct{ error }

func (e *hookError) Unwrap() error { return e.error }
