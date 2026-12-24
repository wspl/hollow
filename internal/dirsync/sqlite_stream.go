package dirsync

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"path/filepath"
	"time"

	hsync "github.com/wspl/hollow/internal/sync"
)

// While a database in WAL mode is read, SQLite cannot reuse its log, which grows with every write.
// So a stream is given up, and a copy made instead, when the log gets too large. The network can be
// as slow as it likes as long as nobody writes.
var ( // replaced by tests
	sqliteLogSize     int64 = 256 << 20 // always fine
	sqliteLogInterval       = time.Second
)

// logTooLarge decides that for a log that had the size start when the stream began. SQLite reuses
// the file but does not make it smaller. So the limit is one for the whole file: one for its growth
// would let every backup over a bad network add to it.
func logTooLarge(size, start, database, avail int64) bool {
	return size > start && (size > max(sqliteLogSize, database/4) || size-start > avail/2)
}

var (
	errNotWAL   = errors.New("the database is not in WAL mode") // reading it would block those who write
	errLogGrown = errors.New("the log of the database got too large")
)

// databaseError is a failure to read a database, as opposed to one to store what was read.
type databaseError struct{ err error }

func (e *databaseError) Error() string { return e.err.Error() }
func (e *databaseError) Unwrap() error { return e.err }

// sqliteStream reads a live database in WAL mode as it was at one moment, from start to end, without
// a copy of it. The result is what sqliteOnlineBackup would write.
type sqliteStream struct {
	size  int64
	pos   int64
	page  pageBuffer
	rest  []byte // of page
	rows  *sql.Rows
	ctx   context.Context
	close func() // lets go of the database
	err   error  // why reading has failed
}

// pageBuffer receives a page without the copies that database/sql makes for a []byte. Unlike
// sql.RawBytes it does not delay the end of the transaction until the next page is read.
type pageBuffer []byte

func (p *pageBuffer) Scan(v any) error {
	b, ok := v.([]byte)
	if !ok {
		return fmt.Errorf("unexpected page of type %T", v)
	}
	*p = append((*p)[:0], b...)
	return nil
}

func openSQLiteStream(ctx context.Context, path string) (_ *sqliteStream, err error) {
	db, conn, err := openLiveSQLite(ctx, path)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancelCause(ctx)
	s := &sqliteStream{ctx: ctx}
	var tx *sql.Tx
	s.close = func() {
		if s.rows != nil {
			_ = s.rows.Close()
		}
		if tx != nil {
			_ = tx.Rollback()
		}
		cancel(nil)
		_ = conn.Close()
		_ = db.Close()
	}
	defer func() {
		if err != nil {
			s.close()
		}
	}()
	var mode string
	if err := conn.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&mode); err != nil {
		return nil, err
	}
	if mode != "wal" {
		return nil, errNotWAL
	}
	logStart := fileSize(path + "-wal")
	if tx, err = conn.BeginTx(ctx, nil); err != nil {
		return nil, err
	}
	// The first query decides which moment all others see.
	var pages, pageSize int64
	if err := tx.QueryRowContext(ctx, "SELECT page_count, page_size FROM pragma_page_count, pragma_page_size").Scan(&pages, &pageSize); err != nil {
		return nil, err
	}
	s.size = pages * pageSize
	if s.rows, err = tx.QueryContext(ctx, "SELECT data FROM sqlite_dbpage ORDER BY pgno"); err != nil {
		return nil, err
	}

	avail, _, serr := diskSpace(filepath.Dir(path))
	if serr != nil {
		avail = math.MaxInt64
	}
	// Not in ReadAt: it is not called while an upload is stuck.
	go func() {
		t := time.NewTicker(sqliteLogInterval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				if logTooLarge(fileSize(path+"-wal"), logStart, s.size, avail) {
					cancel(errLogGrown) // ends the transaction
					return
				}
			}
		}
	}()
	return s, nil
}

func fileSize(path string) int64 {
	fi, err := os.Stat(path)
	if err != nil {
		return 0
	}
	return fi.Size()
}

// ReadAt can only continue where the last call ended.
func (s *sqliteStream) ReadAt(p []byte, off int64) (n int, err error) {
	defer func() {
		if err != nil && err != io.EOF {
			s.err = err
		}
	}()
	if off != s.pos {
		return 0, fmt.Errorf("read of a database at %d instead of %d", off, s.pos)
	}
	for n < len(p) {
		if s.pos == s.size {
			return n, io.EOF
		}
		if len(s.rest) == 0 {
			if err := s.nextPage(); err != nil {
				return n, err
			}
		}
		k := copy(p[n:], s.rest)
		s.rest = s.rest[k:]
		s.pos += int64(k)
		n += k
	}
	if s.pos == s.size {
		s.close() // what is left to upload needs no transaction
	}
	return n, nil
}

func (s *sqliteStream) nextPage() error {
	next := s.rows.Next()
	if err := context.Cause(s.ctx); err != nil { // database/sql can take a moment to notice
		return err
	}
	if !next {
		if err := s.rows.Err(); err != nil {
			return err
		}
		return io.ErrUnexpectedEOF
	}
	if err := s.rows.Scan(&s.page); err != nil {
		return err
	}
	s.rest = s.page
	if s.pos == 0 && len(s.page) >= sqliteMinFileSize {
		// The log is part of the result. Without WAL mode it can be opened where nothing can be
		// written, such as in a mounted snapshot.
		s.page[18], s.page[19] = 1, 1
	}
	return nil
}

// StageDatabase stages a consistent state of a live SQLite database: straight from the database if
// possible, or else from a temporary copy. With pages, it stages only what has changed since the
// last time.
func (b *packBatcher) StageDatabase(ctx context.Context, absPath, relPath string, rep *FolderReport, pages *filePages) (extents []hsync.ExtentRef, contentHash string, size int64, err error) {
	extents, contentHash, size, err = b.stageDatabase(ctx, absPath, relPath, rep, pages)
	if errors.Is(err, errPagesDamaged) {
		return b.stageDatabase(ctx, absPath, relPath, rep, pages)
	}
	return extents, contentHash, size, err
}

func (b *packBatcher) stageDatabase(ctx context.Context, absPath, relPath string, rep *FolderReport, pages *filePages) (extents []hsync.ExtentRef, contentHash string, size int64, err error) {
	stage := func(r io.ReaderAt, size int64) ([]hsync.ExtentRef, string, error) {
		if pages != nil {
			return b.stagePages(ctx, r, size, relPath, pages)
		}
		return b.stage(ctx, r, size, relPath, nil, nil)
	}
	if s, err := openSQLiteStream(ctx, absPath); err == nil {
		extents, contentHash, err = stage(s, s.size)
		s.close()
		if err == nil {
			rep.SQLiteSnapshots++
			return extents, contentHash, s.size, nil
		}
		if s.err == nil {
			return nil, "", 0, err
		}
		if ctx.Err() == nil {
			log.Printf("dirsync: %s: %v; backing it up from a copy", relPath, s.err)
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, "", 0, err
	}
	snap, err := copySQLite(ctx, b.cfg.DataDir, absPath)
	if err != nil {
		if cerr := ctx.Err(); cerr != nil {
			return nil, "", 0, cerr
		}
		return nil, "", 0, &databaseError{err}
	}
	defer cleanupSQLiteTemp(snap)
	f, err := openShared(snap)
	if err != nil {
		return nil, "", 0, err
	}
	defer f.Close()
	size = fileSize(snap)
	if extents, contentHash, err = stage(f, size); err != nil {
		return nil, "", 0, err
	}
	rep.SQLiteSnapshots++
	rep.SQLiteCopies++
	return extents, contentHash, size, nil
}
