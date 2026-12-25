package meta

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sync"

	"github.com/wspl/hollow/internal/durable"
)

// Flush makes everything that was committed before the call durable.
//
// A commit alone is not: with synchronous=NORMAL it is atomic, but a power cut can undo the last ones.
// That keeps commits cheap, and is fine as long as nothing else has relied on them. So this goes
// before every step that cannot be undone together with the database: deleting a local file or a pack
// that the commit made superfluous, telling the vault or other devices about it, and answering fsync.
//
// Calls that arrive while the disk is busy share the next flush.
func (s *Store) Flush() error {
	return s.flusher.flush(func() error { return s.syncWAL(durable.File) })
}

// HandOver gives the commits so far to the drive, see durable.HandOver.
func (s *Store) HandOver() error {
	return s.handOver.flush(func() error { return s.syncWAL(durable.HandOver) })
}

type flusher struct {
	mu   sync.Mutex
	next *flushGroup // has not started, so it still takes callers
	busy sync.Mutex
}

type flushGroup struct {
	done chan struct{}
	err  error
}

func (fl *flusher) flush(sync func() error) error {
	fl.mu.Lock()
	g := fl.next
	if g != nil {
		fl.mu.Unlock()
		<-g.done
		return g.err
	}
	g = &flushGroup{done: make(chan struct{})}
	fl.next = g
	fl.mu.Unlock()

	fl.busy.Lock()
	fl.mu.Lock()
	fl.next = nil
	fl.mu.Unlock()
	g.err = sync()
	fl.busy.Unlock()
	close(g.done)
	return g.err
}

// syncWAL flushes the write-ahead log, which has all commits that are not in the database file yet:
// SQLite flushes the database file itself before it starts the log over. The database file must not
// be opened here, because closing it would drop the locks that SQLite has on it.
func (s *Store) syncWAL(sync func(*os.File) error) error {
	if s.onFlush != nil {
		if err := s.onFlush(); err != nil {
			return err
		}
	}
	f, err := os.OpenFile(s.path+"-wal", os.O_RDWR, 0) // Windows flushes only what is open for writing
	if errors.Is(err, fs.ErrNotExist) {
		return nil // everything is in the database file
	}
	if err != nil {
		return err
	}
	err = sync(f)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil && !s.namesFlushed.Load() {
		if err = durable.Names(filepath.Dir(s.path)); err == nil {
			s.namesFlushed.Store(true)
		}
	}
	return err
}

// OnFlushForTest calls fn at the start of every flush.
func (s *Store) OnFlushForTest(fn func() error) { s.onFlush = fn }
