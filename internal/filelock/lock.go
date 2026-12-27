// Package filelock keeps two processes from using the same directory at once.
package filelock

import (
	"errors"
	"os"
)

// ErrHeld means that another process has the lock.
var ErrHeld = errors.New("another process has the lock")

// Lock is a lock on a file. The system releases it when the process ends, however that happens.
type Lock struct {
	f *os.File
}

// Acquire locks the file at path, which it creates if necessary. It does not wait.
func Acquire(path string) (*Lock, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := lock(f); err != nil {
		_ = f.Close()
		return nil, err
	}
	return &Lock{f: f}, nil
}

// Close releases the lock. The file stays: another process may be about to lock it.
func (l *Lock) Close() error {
	if l == nil || l.f == nil {
		return nil
	}
	unlock(l.f)
	err := l.f.Close()
	l.f = nil
	return err
}
