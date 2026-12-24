package main

import (
	"errors"
	"os"
	"syscall"
	"testing"
	"time"
)

// busyMount fails to unmount until freeAt attempts were made (never when freeAt is 0).
type busyMount struct {
	freeAt, unmounts, detaches int
}

func (m *busyMount) Unmount() error {
	m.unmounts++
	if m.freeAt > 0 && m.unmounts >= m.freeAt {
		return nil
	}
	return errors.New("device or resource busy")
}

func (m *busyMount) Detach() error {
	m.detaches++
	return nil
}

func TestUnmountBusy(t *testing.T) {
	const never = time.Hour
	signaled := make(chan os.Signal, 1)
	signaled <- syscall.SIGTERM
	gone := make(chan struct{})
	close(gone)
	for _, tc := range []struct {
		name         string
		freeAt       int
		sigCh        chan os.Signal
		served       chan struct{}
		grace, retry time.Duration
		detaches     int
	}{
		{name: "not in use", freeAt: 1, grace: never, retry: never},
		{name: "free after a while", freeAt: 3, grace: never, retry: time.Millisecond},
		{name: "in use for the whole grace period", grace: 20 * time.Millisecond, retry: time.Millisecond, detaches: 1},
		{name: "second signal", sigCh: signaled, grace: never, retry: never, detaches: 1},
		{name: "unmounted by someone else", served: gone, grace: never, retry: never},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &busyMount{freeAt: tc.freeAt}
			detached := unmountBusy(m, "/mnt", tc.sigCh, tc.served, tc.grace, tc.retry)
			if m.detaches != tc.detaches || detached != (tc.detaches > 0) {
				t.Fatalf("detached %d times (reported %v), want %d", m.detaches, detached, tc.detaches)
			}
			if m.unmounts < tc.freeAt {
				t.Fatalf("gave up after %d attempts, want %d", m.unmounts, tc.freeAt)
			}
		})
	}
}
