package main

import (
	"errors"
	"os"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// busyMount fails to unmount until freeAt attempts were made (never when freeAt is 0). With a copy of
// the mount elsewhere, it is still served then, and Unmount waits like that of Linux, or does not.
type busyMount struct {
	freeAt       int64
	copied, wait bool

	served             chan struct{}
	unmounts, detaches atomic.Int64
}

func (m *busyMount) Unmount() error {
	if n := m.unmounts.Add(1); m.freeAt == 0 || n < m.freeAt {
		return errors.New("device or resource busy")
	}
	if !m.copied {
		close(m.served)
	} else if m.wait {
		select {}
	}
	return nil
}

func (m *busyMount) Detach() error {
	m.detaches.Add(1)
	return nil
}

func TestUnmountBusy(t *testing.T) {
	const never = time.Hour
	const short = 20 * time.Millisecond
	for _, tc := range []struct {
		name         string
		mount        *busyMount
		signaled     bool // a second time
		gone         bool
		grace, retry time.Duration
		detaches     int64
	}{
		{name: "not in use", mount: &busyMount{freeAt: 1}, grace: never, retry: never},
		{name: "free after a while", mount: &busyMount{freeAt: 3}, grace: never, retry: time.Millisecond},
		{name: "in use for the whole grace period", grace: short, retry: time.Millisecond, detaches: 1},
		{name: "second signal", signaled: true, grace: never, retry: never, detaches: 1},
		{name: "unmounted by someone else", gone: true, grace: never, retry: never},
		{name: "a copy elsewhere, and unmounting waits", mount: &busyMount{freeAt: 1, copied: true, wait: true}, grace: short, retry: never, detaches: 1},
		{name: "a copy elsewhere, and unmounting does not wait", mount: &busyMount{freeAt: 1, copied: true}, grace: short, retry: never, detaches: 1},
		{name: "a copy elsewhere, second signal", mount: &busyMount{freeAt: 1, copied: true, wait: true}, signaled: true, grace: never, retry: never, detaches: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := tc.mount
			if m == nil {
				m = &busyMount{}
			}
			m.served = make(chan struct{})
			if tc.gone {
				close(m.served)
			}
			sigCh := make(chan os.Signal, 1)
			if tc.signaled {
				sigCh <- syscall.SIGTERM
			}
			unmountBusy(m, "/mnt", sigCh, m.served, tc.grace, tc.retry)
			if n := m.detaches.Load(); n != tc.detaches {
				t.Fatalf("detached %d times, want %d", n, tc.detaches)
			}
			if n := m.unmounts.Load(); tc.detaches == 0 && n < m.freeAt {
				t.Fatalf("gave up after %d attempts, want %d", n, m.freeAt)
			}
		})
	}
}
