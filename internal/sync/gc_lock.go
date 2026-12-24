package hsync

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	mrand "math/rand/v2"
	"strings"
	"time"

	"github.com/wspl/hollow/internal/crypto"
)

// prefixLocks holds a file for each gc that is running. Two that rewrite snapshots at the same time
// could each remove packs that the other one's snapshots name.
const (
	prefixLocks   = "gc/"
	lockSuffix    = ".lock.enc"
	deletedSuffix = ".deleted" // a snapshot that was deleted while a gc was running
)

// A lock counts for gcLockTTL after it was last written.
var (
	gcLockTTL     = 20 * time.Minute
	gcLockRefresh = 5 * time.Minute
	gcLockRetry   = 3 * time.Second
)

// ErrGCRunning means that another machine is collecting garbage in the vault.
var ErrGCRunning = errors.New("another gc is changing this vault")

var gcLockAAD = []byte("hollow-gc-lock-v1")

type gcLock struct {
	st   ObjectStore
	path string
	enc  []byte
	id   string // remote ID of the newest version
	at   time.Time
}

// LockGC makes sure that no other gc changes the vault until unlock is called. The context it returns
// ends early if the lock is lost.
func LockGC(ctx context.Context, st ObjectStore, masterKey [32]byte, host string) (locked context.Context, unlock func(), err error) {
	enc, err := crypto.EncryptEnvelope(masterKey, gcLockAAD, []byte(host))
	if err != nil {
		return nil, nil, err
	}
	for try := 0; ; try++ {
		var id [8]byte
		_, _ = rand.Read(id[:])
		l := &gcLock{st: st, path: prefixLocks + hex.EncodeToString(id[:]) + lockSuffix, enc: enc}
		if err := l.write(ctx); err != nil {
			return nil, nil, fmt.Errorf("lock the vault: %w", err)
		}
		// Everyone writes first and looks then, so of two that start together, at least one sees the
		// other. If both do, chance decides who comes back first.
		other, err := l.other(ctx)
		if err == nil && other == nil {
			ctx, cancel := context.WithCancelCause(ctx)
			done := make(chan struct{})
			go func() {
				defer close(done)
				l.keep(ctx, cancel)
			}()
			unlock := func() {
				cancel(nil)
				<-done
				l.remove()
			}
			if err := FinishSnapshotDeletions(ctx, st); err != nil {
				unlock()
				return nil, nil, err
			}
			return ctx, unlock, nil
		}
		l.remove()
		if err != nil {
			return nil, nil, fmt.Errorf("lock the vault: %w", err)
		}
		if try == 3 {
			name := "an unknown machine"
			if enc, err := st.GetObject(ctx, other.RemoteID); err == nil {
				if host, err := crypto.DecryptEnvelope(masterKey, gcLockAAD, enc); err == nil {
					name = string(host)
				}
			}
			return nil, nil, fmt.Errorf("%w: on %s; try again later", ErrGCRunning, name)
		}
		select {
		case <-time.After(time.Duration(mrand.Int64N(int64(gcLockRetry) << try))):
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
	}
}

func (l *gcLock) write(ctx context.Context) error {
	id, err := l.st.PutObject(ctx, l.path, l.enc)
	if err != nil {
		return err
	}
	if l.id != "" && l.id != id {
		_ = l.st.DeleteObject(ctx, l.id)
	}
	l.id, l.at = id, time.Now()
	return nil
}

// other returns the lock of another gc. Its age is told by the clock of the vault.
func (l *gcLock) other(ctx context.Context) (*CloudObject, error) {
	objs, err := l.st.ListObjects(ctx, prefixLocks)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	for _, o := range objs {
		if o.Path == l.path && !o.ModTime.IsZero() {
			now = o.ModTime
		}
	}
	for _, o := range objs {
		if o.Path == l.path || !strings.HasSuffix(o.Path, lockSuffix) {
			continue
		}
		if now.Sub(o.ModTime) < gcLockTTL {
			return &o, nil
		}
		_ = l.st.DeleteObject(ctx, o.RemoteID) // that gc has died
	}
	return nil, nil
}

func (l *gcLock) keep(ctx context.Context, cancel context.CancelCauseFunc) {
	tick := time.NewTicker(gcLockRefresh)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		if err := l.write(ctx); err != nil && time.Since(l.at) > gcLockTTL-gcLockRefresh {
			cancel(fmt.Errorf("the lock of the vault could not be kept: %w", err))
			return
		}
	}
}

func (l *gcLock) remove() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	_ = l.st.DeleteObject(ctx, l.id)
}
