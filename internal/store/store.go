package store

import (
	"context"
	"errors"
	"io"
	"os"
	"sync/atomic"
	"time"
)

// SnapshotInfo describes an encrypted metadata snapshot stored on the backend.
type SnapshotInfo struct {
	Name     string
	RemoteID string
	Size     int64
	ModTime  time.Time
}

// Stats tracks backend API calls and bytes transferred.
type Stats struct {
	GetRequests atomic.Int64
	GetBytes    atomic.Int64
	PutRequests atomic.Int64
	PutBytes    atomic.Int64
	Retries     atomic.Int64
}

// Backend abstracts immutable pack object storage (Google Drive, LocalDir, etc.).
type Backend interface {
	// PutPack uploads an immutable pack and returns its backend-specific remoteID.
	PutPack(ctx context.Context, packID string, data []byte) (remoteID string, err error)
	// GetRange reads [offset, offset+length) from remoteID. If length < 0, reads the entire object.
	// IsGone tells whether the error means that there is no such object.
	GetRange(ctx context.Context, remoteID string, offset, length int64) ([]byte, error)
	// Trash moves remoteID to trash (30-day recovery safety net on Drive; trash/ dir on LocalDir).
	// An object that is already gone is no error.
	Trash(ctx context.Context, remoteID string) error
	// Untrash puts back what Trash has removed. It has the same remoteID as before.
	Untrash(ctx context.Context, remoteID string) error
	// Delete removes remoteID permanently, also from the trash. An object that is already gone is no
	// error: a caller that crashed before recording a deletion, or lost the reply to it, asks again.
	Delete(ctx context.Context, remoteID string) error
	// PutSnapshot uploads an encrypted metadata snapshot file.
	PutSnapshot(ctx context.Context, name string, r io.Reader, size int64) (remoteID string, err error)
	// ListSnapshots lists metadata snapshots newest-first.
	ListSnapshots(ctx context.Context) ([]SnapshotInfo, error)
	// ListPacks lists all non-trashed .hpk pack objects currently stored on the backend (for orphan GC).
	ListPacks(ctx context.Context) ([]SnapshotInfo, error)
	// Stats returns transfer counters.
	Stats() *Stats
}

// CarefulLister is a backend whose ListPacks is fast, but might leave something out.
type CarefulLister interface {
	ListPacksOneByOne(ctx context.Context) ([]SnapshotInfo, error)
}

// IsGone reports whether err, from a Backend, means that an object does not exist.
func IsGone(err error) bool { return errors.Is(err, os.ErrNotExist) || isGone(err) }

// SyncObjectStore extends Backend with prefix-based encrypted metadata objects
// (journals/, checkpoints/, devices/) for lock-free multi-device sync.
type SyncObjectStore interface {
	PutObject(ctx context.Context, objPath string, data []byte) (remoteID string, err error)
	ListObjects(ctx context.Context, prefix string) ([]SnapshotInfo, error)
}

// SyncChangeFeed provides incremental change polling (e.g. Google Drive changes.list)
// so multi-device polling costs a single HTTP request regardless of device count.
type SyncChangeFeed interface {
	PollSyncChanges(ctx context.Context, pageToken string) (newToken string, objs []SnapshotInfo, fullReset bool, err error)
}

// LocalPoller is implemented by change feeds that can answer without a network round trip.
type LocalPoller interface {
	PollIsLocal() bool
}
