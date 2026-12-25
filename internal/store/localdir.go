package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// LocalDir implements Backend on a local filesystem directory (for tests and local dev).
type LocalDir struct {
	root    string
	latency time.Duration // optional artificial latency per request for testing
	stats   Stats
	feed    localFeed
}

func NewLocalDir(root string, latency time.Duration) (*LocalDir, error) {
	if err := os.MkdirAll(filepath.Join(root, "packs"), 0o700); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Join(root, "meta"), 0o700); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Join(root, "trash"), 0o700); err != nil {
		return nil, err
	}
	return &LocalDir{root: root, latency: latency}, nil
}

func (l *LocalDir) sleep(ctx context.Context) error {
	if l.latency <= 0 {
		return nil
	}
	t := time.NewTimer(l.latency)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func (l *LocalDir) packPath(packID string) string {
	shard := "00"
	if len(packID) >= 2 {
		shard = packID[len(packID)-2:]
	}
	return filepath.Join(l.root, "packs", shard, packID+".hpk")
}

func rename(from, to string) error {
	return retryBusy(func() error { return os.Rename(from, to) })
}

// replaceFile writes a file at once. Several machines may write the same one at the same time.
func replaceFile(path string, r io.Reader) (n int64, err error) {
	f, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".*.tmp")
	if err != nil {
		return 0, err
	}
	n, err = io.Copy(f, r)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = rename(f.Name(), path)
	}
	if err != nil {
		_ = os.Remove(f.Name())
	}
	return n, err
}

// eachFile calls fn for all files below dir, except those that go away meanwhile. A listing that
// lacks something without an error would make gc take what is in use for garbage.
func (l *LocalDir) eachFile(dir string, fn func(path string, fi os.FileInfo)) error {
	err := filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() && !strings.HasSuffix(d.Name(), ".tmp") {
			var fi os.FileInfo
			if fi, err = d.Info(); err == nil {
				fn(p, fi)
			}
		}
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	})
	if err != nil {
		return err
	}
	_, err = os.Stat(filepath.Join(l.root, "packs")) // the disk may be gone
	return err
}

func (l *LocalDir) PutPack(ctx context.Context, packID string, data []byte) (string, error) {
	if err := l.sleep(ctx); err != nil {
		return "", err
	}
	p := l.packPath(packID)
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return "", err
	}
	if _, err := replaceFile(p, bytes.NewReader(data)); err != nil {
		return "", err
	}
	l.stats.PutRequests.Add(1)
	l.stats.PutBytes.Add(int64(len(data)))
	rel, err := filepath.Rel(l.root, p)
	if err != nil {
		return p, nil
	}
	return rel, nil
}

func (l *LocalDir) GetRange(ctx context.Context, remoteID string, offset, length int64) ([]byte, error) {
	if err := l.sleep(ctx); err != nil {
		return nil, err
	}
	var f *os.File
	if err := retryBusy(func() (err error) {
		f, err = os.Open(filepath.Join(l.root, remoteID))
		return err
	}); err != nil {
		return nil, err
	}
	defer f.Close()
	if length < 0 {
		b, err := io.ReadAll(f)
		if err != nil {
			return nil, err
		}
		l.stats.GetRequests.Add(1)
		l.stats.GetBytes.Add(int64(len(b)))
		return b, nil
	}
	buf := make([]byte, length)
	n, err := f.ReadAt(buf, offset)
	if err != nil && err != io.EOF {
		return nil, fmt.Errorf("readAt %s off=%d len=%d: %w", remoteID, offset, length, err)
	}
	buf = buf[:n]
	l.stats.GetRequests.Add(1)
	l.stats.GetBytes.Add(int64(n))
	return buf, nil
}

func (l *LocalDir) Trash(ctx context.Context, remoteID string) error {
	if err := l.sleep(ctx); err != nil {
		return err
	}
	if err := rename(filepath.Join(l.root, remoteID), l.trashPath(remoteID)); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

func (l *LocalDir) trashPath(remoteID string) string {
	return filepath.Join(l.root, "trash", filepath.Base(remoteID))
}

func (l *LocalDir) Untrash(ctx context.Context, remoteID string) error {
	if err := l.sleep(ctx); err != nil {
		return err
	}
	dst := filepath.Join(l.root, remoteID)
	if err := rename(l.trashPath(remoteID), dst); err != nil {
		if _, serr := os.Stat(dst); serr == nil {
			return nil // it was not in the trash
		}
		return err
	}
	return nil
}

func (l *LocalDir) Delete(ctx context.Context, remoteID string) error {
	if err := l.sleep(ctx); err != nil {
		return err
	}
	for _, p := range []string{filepath.Join(l.root, remoteID), l.trashPath(remoteID)} {
		if err := retryBusy(func() error { return os.Remove(p) }); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}

func (l *LocalDir) PutSnapshot(ctx context.Context, name string, r io.Reader, size int64) (string, error) {
	if err := l.sleep(ctx); err != nil {
		return "", err
	}
	p := filepath.Join(l.root, "meta", name)
	n, err := replaceFile(p, r)
	if err != nil {
		return "", err
	}
	l.stats.PutRequests.Add(1)
	l.stats.PutBytes.Add(n)
	return filepath.Join("meta", name), nil
}

func (l *LocalDir) ListSnapshots(ctx context.Context) ([]SnapshotInfo, error) {
	if err := l.sleep(ctx); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(filepath.Join(l.root, "meta"))
	if err != nil {
		return nil, err
	}
	var out []SnapshotInfo
	for _, e := range entries {
		if e.IsDir() || strings.HasSuffix(e.Name(), ".tmp") {
			continue
		}
		fi, err := e.Info()
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out = append(out, SnapshotInfo{
			Name:     e.Name(),
			RemoteID: filepath.Join("meta", e.Name()),
			Size:     fi.Size(),
			ModTime:  fi.ModTime(),
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].ModTime.Equal(out[j].ModTime) {
			return out[i].ModTime.After(out[j].ModTime)
		}
		return out[i].Name > out[j].Name
	})
	return out, nil
}

func (l *LocalDir) ListPacks(ctx context.Context) ([]SnapshotInfo, error) {
	if err := l.sleep(ctx); err != nil {
		return nil, err
	}
	var out []SnapshotInfo
	err := l.eachFile(filepath.Join(l.root, "packs"), func(p string, fi os.FileInfo) {
		if rel, err := filepath.Rel(l.root, p); err == nil && strings.HasSuffix(p, ".hpk") {
			out = append(out, SnapshotInfo{Name: fi.Name(), RemoteID: rel, Size: fi.Size(), ModTime: fi.ModTime()})
		}
	})
	return out, err
}

func (l *LocalDir) PutObject(ctx context.Context, objPath string, data []byte) (string, error) {
	if err := l.sleep(ctx); err != nil {
		return "", err
	}
	clean := strings.TrimPrefix(filepath.ToSlash(objPath), "/")
	p := filepath.Join(l.root, "sync", filepath.FromSlash(clean))
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return "", err
	}
	if _, err := replaceFile(p, bytes.NewReader(data)); err != nil {
		return "", err
	}
	l.stats.PutRequests.Add(1)
	l.stats.PutBytes.Add(int64(len(data)))
	return filepath.ToSlash(filepath.Join("sync", filepath.FromSlash(clean))), nil
}

func (l *LocalDir) ListObjects(ctx context.Context, prefix string) ([]SnapshotInfo, error) {
	if err := l.sleep(ctx); err != nil {
		return nil, err
	}
	syncRoot := filepath.Join(l.root, "sync")
	cleanPfx := strings.TrimPrefix(filepath.ToSlash(prefix), "/")
	var out []SnapshotInfo
	// Only the directory the prefix names can hold matches.
	start := filepath.Join(syncRoot, filepath.FromSlash(cleanPfx[:strings.LastIndexByte(cleanPfx, '/')+1]))
	if err := l.eachFile(start, func(p string, fi os.FileInfo) {
		rel, err := filepath.Rel(syncRoot, p)
		if err != nil {
			return
		}
		name := filepath.ToSlash(rel)
		if strings.HasPrefix(name, cleanPfx) {
			out = append(out, SnapshotInfo{Name: name, RemoteID: "sync/" + name, Size: fi.Size(), ModTime: fi.ModTime()})
		}
	}); err != nil {
		return nil, err
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func (l *LocalDir) Stats() *Stats { return &l.stats }
