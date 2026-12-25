package dirsync

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/store"
)

// forgetful leaves packs out of its fast listing.
type forgetful struct {
	*store.LocalDir
	forgets       bool
	fast, careful int
}

func (f *forgetful) ListPacks(ctx context.Context) ([]store.SnapshotInfo, error) {
	f.fast++
	packs, err := f.LocalDir.ListPacks(ctx)
	if f.forgets && len(packs) > 0 {
		packs = packs[:len(packs)/2]
	}
	return packs, err
}

func (f *forgetful) ListPacksOneByOne(ctx context.Context) ([]store.SnapshotInfo, error) {
	f.careful++
	return f.LocalDir.ListPacks(ctx)
}

func TestAPackIsOnlyGoneIfACarefulListingLacksIt(t *testing.T) {
	l := newVaultLab(t)
	dir := t.TempDir()
	l.fill(dir, 20)
	cloud := &forgetful{LocalDir: l.store()}
	m := l.machineOn(cloud, dir)
	first := l.backup(m)
	if cloud.fast == 0 || cloud.careful > 0 {
		t.Fatalf("listed %d times, and carefully %d times", cloud.fast, cloud.careful)
	}
	l.age(time.Hour, m)

	change := func(data string) FolderReport {
		l.must(os.WriteFile(filepath.Join(dir, "new.txt"), []byte(data), 0o644))
		m.packsChecked = time.Time{}
		return l.backup(m)
	}
	cloud.forgets = true
	rep := change("something new")
	if cloud.careful != 1 {
		t.Errorf("listed carefully %d times", cloud.careful)
	}
	if rep.UploadedBytes > 4096 {
		t.Errorf("uploaded %d bytes again that were in the vault", rep.UploadedBytes)
	}
	l.restores(rep.SnapshotID, dir)

	// What is gone from both is uploaded again.
	l.removeAll("packs")
	rep = change("something newer")
	if rep.UploadedBytes < first.UploadedBytes {
		t.Errorf("uploaded only %d of %d bytes that were gone", rep.UploadedBytes, first.UploadedBytes)
	}
	l.restores(rep.SnapshotID, dir)
}

func TestPacksInBooks(t *testing.T) {
	l := newVaultLab(t)
	m := l.machine(t.TempDir())
	for _, step := range []string{
		``,
		`INSERT INTO snapshot_blobs(hash, pack_id, remote_id, pack_offset, enc_len, raw_len) VALUES
			('h1', 'p_b', '', 0, 1, 1), ('h2', 'p_a', '', 0, 1, 1), ('h3', 'p_b', '', 1, 1, 1), ('h4', 'p_c', '', 0, 1, 1)`,
		`INSERT INTO snapshot_packs(pack_id, remote_id, size, created_ns) VALUES ('p_c', '', 1, 100), ('p_d', '', 1, 5), ('p_e', '', 1, 100)`,
	} {
		if step != "" {
			_, err := m.state.db.Exec(step)
			l.must(err)
		}
		got, err := m.state.packsInBooks(50)
		l.must(err)
		want, err := m.state.set(`SELECT pack_id FROM snapshot_blobs UNION SELECT pack_id FROM snapshot_packs
			EXCEPT SELECT pack_id FROM snapshot_packs WHERE created_ns > ?`, 50)
		l.must(err)
		if len(got) != len(want) {
			t.Errorf("%v, not %v", got, want)
		}
		for id := range want {
			if !got[id] {
				t.Errorf("%s is missing", id)
			}
		}
	}
}
