package dirsync

import (
	"context"
	"maps"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// Old archives still bring names in other encodings. They have to arrive as they are, also after a
// restart, when all that is known comes from the vault and the state database.
func TestNamesThatAreNotUTF8(t *testing.T) {
	cloud := newFaultyCloud(t)
	a, b := t.TempDir(), t.TempDir()
	dataA, dataB := t.TempDir(), t.TempDir()
	open := func(id, dir, data string) *Manager {
		t.Helper()
		cfg := DefaultConfig(data, [32]byte{1})
		cfg.DeviceID = id
		m, err := NewManager(cfg, cloud, bidi(dir))
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	pass := func() {
		t.Helper()
		for range 2 {
			for _, x := range [][3]string{{"a", a, dataA}, {"b", b, dataB}} {
				m := open(x[0], x[1], x[2])
				syncOK(t, m)
				_ = m.Close()
			}
		}
	}
	names := []string{"caf\xe9", "caf\xe8", "\xd6\xd0\xce\xc4/\xce\xc4\xbc\xfe.txt", "\xff", "\xfe", "\ufffd", "\U0010F7FF", "half \xe4\xb8"}
	for _, name := range names {
		write(t, a, name, "content of "+name)
	}
	if err := os.Symlink("to \xe9", filepath.Join(a, "link \xe9")); err != nil {
		t.Fatal(err)
	}
	want := treeSnapshot(t, a)
	pass()
	for _, d := range []string{a, b} {
		if got := treeSnapshot(t, d); !maps.Equal(got, want) {
			t.Fatalf("got  %q\nwant %q", got, want)
		}
	}
	if err := os.Rename(filepath.Join(b, "caf\xe9"), filepath.Join(b, "caf\xe9 2")); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(b, "\xff")); err != nil {
		t.Fatal(err)
	}
	write(t, a, "\xd6\xd0\xce\xc4/\xce\xc4\xbc\xfe.txt", "changed")
	want = treeSnapshot(t, b)
	pass()
	assertTreesEqual(t, "a", a, "b", b)
	assertNoConflicts(t, a, b)
	if len(treeSnapshot(t, a)) != len(want) {
		t.Fatalf("%q", treeSnapshot(t, a))
	}

	for _, only := range []bool{false, true} {
		fc := FolderConfig{ID: "k", LocalDir: a, RemotePrefix: "/k", Mode: ModeBackup, BackupPolicy: PolicyMirror, SnapshotOnly: only, AutoSnapshot: true}
		m := newTestPeer(t, newFaultyCloud(t), [32]byte{1}, "a", nil, []FolderConfig{fc})
		rep, err := m.SyncOnce(context.Background(), SyncOptions{})
		if err != nil {
			t.Fatal(err)
		}
		out := t.TempDir()
		if _, err := m.RestoreBackupSnapshot(context.Background(), rep.Folders[0].SnapshotID, out); err != nil {
			t.Fatal(err)
		}
		if got, want := treeSnapshot(t, out), treeSnapshot(t, a); !maps.Equal(got, want) {
			t.Errorf("snapshot only %v\ngot  %q\nwant %q", only, got, want)
		}
	}
}

func TestDaemonAndNamesThatAreNotUTF8(t *testing.T) {
	cloud := newFaultyCloud(t)
	a, b := t.TempDir(), t.TempDir()
	startDaemon(t, cloud, "a", a, nil)
	startDaemon(t, cloud, "b", b, nil)
	write(t, a, "caf\xe9/one", "v1")
	write(t, a, "caf\xe8", "v1")
	waitEqual(t, "new", a, b)
	time.Sleep(200 * time.Millisecond)
	write(t, b, "caf\xe9/deep\xff/two", "v1")
	write(t, b, "caf\xe8", "v2, longer")
	waitEqual(t, "changed", a, b)
	if err := os.RemoveAll(filepath.Join(a, "caf\xe9")); err != nil {
		t.Fatal(err)
	}
	waitEqual(t, "deleted", a, b)
	if got := mustReadFile(t, filepath.Join(a, "caf\xe8")); got != "v2, longer" {
		t.Fatalf("got %q", got)
	}
}
