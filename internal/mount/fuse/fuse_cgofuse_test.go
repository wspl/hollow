//go:build windows || ((darwin || linux) && cgo && cgofuse)

package fusemount

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/winfsp/cgofuse/fuse"
	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
	hsync "github.com/wspl/hollow/internal/sync"
	"github.com/wspl/hollow/internal/vfs"
)

func TestCgoFUSEOperationsEndToEnd(t *testing.T) {
	base := t.TempDir()
	m, err := meta.Open(filepath.Join(base, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	c, err := cache.New(filepath.Join(base, "staging"), filepath.Join(base, "cache"), 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	b, err := store.NewLocalDir(filepath.Join(base, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	var mk [32]byte
	mk[0] = 11
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence = 0
	hfs := vfs.New(vfs.DefaultConfig(), pcfg, mk, m, c, b)
	cfs := newCgoFS(hfs)

	var sfs fuse.Statfs_t
	if rc := cfs.Statfs("/", &sfs); rc != 0 || sfs.Blocks == 0 {
		t.Fatalf("Statfs failed rc=%d blocks=%d", rc, sfs.Blocks)
	}
	if rc := cfs.Mkdir("/photos", 0o755); rc != 0 {
		t.Fatalf("Mkdir failed: %d", rc)
	}
	rc, fh := cfs.Create("/photos/a.jpg", fuse.O_RDWR|fuse.O_CREAT, 0o644)
	if rc != 0 {
		t.Fatalf("Create failed: %d", rc)
	}
	payload, _ := crypto.RandomBytes(128 * 1024)
	if n := cfs.Write("/photos/a.jpg", payload, 0, fh); n != len(payload) {
		t.Fatalf("Write returned %d want %d", n, len(payload))
	}
	var st fuse.Stat_t
	if rc := cfs.Getattr("/photos/a.jpg", &st, fh); rc != 0 || st.Size != int64(len(payload)) {
		t.Fatalf("live Getattr rc=%d size=%d", rc, st.Size)
	}
	if rc := cfs.Flush("/photos/a.jpg", fh); rc != 0 {
		t.Fatalf("Flush failed: %d", rc)
	}
	if rc := cfs.Release("/photos/a.jpg", fh); rc != 0 {
		t.Fatalf("Release failed: %d", rc)
	}

	rc, dfh := cfs.Opendir("/photos")
	if rc != 0 {
		t.Fatalf("Opendir failed: %d", rc)
	}
	seen := map[string]int64{}
	cfs.Readdir("/photos", func(name string, st *fuse.Stat_t, ofst int64) bool {
		seen[name] = st.Size
		return true
	}, 0, dfh)
	cfs.Releasedir("/photos", dfh)
	if seen["a.jpg"] != int64(len(payload)) {
		t.Fatalf("ReaddirPlus missing/wrong size for a.jpg: %+v", seen)
	}

	if err := hfs.FlushAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, _, err := hfs.Evict("/"); err != nil {
		t.Fatal(err)
	}
	rc, rfh := cfs.Open("/photos/a.jpg", fuse.O_RDONLY)
	if rc != 0 {
		t.Fatalf("Open failed: %d", rc)
	}
	got := make([]byte, len(payload))
	if n := cfs.Read("/photos/a.jpg", got, 0, rfh); n != len(payload) || !bytes.Equal(got, payload) {
		t.Fatalf("cold Read mismatch n=%d", n)
	}
	cfs.Release("/photos/a.jpg", rfh)

	if rc := cfs.Rename("/photos/a.jpg", "/photos/b.jpg"); rc != 0 {
		t.Fatalf("Rename failed: %d", rc)
	}
	if rc := cfs.Symlink("b.jpg", "/photos/link.jpg"); rc != 0 {
		t.Fatalf("Symlink failed: %d", rc)
	}
	if rc, tgt := cfs.Readlink("/photos/link.jpg"); rc != 0 || tgt != "b.jpg" {
		t.Fatalf("Readlink rc=%d tgt=%q", rc, tgt)
	}
	if rc := cfs.Truncate("/photos/b.jpg", 1024, ^uint64(0)); rc != 0 {
		t.Fatalf("Truncate failed: %d", rc)
	}
	if rc := cfs.Getattr("/photos/b.jpg", &st, ^uint64(0)); rc != 0 || st.Size != 1024 {
		t.Fatalf("post-truncate Getattr rc=%d size=%d", rc, st.Size)
	}
	if rc := cfs.Unlink("/photos/b.jpg"); rc != 0 {
		t.Fatalf("Unlink b.jpg failed: %d", rc)
	}
	if rc := cfs.Unlink("/photos/link.jpg"); rc != 0 {
		t.Fatalf("Unlink link.jpg failed: %d", rc)
	}
	if rc := cfs.Rmdir("/photos"); rc != 0 {
		t.Fatalf("Rmdir failed: %d", rc)
	}
}

// Regression test for Lazy Copy-on-Write on O_RDWR opens of cloud-only files:
//   - Open(O_RDWR) downloads 0 bytes and does not dirty or materialize the file
//   - Read() serves 64 KiB framed Range GETs instead of downloading the full multi-MiB file
//   - Release() without writes leaves the file StateCloudOnly
//   - First Write() on an O_RDWR handle seamlessly materializes and persists mutations bit-exact
func TestCgoFS_LazyCOW_OpenRDWRZeroDownloadOnReadAndMaterializeOnWrite(t *testing.T) {
	base := t.TempDir()
	m, err := meta.Open(filepath.Join(base, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	c, err := cache.New(filepath.Join(base, "staging"), filepath.Join(base, "cache"), 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	b, err := store.NewLocalDir(filepath.Join(base, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	var mk [32]byte
	mk[0] = 22
	pcfg := pack.DefaultConfig()
	pcfg.ChunkSize = 4 << 20
	pcfg.TargetPackSize = 16 << 20
	pcfg.Quiescence = 0
	hfs := vfs.New(vfs.DefaultConfig(), pcfg, mk, m, c, b)
	cfs := newCgoFS(hfs)

	// Upload a 12 MiB cloud file (3 x 4 MiB framed chunks).
	raw, _ := crypto.RandomBytes(12 << 20)
	rc, fh := cfs.Create("/catalog.sqlite", fuse.O_RDWR|fuse.O_CREAT, 0o644)
	if rc != 0 {
		t.Fatalf("Create failed: %d", rc)
	}
	if n := cfs.Write("/catalog.sqlite", raw, 0, fh); n != len(raw) {
		t.Fatalf("Write returned %d want %d", n, len(raw))
	}
	cfs.Release("/catalog.sqlite", fh)
	if err := hfs.FlushAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, _, err := hfs.Evict("/"); err != nil {
		t.Fatal(err)
	}
	hfs.ResetColdReadState()

	// 1. Open O_RDWR (no O_TRUNC): MUST download 0 bytes!
	gets0 := b.Stats().GetRequests.Load()
	bytes0 := b.Stats().GetBytes.Load()
	rc, rwfh := cfs.Open("/catalog.sqlite", fuse.O_RDWR)
	if rc != 0 {
		t.Fatalf("Open O_RDWR failed: %d", rc)
	}
	if got := b.Stats().GetRequests.Load() - gets0; got != 0 {
		t.Fatalf("Open(O_RDWR) eagerly downloaded %d GETs before any Read/Write!", got)
	}

	// 2. Random 4 KiB read at offset 6 MiB: MUST fetch only 1 framed 64 KiB block (< 128 KiB), NOT 12 MiB!
	buf := make([]byte, 4096)
	const probeOff = 6*1024*1024 + 4096
	if n := cfs.Read("/catalog.sqlite", buf, probeOff, rwfh); n != len(buf) || !bytes.Equal(buf, raw[probeOff:probeOff+4096]) {
		t.Fatalf("lazy O_RDWR read mismatch: n=%d", n)
	}
	gotBytes := b.Stats().GetBytes.Load() - bytes0
	if gotBytes > 128*1024 {
		t.Fatalf("lazy O_RDWR 4 KiB read downloaded %d bytes (expected <= 128 KiB framed read)", gotBytes)
	}
	cfs.Release("/catalog.sqlite", rwfh)

	// File must still be StateCloudOnly (never dirtied or materialized into staging).
	node, err := hfs.LookupPath("/catalog.sqlite")
	if err != nil || node.State != meta.StateCloudOnly {
		t.Fatalf("expected StateCloudOnly after read-only O_RDWR session, got state=%v err=%v", node.State, err)
	}

	// 3. Open O_RDWR again, read, then Write 16 bytes -> lazy COW MUST materialize and persist cleanly!
	rc, rwfh2 := cfs.Open("/catalog.sqlite", fuse.O_RDWR)
	if rc != 0 {
		t.Fatalf("second Open O_RDWR failed: %d", rc)
	}
	patch := []byte("LAZY-COW-PATCHED")
	if n := cfs.Write("/catalog.sqlite", patch, 100, rwfh2); n != len(patch) {
		t.Fatalf("lazy COW Write failed: %d", n)
	}
	if rc := cfs.Flush("/catalog.sqlite", rwfh2); rc != 0 {
		t.Fatalf("Flush after lazy COW failed: %d", rc)
	}
	if rc := cfs.Release("/catalog.sqlite", rwfh2); rc != 0 {
		t.Fatalf("Release after lazy COW failed: %d", rc)
	}

	// Verify mutated bytes AND untouched tail bytes read back bit-exact!
	want := make([]byte, len(raw))
	copy(want, raw)
	copy(want[100:], patch)
	check := make([]byte, len(want))
	if n, err := hfs.ReadAt(context.Background(), node.Ino, check, 0); err != nil || n != len(want) || !bytes.Equal(check, want) {
		t.Fatalf("post-lazy-COW readback mismatch: n=%d err=%v", n, err)
	}

	// 4. Replacing the file, as Open(O_WRONLY) and Truncate(0), downloads nothing.
	if err := hfs.FlushAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, _, err := hfs.Evict("/"); err != nil {
		t.Fatal(err)
	}
	hfs.ResetColdReadState()
	gets0 = b.Stats().GetRequests.Load()
	rc, wfh := cfs.Open("/catalog.sqlite", fuse.O_WRONLY)
	if rc != 0 {
		t.Fatalf("Open O_WRONLY failed: %d", rc)
	}
	if rc := cfs.Truncate("/catalog.sqlite", 0, wfh); rc != 0 {
		t.Fatalf("Truncate failed: %d", rc)
	}
	if n := cfs.Write("/catalog.sqlite", patch, 0, wfh); n != len(patch) {
		t.Fatalf("Write returned %d", n)
	}
	if rc := cfs.Release("/catalog.sqlite", wfh); rc != 0 {
		t.Fatalf("Release failed: %d", rc)
	}
	if got := b.Stats().GetRequests.Load() - gets0; got != 0 {
		t.Fatalf("replacing the file took %d GETs", got)
	}
	if n, err := hfs.ReadAt(context.Background(), node.Ino, check, 0); n != len(patch) || !bytes.Equal(check[:n], patch) {
		t.Fatalf("read %d bytes after replacing the file, %v", n, err)
	}
}

func TestCgoFSBackupTimeTravelOpenRDWRReturnsEROFS(t *testing.T) {
	tmp := t.TempDir()
	key := [32]byte{0x31, 0x32, 0x33, 0x34}
	mb, err := store.NewLocalDir(filepath.Join(tmp, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}

	// Upload a 4 MiB encrypted blob directly into a pack + backup snapshot (simulating remote server).
	raw := make([]byte, 4*1024*1024)
	for i := range raw {
		raw[i] = byte((i*37 + 11) & 0xff)
	}
	h := crypto.HashBytes(raw)
	hexH := crypto.HashHex(h)
	enc, flags, err := crypto.EncryptBlob(key, h, raw, false)
	if err != nil {
		t.Fatal(err)
	}
	rid, err := mb.PutPack(context.Background(), "pack-hist-db", enc)
	if err != nil {
		t.Fatal(err)
	}
	st, err := hsync.NewBackendObjectStore(mb)
	if err != nil {
		t.Fatal(err)
	}
	snap := &hsync.BackupSnapshot{
		Version:   hsync.WireFormatVersion,
		ID:        "db-20261218-020000-112233",
		FolderID:  "db",
		DeviceID:  "prod-db",
		CreatedNS: time.Now().UnixNano(),
		FileCount: 1,
		Entries: []hsync.BackupEntry{{
			RelPath:     "app.sqlite",
			Kind:        meta.KindFile,
			Mode:        0o644,
			Size:        int64(len(raw)),
			ContentHash: hexH,
			Extents:     []hsync.ExtentRef{{FileOffset: 0, Length: int64(len(raw)), BlobHash: hexH}},
		}},
		Blobs: map[string]hsync.BlobRecord{
			hexH: {
				Hash:       hexH,
				PackID:     "pack-hist-db",
				RemoteID:   rid,
				PackOffset: 0,
				EncLen:     int64(len(enc)),
				RawLen:     int64(len(raw)),
				Flags:      flags,
			},
		},
	}
	if _, err := hsync.PutBackupSnapshot(context.Background(), st, key, snap); err != nil {
		t.Fatal(err)
	}

	// Blank client FUSE mount (SyncEnabled: false).
	m, err := meta.Open(filepath.Join(tmp, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	c, err := cache.New(filepath.Join(tmp, "staging"), filepath.Join(tmp, "cache"), 32<<20)
	if err != nil {
		t.Fatal(err)
	}
	hfs := vfs.New(vfs.Config{SyncEnabled: false}, pack.DefaultConfig(), key, m, c, mb)
	hfs.Start(context.Background())
	defer hfs.Stop()

	cfs := newCgoFS(hfs)
	p := "/.backups/" + snap.ID + "/app.sqlite"

	// 1. Open O_RDWR (as sqlite3 does by default!) MUST return -fuse.EROFS immediately so sqlite3 falls back to O_RDONLY.
	if rc, _ := cfs.Open(p, fuse.O_RDWR); rc != -fuse.EROFS {
		t.Fatalf("Open(O_RDWR) on /.backups file returned %d, want -fuse.EROFS (%d)", rc, -fuse.EROFS)
	}
	if rc, _ := cfs.Open(p, fuse.O_WRONLY); rc != -fuse.EROFS {
		t.Fatalf("Open(O_WRONLY) on /.backups file returned %d, want -fuse.EROFS (%d)", rc, -fuse.EROFS)
	}

	// 2. Open O_RDONLY succeeds and fetches ONLY the requested framed 64 KiB slice (< 128 KiB), NOT all 4 MiB!
	bytes0 := mb.Stats().GetBytes.Load()
	rc, fh := cfs.Open(p, fuse.O_RDONLY)
	if rc != 0 {
		t.Fatalf("Open(O_RDONLY) failed: %d", rc)
	}
	const off = 2*1024*1024 + 4096
	buf := make([]byte, 4096)
	if n := cfs.Read(p, buf, off, fh); n != len(buf) || !bytes.Equal(buf, raw[off:off+4096]) {
		t.Fatalf("Read from /.backups file mismatch: n=%d", n)
	}
	if got := mb.Stats().GetBytes.Load() - bytes0; got > 128*1024 {
		t.Fatalf("4 KiB random slice in /.backups downloaded %d bytes (expected <= 128 KiB framed read)", got)
	}
	cfs.Release(p, fh)
}

func TestAccessByOtherUsers(t *testing.T) {
	cfs, hfs := newTestCgoFS(t)
	cfs.uid, cfs.gid = 501, 20
	add := func(name string, mode uint32) {
		if _, err := hfs.CreateFile(1, name, mode); err != nil {
			t.Fatal(err)
		}
	}
	add("private", 0o600)
	add("group", 0o640)
	add("public", 0o755)
	add("closed", 0)
	const r, w, x = fuse.R_OK, fuse.W_OK, fuse.X_OK
	type user struct{ uid, gid uint32 }
	me, colleague, stranger, root := user{501, 20}, user{502, 20}, user{503, 30}, user{0, 0}
	may := func(u user, p string, mask uint32) bool {
		cfs.caller = func() (uint32, uint32) { return u.uid, u.gid }
		return cfs.Access(p, mask) == 0
	}
	for _, allowOther := range []bool{false, true} {
		cfs.checkAccess, cfs.allowOther = true, allowOther
		for _, c := range []struct {
			who  user
			file string
			mask uint32
			want bool
		}{
			{me, "/private", r | w, true}, {me, "/closed", r, !allowOther}, {me, "/", r | w | x, true},
			{colleague, "/private", r, false}, {colleague, "/group", r, allowOther}, {colleague, "/group", w, false},
			{stranger, "/group", r, false}, {stranger, "/public", r | x, allowOther}, {stranger, "/public", w, false},
			{stranger, "/private", r, false}, {stranger, "/", x, allowOther},
			{root, "/private", r | w, true}, {root, "/private", x, false}, {root, "/public", x, true},
		} {
			if got := may(c.who, c.file, c.mask); got != c.want {
				t.Errorf("allowOther=%v: user %d, %s, rights %o: %v", allowOther, c.who.uid, c.file, c.mask, got)
			}
		}
		may(stranger, "/", x)
		if rc := cfs.Chmod("/public", 0o777); rc != -fuse.EPERM {
			t.Errorf("a stranger changed the permissions: %d", rc)
		}
		may(me, "/", x)
		if rc := cfs.Chmod("/public", 0o755); rc != 0 {
			t.Errorf("the owner may not change the permissions: %d", rc)
		}
	}
	cfs.checkAccess = false // where the kernel checks
	if !may(stranger, "/private", r) {
		t.Error("checked twice")
	}
}
