package cache

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"
)

const kib = 1 << 10

func newForAhead(t *testing.T, size int64) (*Store, func(name int) string, func(kind PutKind, name, size int)) {
	t.Helper()
	dir := t.TempDir()
	s, err := New(filepath.Join(dir, "staging"), filepath.Join(dir, "cache"), size)
	if err != nil {
		t.Fatal(err)
	}
	hash := func(name int) string { return fmt.Sprintf("%02x%062d", name%256, name) }
	return s, hash, func(kind PutKind, name, size int) {
		t.Helper()
		if err := s.PutBlobWithKind(hash(name), bytes.Repeat([]byte{byte(name)}, size), kind); err != nil {
			t.Fatal(err)
		}
	}
}

// What is fetched ahead is on the disk, also if it is large, and takes no memory.
func TestFetchedAheadGoesToTheDisk(t *testing.T) {
	s, hash, put := newForAhead(t, 64<<20)
	for i, size := range []int{1, 100 * kib, 3 << 20} {
		put(KindAhead, i, size)
		if !s.OnDisk(hash(i)) || !s.HasBlob(hash(i)) {
			t.Errorf("%d bytes are not on the disk", size)
		}
		buf := make([]byte, size)
		if n, ok, err := s.ReadBlob(hash(i), 0, buf); !ok || err != nil || n != size || buf[size-1] != byte(i) {
			t.Errorf("%d bytes, %v, %v", n, ok, err)
		}
	}
	s.SetRAMCap(16 << 20)
	put(KindAhead, 10, 100*kib)
	put(KindNormal, 11, 3<<20) // a large file that is read for the first time is only in memory
	if n := s.Stats().RAMBytes; n > 3<<20+3*kib+3<<20 {
		t.Errorf("%d bytes in memory", n)
	}
	if s.OnDisk(hash(11)) {
		t.Error("a file that was read once is on the disk")
	}
	put(KindAhead, 11, 3<<20)
	if !s.OnDisk(hash(11)) {
		t.Error("a file in memory was asked for and is still not on the disk")
	}
}

func TestRoomAhead(t *testing.T) {
	const size = 1000 * kib
	s, _, put := newForAhead(t, size)
	if n := s.RoomAhead(); n != size {
		t.Errorf("room for %d in an empty cache", n)
	}
	put(KindNormal, 1, 200*kib)
	if n := s.RoomAhead(); n != size-200*kib {
		t.Errorf("room for %d", n)
	}
	for i := range 10 {
		put(KindNormal, 10+i, 100*kib)
	}
	if n := s.RoomAhead(); n <= 0 || n > size/10 {
		t.Errorf("room for %d in a full cache", n)
	}
	s.SetMinFreeBytes(100 << 40)
	if n := s.RoomAhead(); n != 0 {
		t.Errorf("room for %d on a full disk", n)
	}
}

func TestMakeRoom(t *testing.T) {
	const size = 1000 * kib
	s, hash, put := newForAhead(t, size)
	pinned := make(map[string]bool)
	s.SetPinChecker(func(h string) bool { return pinned[h] })
	if n := s.MakeRoom(300 * kib); n != 300*kib {
		t.Errorf("room for %d in an empty cache", n)
	}
	for i := range 9 {
		pinned[hash(i)] = i < 4 // these are the oldest ones
		put(KindNormal, i, 100*kib)
	}
	if n := s.MakeRoom(100 * kib); n != 100*kib || !s.HasBlob(hash(5)) {
		t.Errorf("room for %d, although nothing had to go", n)
	}
	if n := s.MakeRoom(550 * kib); n != 550*kib {
		t.Errorf("room for %d", n)
	}
	for i := range 4 {
		if !s.OnDisk(hash(i)) {
			t.Errorf("pinned blob %d is gone", i)
		}
	}
	if n := s.MakeRoom(2 * size); n != size-400*kib {
		t.Errorf("room for %d besides what is pinned", n)
	}
	for i := range 6 {
		put(KindAhead, 100+i, 100*kib)
	}
	for i := range 6 {
		if !s.OnDisk(hash(100 + i)) {
			t.Errorf("blob %d is not there although there was room", i)
		}
	}
	s.SetMinFreeBytes(100 << 40)
	if n := s.MakeRoom(kib); n != 0 {
		t.Errorf("room for %d on a full disk", n)
	}
}
