package cache

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/crypto"
)

func TestSystemBootTime(t *testing.T) {
	boot, err := systemBootTime()
	if err != nil {
		t.Fatal(err)
	}
	if now := time.Now(); boot.After(now) || now.Sub(boot) > 5*365*24*time.Hour {
		t.Fatalf("started at %v", boot)
	}
}

func TestWhatWasCachedRightBeforeAPowerCutIsNotUsed(t *testing.T) {
	defer func() { bootTime = systemBootTime }()
	now := time.Now()
	const (
		old    = "aa-old"    // had reached the disk long before the power cut
		recent = "bb-recent" // had perhaps not
		last   = "cc-last"
		after  = "dd-after" // was cached after the start
	)
	for name, tc := range map[string]struct {
		boot  time.Time
		index time.Time // last closed at
		lost  []string
	}{
		"power cut":            {boot: now.Add(-time.Minute), index: now.Add(-3 * time.Hour), lost: []string{recent, last}},
		"never closed":         {boot: now.Add(-time.Minute), lost: []string{recent, last}},
		"crash without reboot": {boot: now.Add(-48 * time.Hour), index: now.Add(-72 * time.Hour)},
		"opened since":         {boot: now.Add(-time.Minute), index: now.Add(-30 * time.Second)},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			open := func() *Store {
				st, err := New(filepath.Join(dir, "stg"), filepath.Join(dir, "cache"), 16<<20)
				if err != nil {
					t.Fatal(err)
				}
				return st
			}
			bootTime = func() (time.Time, error) { return now.Add(-48 * time.Hour), nil }
			st := open()
			data := bytes.Repeat([]byte{7}, 5000)
			for hash, at := range map[string]time.Time{
				old: now.Add(-2 * time.Hour), recent: now.Add(-5 * time.Minute), last: now.Add(-2 * time.Minute), after: now,
			} {
				if err := st.PutBlob(hash, data); err != nil {
					t.Fatal(err)
				}
				if err := os.Chtimes(filepath.Join(dir, "cache", st.blobRel(hash)), at, at); err != nil {
					t.Fatal(err)
				}
			}
			if err := st.SaveIndex(); err != nil {
				t.Fatal(err)
			}
			if tc.index.IsZero() {
				_ = os.Remove(st.indexPath())
			} else if err := os.Chtimes(st.indexPath(), tc.index, tc.index); err != nil {
				t.Fatal(err)
			}

			bootTime = func() (time.Time, error) { return tc.boot, nil }
			st = open()
			lost := make(map[string]bool)
			for _, hash := range tc.lost {
				lost[hash] = true
			}
			var size int64
			for _, hash := range []string{old, recent, last, after} {
				_, serr := os.Stat(filepath.Join(dir, "cache", st.blobRel(hash)))
				if st.HasBlob(hash) == lost[hash] || (serr != nil) != lost[hash] {
					t.Errorf("%s: cached %v, on disk %v", hash, st.HasBlob(hash), serr == nil)
				}
				if !lost[hash] {
					size += int64(len(data))
				}
			}
			if st.CacheBytes() != size {
				t.Errorf("the cache counts %d bytes, not %d", st.CacheBytes(), size)
			}
		})
	}
}

func TestFramesThatWereCutOff(t *testing.T) {
	const frame = crypto.FramePlainSize
	for _, left := range []int64{0, 1000, frame - 1} {
		for _, broken := range []uint64{0, 1, 2} {
			dir := t.TempDir()
			st, err := New(filepath.Join(dir, "stg"), filepath.Join(dir, "cache"), 16<<20)
			if err != nil {
				t.Fatal(err)
			}
			if err := st.PutFrames("ee", 0, bytes.Repeat([]byte{5}, 3*frame)); err != nil {
				t.Fatal(err)
			}
			if err := os.Truncate(filepath.Join(dir, "cache", st.frameRel("ee", broken)), left); err != nil {
				t.Fatal(err)
			}
			st.SetRAMCap(0) // read from the disk
			if st, err = New(filepath.Join(dir, "stg"), filepath.Join(dir, "cache"), 16<<20); err != nil {
				t.Fatal(err)
			}
			const off = 100
			buf := make([]byte, 3*frame-off)
			n, _, err := st.ReadFrames("ee", off, buf)
			if want := max(int(broken)*frame+int(left)-off, 0); err != nil || n > want {
				t.Errorf("frame %d has %d bytes: read %d (%v), but only %d are right", broken, left, n, err, want)
			}
		}
	}
}
