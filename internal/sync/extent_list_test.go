package hsync

import (
	"encoding/hex"
	"math/rand"
	"reflect"
	"strings"
	"testing"

	"github.com/wspl/hollow/internal/meta"
)

func randomShard(r *rand.Rand, files, extents int) *BackupTreeShard {
	s := &BackupTreeShard{Blobs: map[string]BlobRecord{}}
	var hashes []string
	for i := range files * 4 {
		raw := make([]byte, 32)
		r.Read(raw)
		n := int64(r.Intn(256*1024) + 1)
		br := BlobRecord{
			Hash: hex.EncodeToString(raw), PackID: "p_" + string(rune('a'+i%3)), RemoteID: "r" + string(rune('a'+i%3)),
			PackOffset: r.Int63n(1 << 40), RawLen: n, EncLen: n + int64(r.Intn(80)) - 40, Flags: uint8(r.Intn(2)),
		}
		br.EncLen = max(br.EncLen, 0)
		s.Blobs[br.Hash] = br
		hashes = append(hashes, br.Hash)
	}
	used := map[string]BlobRecord{}
	for f := range files {
		ent := BackupEntry{
			RelPath: "dir/文件" + strings.Repeat("x", f), Kind: meta.KindFile, Mode: 0o640, Size: 1 << 41,
			MtimeNS: -r.Int63(), ContentHash: "p1:abc",
		}
		var off int64
		for range r.Intn(extents + 1) {
			br := s.Blobs[hashes[r.Intn(len(hashes))]]
			used[br.Hash] = br
			from := r.Int63n(br.RawLen)
			n := r.Int63n(br.RawLen-from) + 1
			if r.Intn(3) == 0 {
				from, n = 0, br.RawLen
			}
			off += int64(r.Intn(2)) * r.Int63n(1<<30)
			ent.Extents = append(ent.Extents, ExtentRef{FileOffset: off, Length: n, BlobHash: br.Hash, BlobOffset: from})
			off += n
		}
		s.Entries = append(s.Entries, ent)
	}
	s.Entries = append(s.Entries, BackupEntry{RelPath: "l", Kind: meta.KindSymlink, Target: "../t", Mode: 0o777})
	s.Blobs = used
	return s
}

func TestShardWithPartsOfBlobs(t *testing.T) {
	var key [32]byte
	r := rand.New(rand.NewSource(1))
	for range 200 {
		s := randomShard(r, 1+r.Intn(5), r.Intn(200))
		hash, enc, err := EncodeBackupTreeShard(key, s)
		if err != nil {
			t.Fatal(err)
		}
		got, err := DecodeBackupTreeShard(key, hash, enc)
		if err != nil {
			t.Fatal(err)
		}
		if len(got.Blobs) == 0 {
			got.Blobs = s.Blobs
		}
		if !reflect.DeepEqual(got, s) {
			t.Fatalf("got %+v\nwant %+v", got, s)
		}
		again, _, err := EncodeBackupTreeShard(key, got)
		if err != nil || again != hash {
			t.Fatalf("hash changed from %s to %s: %v", hash, again, err)
		}
		for _, ent := range s.Entries {
			lens := map[string]int64{}
			for h, br := range s.Blobs {
				lens[h] = br.RawLen
			}
			b, err := EncodeExtents(ent.Extents, lens)
			if err != nil {
				t.Fatal(err)
			}
			exts, gotLens, err := DecodeExtents(b)
			if err != nil || !reflect.DeepEqual(exts, ent.Extents) {
				t.Fatalf("%v: got %v want %v", err, exts, ent.Extents)
			}
			for h, n := range gotLens {
				if lens[h] != n {
					t.Fatalf("length %d of blob %s, want %d", n, h, lens[h])
				}
			}
		}
	}
}

// Shards without parts of blobs keep their old form. A new hash would upload them all again, and
// older versions of hollow could not read them.
func TestShardVersionOnlyWhenNeeded(t *testing.T) {
	var key [32]byte
	h := strings.Repeat("ab", 32)
	s := &BackupTreeShard{
		Entries: []BackupEntry{{RelPath: "a", Kind: meta.KindFile, Mode: 0o644, Size: 9, ContentHash: "c", Extents: []ExtentRef{{Length: 9, BlobHash: h}}}},
		Blobs:   map[string]BlobRecord{h: {Hash: h, PackID: "p", RemoteID: "r", EncLen: 49, RawLen: 9}},
	}
	hash, _, err := EncodeBackupTreeShard(key, s)
	if err != nil || s.Version != BackupSnapshotVersionMerkle {
		t.Fatalf("version %d: %v", s.Version, err)
	}
	const want = "694a7e79a2f0dc9c6d536b2cd8816fae11afcc348e1a5bd41b8b36b912cfe4f0"
	if hash != want {
		t.Fatalf("hash of an unchanged shard is %s, was %s", hash, want)
	}
	s.Entries[0].Extents[0].Length = 8
	if _, _, err := EncodeBackupTreeShard(key, s); err != nil || s.Version != BackupShardVersionPages {
		t.Fatalf("version %d: %v", s.Version, err)
	}
}

func FuzzUnpackShard(f *testing.F) {
	r := rand.New(rand.NewSource(2))
	for range 5 {
		b, err := packShard(randomShard(r, 3, 20))
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		if s, err := unpackShard(b); err == nil {
			for _, ent := range s.Entries {
				for _, ex := range ent.Extents {
					if ex.FileOffset < 0 || ex.BlobOffset < 0 || ex.Length < 0 || ex.BlobOffset+ex.Length > s.Blobs[ex.BlobHash].RawLen {
						t.Fatalf("extent %+v", ex)
					}
				}
			}
		}
		_, _, _ = DecodeExtents(b)
	})
}
