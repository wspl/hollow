package hsync

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/wspl/hollow/internal/meta"
)

// Lists of extents and blobs in binary. A database of 5 GB has more than 40,000 blobs, and all of
// them are listed in every snapshot.

var errExtentList = errors.New("damaged extent list")

// extentListV1 is the first byte of a list made by EncodeExtents. JSON never starts with it.
const extentListV1 = 1

// EncodeExtents encodes the extents of one file and the lengths of the blobs they are in.
func EncodeExtents(exts []ExtentRef, rawLen map[string]int64) ([]byte, error) {
	index := make(map[string]int)
	var lens []int64
	blobs := []byte{}
	for _, ex := range exts {
		if _, ok := index[ex.BlobHash]; ok {
			continue
		}
		n, ok := rawLen[ex.BlobHash]
		if !ok {
			return nil, fmt.Errorf("extent list: length of blob %s unknown", ex.BlobHash)
		}
		var err error
		if blobs, err = appendHash(blobs, ex.BlobHash); err != nil {
			return nil, err
		}
		blobs = binary.AppendUvarint(blobs, uint64(n))
		index[ex.BlobHash] = len(lens)
		lens = append(lens, n)
	}
	out := binary.AppendUvarint([]byte{extentListV1}, uint64(len(lens)))
	out = append(out, blobs...)
	return appendExtents(out, exts, index, lens), nil
}

// DecodeExtents is the inverse of EncodeExtents.
func DecodeExtents(b []byte) (exts []ExtentRef, rawLen map[string]int64, err error) {
	r := &listReader{b: b}
	if v := r.take(1); r.err == nil && v[0] != extentListV1 {
		return nil, nil, fmt.Errorf("unsupported extent list version %d", v[0])
	}
	n := r.count(33)
	hashes, lens := make([]string, n), make([]int64, n)
	rawLen = make(map[string]int64, n)
	for i := range hashes {
		hashes[i] = hex.EncodeToString(r.take(32))
		lens[i] = int64(r.uint())
		rawLen[hashes[i]] = lens[i]
	}
	exts = r.extents(hashes, lens)
	if r.err == nil && len(r.b) > 0 {
		r.err = errExtentList
	}
	if r.err != nil {
		return nil, nil, r.err
	}
	return exts, rawLen, nil
}

func appendHash(b []byte, hash string) ([]byte, error) {
	raw, err := hex.DecodeString(hash)
	if err != nil || len(raw) != 32 {
		return nil, fmt.Errorf("invalid blob hash %q", hash)
	}
	return append(b, raw...), nil
}

func appendString(b []byte, s string) []byte {
	return append(binary.AppendUvarint(b, uint64(len(s))), s...)
}

// appendExtents encodes every number as the difference to what usually comes next: extents follow
// each other, and so do the parts of a blob.
func appendExtents(b []byte, exts []ExtentRef, index map[string]int, rawLen []int64) []byte {
	b = binary.AppendUvarint(b, uint64(len(exts)))
	next := make(map[int]int64) // where the last extent in a blob ended
	var end int64
	last := -1
	for _, ex := range exts {
		i := index[ex.BlobHash]
		b = binary.AppendVarint(b, ex.FileOffset-end)
		b = binary.AppendVarint(b, int64(i-last))
		b = binary.AppendVarint(b, ex.BlobOffset-next[i])
		if ex.BlobOffset+ex.Length == rawLen[i] {
			b = append(b, 0) // up to the end of the blob
		} else {
			b = binary.AppendUvarint(b, uint64(ex.Length))
		}
		end, last, next[i] = ex.FileOffset+ex.Length, i, ex.BlobOffset+ex.Length
	}
	return b
}

type listReader struct {
	b   []byte
	err error
}

func (r *listReader) fail() {
	r.b = nil
	if r.err == nil {
		r.err = errExtentList
	}
}

func (r *listReader) uint() uint64 {
	v, n := binary.Uvarint(r.b)
	if n <= 0 {
		r.fail()
		return 0
	}
	r.b = r.b[n:]
	return v
}

func (r *listReader) int() int64 {
	v, n := binary.Varint(r.b)
	if n <= 0 {
		r.fail()
		return 0
	}
	r.b = r.b[n:]
	return v
}

func (r *listReader) take(n int) []byte {
	if n < 0 || n > len(r.b) {
		r.fail()
		return nil
	}
	v := r.b[:n]
	r.b = r.b[n:]
	return v
}

func (r *listReader) string() string {
	n := r.uint()
	if n > uint64(len(r.b)) {
		r.fail()
		return ""
	}
	return string(r.take(int(n)))
}

// count reads the number of items that follow, each at least size bytes long.
func (r *listReader) count(size int) int {
	n := r.uint()
	if n > uint64(len(r.b)/size) {
		r.fail()
		return 0
	}
	return int(n)
}

func (r *listReader) extents(hashes []string, rawLen []int64) []ExtentRef {
	n := r.count(4)
	if n == 0 {
		return nil
	}
	out := make([]ExtentRef, 0, n)
	next := make(map[int]int64)
	var end int64
	last := -1
	for range n {
		off := end + r.int()
		i := int64(last) + r.int()
		if r.err != nil || i < 0 || i >= int64(len(hashes)) {
			r.fail()
			return nil
		}
		last = int(i)
		from := next[last] + r.int()
		length := int64(r.uint())
		if length == 0 {
			length = rawLen[last] - from
		}
		if r.err != nil || off < 0 || from < 0 || length < 0 || from > rawLen[last] || length > rawLen[last]-from {
			r.fail()
			return nil
		}
		out = append(out, ExtentRef{FileOffset: off, Length: length, BlobHash: hashes[last], BlobOffset: from})
		end, next[last] = off+length, from+length
	}
	return out
}

// hasPartialExtents reports whether an entry of the shard uses only a part of a blob.
func (s *BackupTreeShard) hasPartialExtents() bool {
	return partialExtents(s.Entries, s.Blobs)
}

func partialExtents(entries []BackupEntry, blobs map[string]BlobRecord) bool {
	for i := range entries {
		for _, ex := range entries[i].Extents {
			if ex.BlobOffset != 0 {
				return true
			}
			if br, ok := blobs[ex.BlobHash]; ok && br.RawLen != ex.Length {
				return true
			}
		}
	}
	return false
}

// packShard encodes the entries and blobs of a shard. The result only depends on the entries, in
// their order, and on the records of the blobs they use.
func packShard(s *BackupTreeShard) ([]byte, error) {
	index := make(map[string]int)
	packs := make(map[[2]string]int)
	var lens, packEnd []int64
	var packList, blobList []byte
	lastPack := 0
	for i := range s.Entries {
		for _, ex := range s.Entries[i].Extents {
			if _, ok := index[ex.BlobHash]; ok {
				continue
			}
			br, ok := s.Blobs[ex.BlobHash]
			if !ok {
				return nil, fmt.Errorf("%s: record of blob %s missing", s.Entries[i].RelPath, ex.BlobHash)
			}
			key := [2]string{br.PackID, br.RemoteID}
			p, ok := packs[key]
			if !ok {
				p = len(packEnd)
				packs[key] = p
				packEnd = append(packEnd, 0)
				packList = appendString(appendString(packList, br.PackID), br.RemoteID)
			}
			var err error
			if blobList, err = appendHash(blobList, ex.BlobHash); err != nil {
				return nil, err
			}
			blobList = binary.AppendVarint(blobList, int64(p-lastPack))
			blobList = binary.AppendVarint(blobList, br.PackOffset-packEnd[p])
			blobList = binary.AppendUvarint(blobList, uint64(br.RawLen))
			blobList = binary.AppendVarint(blobList, br.EncLen-br.RawLen)
			blobList = append(blobList, br.Flags)
			lastPack, packEnd[p] = p, br.PackOffset+br.EncLen
			index[ex.BlobHash] = len(lens)
			lens = append(lens, br.RawLen)
		}
	}
	out := binary.AppendUvarint(nil, uint64(len(packEnd)))
	out = append(out, packList...)
	out = binary.AppendUvarint(out, uint64(len(lens)))
	out = append(out, blobList...)
	out = binary.AppendUvarint(out, uint64(len(s.Entries)))
	for i := range s.Entries {
		ent := &s.Entries[i]
		out = appendString(out, ent.RelPath)
		out = binary.AppendUvarint(out, uint64(ent.Kind))
		out = binary.AppendUvarint(out, uint64(ent.Mode))
		out = binary.AppendVarint(out, ent.Size)
		out = binary.AppendVarint(out, ent.MtimeNS)
		out = appendString(out, ent.Target)
		out = appendString(out, ent.ContentHash)
		out = appendExtents(out, ent.Extents, index, lens)
	}
	return out, nil
}

func unpackShard(b []byte) (*BackupTreeShard, error) {
	r := &listReader{b: b}
	packs := make([][2]string, r.count(2))
	packEnd := make([]int64, len(packs))
	for i := range packs {
		packs[i] = [2]string{r.string(), r.string()}
	}
	n := r.count(37)
	hashes, lens := make([]string, n), make([]int64, n)
	s := &BackupTreeShard{Version: BackupShardVersionPages, Blobs: make(map[string]BlobRecord, n)}
	var p int64
	for i := range hashes {
		hashes[i] = hex.EncodeToString(r.take(32))
		if p += r.int(); r.err != nil || p < 0 || p >= int64(len(packs)) {
			r.fail()
			return nil, r.err
		}
		br := BlobRecord{Hash: hashes[i], PackID: packs[p][0], RemoteID: packs[p][1]}
		br.PackOffset = packEnd[p] + r.int()
		br.RawLen = int64(r.uint())
		br.EncLen = br.RawLen + r.int()
		if v := r.take(1); v != nil {
			br.Flags = v[0]
		}
		if br.PackOffset < 0 || br.RawLen < 0 || br.EncLen < 0 {
			r.fail()
		}
		packEnd[p] = br.PackOffset + br.EncLen
		lens[i] = br.RawLen
		s.Blobs[br.Hash] = br
	}
	s.Entries = make([]BackupEntry, r.count(8))
	for i := range s.Entries {
		ent := &s.Entries[i]
		ent.RelPath = r.string()
		ent.Kind = meta.InodeKind(r.uint())
		ent.Mode = uint32(r.uint())
		ent.Size = r.int()
		ent.MtimeNS = r.int()
		ent.Target = r.string()
		ent.ContentHash = r.string()
		ent.Extents = r.extents(hashes, lens)
	}
	if r.err == nil && len(r.b) > 0 {
		r.err = errExtentList
	}
	if r.err != nil {
		return nil, r.err
	}
	return s, nil
}
