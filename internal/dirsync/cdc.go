package dirsync

import (
	"context"
	"encoding/binary"
	"io"
	"os"

	"github.com/zeebo/blake3"
)

const (
	// FastCDC parameters for mutable large files (SQLite DBs, VM/disk images, archives).
	// Small files <= cdcMaxChunk stay single whole-file blobs (100% dedup compatible with VFS).
	// Large files > cdcMaxChunk split into 64-256 KiB content-defined chunks so scattered 4 KiB
	// writes cause ~16-32x less write amplification than 4 MiB fixed chunks while surviving
	// byte shifts (e.g. SQLite VACUUM or log/text insertions).
	cdcMinChunk = 64 * 1024
	cdcAvgChunk = 128 * 1024
	cdcMaxChunk = 256 * 1024

	// Normalized FastCDC Gear masks for ~128 KiB true average (min=64K, normal=128K, max=256K):
	// 17-bit maskS before normal (1/131072), 15-bit maskL after normal (1/32768) -> ~134 KiB mean.
	cdcMaskS uint64 = 0x0000d93353550000 // exact popcount = 17
	cdcMaskL uint64 = 0x0000d93353030000 // exact popcount = 15
)

var gearTable [256]uint64

func init() {
	h := blake3.New()
	_, _ = h.Write([]byte("hollow-fastcdc-gear-v1"))
	xof := h.Digest()
	var buf [256 * 8]byte
	_, _ = io.ReadFull(xof, buf[:])
	for i := 0; i < 256; i++ {
		gearTable[i] = binary.LittleEndian.Uint64(buf[i*8 : (i+1)*8])
	}
}

func cdcParams(cfgChunkSize int64) (minSz, avgSz, maxSz int, maskS, maskL uint64) {
	if cfgChunkSize > 0 && cfgChunkSize < cdcMaxChunk {
		maxSz = int(cfgChunkSize)
		minSz = max(4096, maxSz/4)
		avgSz = max(minSz, maxSz/2)
		if minSz > maxSz {
			minSz = maxSz
		}
		bits := 0
		for v := avgSz; v > 1; v >>= 1 {
			bits++
		}
		if bits < 8 {
			bits = 8
		}
		maskL = (uint64(1) << (bits - 1)) - 1
		maskS = (uint64(1) << (bits + 1)) - 1
		return minSz, avgSz, maxSz, maskS, maskL
	}
	return cdcMinChunk, cdcAvgChunk, cdcMaxChunk, cdcMaskS, cdcMaskL
}

// fastCDCCut returns the cut length in [minSz, min(len(data), maxSz)] for data.
func fastCDCCut(data []byte, minSz, avgSz, maxSz int, maskS, maskL uint64) int {
	n := len(data)
	if n <= minSz {
		return n
	}
	if n > maxSz {
		n = maxSz
	}
	normal := avgSz
	if normal > n {
		normal = n
	}
	var fp uint64
	i := minSz
	for ; i < normal; i++ {
		fp = (fp << 1) + gearTable[data[i]]
		if (fp & maskS) == 0 {
			return i + 1
		}
	}
	for ; i < n; i++ {
		fp = (fp << 1) + gearTable[data[i]]
		if (fp & maskL) == 0 {
			return i + 1
		}
	}
	return n
}

// isAllZero reports whether every byte in b is 0, scanning 8 bytes at a time.
func isAllZero(b []byte) bool {
	i := 0
	for ; i+8 <= len(b); i += 8 {
		if binary.LittleEndian.Uint64(b[i:i+8]) != 0 {
			return false
		}
	}
	for ; i < len(b); i++ {
		if b[i] != 0 {
			return false
		}
	}
	return true
}

// hasSparseGaps reports whether extents leave unwritten holes before expectedSize.
func hasSparseGaps(extents []struct{ Off, Len int64 }, expectedSize int64) bool {
	var cur int64
	for _, ex := range extents {
		if ex.Off > cur {
			return true
		}
		if ex.Off+ex.Len > cur {
			cur = ex.Off + ex.Len
		}
	}
	return cur < expectedSize
}

// streamFileChunks iterates all non-hole, non-zero content chunks of f deterministically:
//   - Files <= maxSz are read as a single chunk (preserving exact whole-file dedup with VFS).
//   - Files > maxSz use OS SEEK_DATA/SEEK_HOLE to skip sparse holes without disk I/O,
//     then split each data span via normalized FastCDC (64-256 KiB), eliding all-zero chunks
//     as sparse holes (omitted from extents, restored sparsely with 0 bytes transferred).
//
// It reads r from start to end. Only an *os.File can have holes that are skipped. onData, if any,
// sees everything that is read before the chunks made of it.
func streamFileChunks(
	ctx context.Context,
	r io.ReaderAt,
	fileSize int64,
	cfgChunkSize int64,
	onData func(fileOff int64, data []byte) error,
	onChunk func(fileOff int64, chunk []byte) error,
) error {
	if fileSize <= 0 {
		return nil
	}
	if onData == nil {
		onData = func(int64, []byte) error { return nil }
	}
	minSz, _, maxSz, _, _ := cdcParams(cfgChunkSize)

	if fileSize <= int64(maxSz) {
		buf := make([]byte, fileSize)
		if err := readFull(r, buf, 0); err != nil {
			return err
		}
		if err := onData(0, buf); err != nil {
			return err
		}
		if fileSize >= int64(minSz) && isAllZero(buf) {
			return nil
		}
		return onChunk(0, buf)
	}

	c := newChunker(cfgChunkSize, onChunk)
	buf := make([]byte, 1<<20)
	for _, sp := range dataSpans(r, fileSize) {
		for off, end := sp.Offset, sp.Offset+sp.Length; off < end; {
			if err := ctx.Err(); err != nil {
				return err
			}
			part := buf[:min(int64(len(buf)), end-off)]
			if err := readFull(r, part, off); err != nil {
				return err
			}
			if err := onData(off, part); err != nil {
				return err
			}
			if err := c.add(off, part); err != nil {
				return err
			}
			off += int64(len(part))
		}
		if err := c.flush(); err != nil {
			return err
		}
	}
	return nil
}

// dataSpans returns the parts of r that are not holes, in order.
func dataSpans(r io.ReaderAt, size int64) []dataSpan {
	if f, ok := r.(*os.File); ok {
		return findDataSpans(f, size)
	}
	return []dataSpan{{Offset: 0, Length: size}}
}

func readFull(r io.ReaderAt, p []byte, off int64) error {
	n, err := r.ReadAt(p, off)
	if n == len(p) {
		return nil
	}
	if err == nil || err == io.EOF {
		return errFileChangedMidRead
	}
	return err
}

// chunker cuts a run of data into chunks and leaves out those that are zero. Where it cuts depends
// only on the data since the run began.
type chunker struct {
	minSz, avgSz, maxSz int
	maskS, maskL        uint64

	buf  []byte
	off  int64 // of buf in the file
	emit func(fileOff int64, chunk []byte) error
}

func newChunker(cfgChunkSize int64, emit func(fileOff int64, chunk []byte) error) *chunker {
	c := &chunker{emit: emit}
	c.minSz, c.avgSz, c.maxSz, c.maskS, c.maskL = cdcParams(cfgChunkSize)
	return c
}

// add continues the run with p, which is at off in the file.
func (c *chunker) add(off int64, p []byte) error {
	if len(c.buf) == 0 {
		c.off = off
	}
	c.buf = append(c.buf, p...)
	return c.cut(c.maxSz)
}

// flush ends the run.
func (c *chunker) flush() error { return c.cut(1) }

// cut cuts chunks as long as at least want bytes are left.
func (c *chunker) cut(want int) error {
	rest := c.buf
	for len(rest) >= want {
		n := c.maxSz
		// Gear hashing is skipped for areas that are zero.
		if len(rest) < n || !isAllZero(rest[:n]) {
			n = fastCDCCut(rest, c.minSz, c.avgSz, c.maxSz, c.maskS, c.maskL)
			if !isAllZero(rest[:n]) {
				if err := c.emit(c.off, rest[:n]); err != nil {
					return err
				}
			}
		}
		rest = rest[n:]
		c.off += int64(n)
	}
	c.buf = c.buf[:copy(c.buf, rest)]
	return nil
}
