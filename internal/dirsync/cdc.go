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
//   - Files > maxSz are split via normalized FastCDC (64-256 KiB). Aligned blocks of 64 KiB that are
//     zero are left out, and what follows them is split on its own.
//
// Two files with the same content are always split alike: which of the zeros are holes depends on the
// program that wrote the file, and only saves reading them.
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
	block := int64(c.minSz)
	buf := make([]byte, max(1, (1<<20)/block)*block)
	for _, sp := range alignSpans(dataSpans(r, fileSize), block, fileSize) {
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
			if err := c.addNonZero(off, part, int(block)); err != nil {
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

func (s dataSpan) end() int64 { return s.Offset + s.Length }

// dataSpans returns the parts of r that are not holes, in order.
func dataSpans(r io.ReaderAt, size int64) []dataSpan {
	if f, ok := r.(*os.File); ok {
		return findDataSpans(f, size)
	}
	return []dataSpan{{Offset: 0, Length: size}}
}

// alignSpans widens spans to whole blocks and joins those that then touch.
func alignSpans(spans []dataSpan, block, size int64) []dataSpan {
	var out []dataSpan
	for _, sp := range spans {
		from := sp.Offset / block * block
		to := min((sp.Offset+sp.Length+block-1)/block*block, size)
		if n := len(out); n > 0 && from <= out[n-1].Offset+out[n-1].Length {
			out[n-1].Length = to - out[n-1].Offset
		} else {
			out = append(out, dataSpan{Offset: from, Length: to - from})
		}
	}
	return out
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
	zero func(fileOff, n int64) // told about what is left out, if set
}

func newChunker(cfgChunkSize int64, emit func(fileOff int64, chunk []byte) error) *chunker {
	c := &chunker{emit: emit}
	c.minSz, c.avgSz, c.maxSz, c.maskS, c.maskL = cdcParams(cfgChunkSize)
	return c
}

// add continues the run with p, which is at off in the file. After a gap, a new one begins.
func (c *chunker) add(off int64, p []byte) error {
	if len(c.buf) > 0 && off != c.off+int64(len(c.buf)) {
		if err := c.flush(); err != nil {
			return err
		}
	}
	if len(c.buf) == 0 {
		c.off = off
	}
	c.buf = append(c.buf, p...)
	return c.cut(c.maxSz)
}

// addNonZero is add for p that starts at a block of the file. Blocks that are zero end the run.
func (c *chunker) addNonZero(off int64, p []byte, block int) error {
	for from := 0; from < len(p); {
		to := from
		for to < len(p) && !isAllZero(p[to:min(to+block, len(p))]) {
			to = min(to+block, len(p))
		}
		if to > from {
			if err := c.add(off+int64(from), p[from:to]); err != nil {
				return err
			}
		}
		if to < len(p) {
			if err := c.flush(); err != nil {
				return err
			}
			to = min(to+block, len(p))
		}
		from = to
	}
	return nil
}

// flush ends the run.
func (c *chunker) flush() error { return c.cut(1) }

// cut cuts chunks as long as at least want bytes are left.
func (c *chunker) cut(want int) error {
	rest := c.buf
	for len(rest) >= want {
		n := c.maxSz
		// Gear hashing is skipped for areas that are zero.
		empty := len(rest) >= n && isAllZero(rest[:n])
		if !empty {
			n = fastCDCCut(rest, c.minSz, c.avgSz, c.maxSz, c.maskS, c.maskL)
			empty = isAllZero(rest[:n])
		}
		if !empty {
			if err := c.emit(c.off, rest[:n]); err != nil {
				return err
			}
		} else if c.zero != nil {
			c.zero(c.off, int64(n))
		}
		rest = rest[n:]
		c.off += int64(n)
	}
	c.buf = c.buf[:copy(c.buf, rest)]
	return nil
}
