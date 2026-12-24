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
// It reads r from start to end. Only an *os.File can have holes that are skipped.
func streamFileChunks(
	ctx context.Context,
	r io.ReaderAt,
	fileSize int64,
	cfgChunkSize int64,
	onChunk func(fileOff int64, chunk []byte) error,
) error {
	if fileSize <= 0 {
		return nil
	}
	minSz, avgSz, maxSz, maskS, maskL := cdcParams(cfgChunkSize)

	if fileSize <= int64(maxSz) {
		buf := make([]byte, fileSize)
		n, err := r.ReadAt(buf, 0)
		if err != nil && err != io.EOF {
			return err
		}
		if int64(n) != fileSize {
			return errFileChangedMidRead
		}
		if fileSize >= int64(minSz) && isAllZero(buf) {
			return nil
		}
		return onChunk(0, buf)
	}

	spans := []dataSpan{{Offset: 0, Length: fileSize}}
	if f, ok := r.(*os.File); ok {
		spans = findDataSpans(f, fileSize)
	}
	if len(spans) == 0 {
		return nil
	}

	const ioBufSize = 1 << 20 // 1 MiB sliding read window (4x maxSz)
	buf := make([]byte, ioBufSize)

	for _, sp := range spans {
		if err := ctx.Err(); err != nil {
			return err
		}
		spanEnd := sp.Offset + sp.Length
		readPos := sp.Offset
		bufOff := sp.Offset
		buffered := 0

		for readPos < spanEnd || buffered > 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
			for buffered < maxSz && readPos < spanEnd {
				toRead := min(int64(len(buf)-buffered), spanEnd-readPos)
				n, rerr := r.ReadAt(buf[buffered:buffered+int(toRead)], readPos)
				if n > 0 {
					buffered += n
					readPos += int64(n)
				}
				if rerr == io.EOF {
					if readPos < spanEnd {
						return errFileChangedMidRead
					}
					break
				}
				if rerr != nil {
					return rerr
				}
			}
			if buffered == 0 {
				break
			}

			// Fast dense-zero skip: bypass Gear hashing completely on zero-filled regions
			// (e.g. APFS/NTFS zero extents or freshly zeroed disk-image blocks).
			if buffered >= maxSz && isAllZero(buf[:maxSz]) {
				copy(buf, buf[maxSz:buffered])
				buffered -= maxSz
				bufOff += int64(maxSz)
				continue
			}

			var cut int
			if readPos >= spanEnd && buffered <= minSz {
				cut = buffered
			} else {
				cut = fastCDCCut(buf[:buffered], minSz, avgSz, maxSz, maskS, maskL)
			}
			chunk := buf[:cut]
			if !isAllZero(chunk) {
				if err := onChunk(bufOff, chunk); err != nil {
					return err
				}
			}
			copy(buf, buf[cut:buffered])
			buffered -= cut
			bufOff += int64(cut)
		}
	}
	return nil
}
