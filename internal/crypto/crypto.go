package crypto

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"

	"github.com/klauspost/compress/zstd"
	"github.com/zeebo/blake3"
	"golang.org/x/crypto/argon2"
	"golang.org/x/crypto/chacha20poly1305"
)

// CompressionMode controls small-blob compression before AEAD encryption.
type CompressionMode string

const (
	CompressionFast    CompressionMode = "fast"    // zstd SpeedFastest (~440 MiB/s single-core, ~3.1x on code)
	CompressionDefault CompressionMode = "default" // zstd SpeedDefault (~335 MiB/s single-core, ~3.3x on code)
	CompressionOff     CompressionMode = "off"     // disable compression completely

	// FramePlainSize is the plaintext frame size for random-access framed blobs (64 KiB).
	FramePlainSize = 64 * 1024
	// FrameCipherSize is the ciphertext size of a full 64 KiB frame (plaintext + 16B Poly1305 tag).
	FrameCipherSize = FramePlainSize + chacha20poly1305.Overhead

	FlagFramedRaw  uint8 = 0
	FlagSingleZstd uint8 = 1
)

func ParseCompressionMode(s string) (CompressionMode, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "fast", "fastest":
		return CompressionFast, nil
	case "default", "balanced":
		return CompressionDefault, nil
	case "off", "none", "disabled":
		return CompressionOff, nil
	default:
		return "", fmt.Errorf("unknown compression mode %q (want fast|default|off)", s)
	}
}

var (
	// Bounded concurrency + 1 MiB window (we only compress blobs <= 4 MiB) keeps daemon RSS low.
	zstdEncFast, _ = zstd.NewWriter(nil,
		zstd.WithEncoderLevel(zstd.SpeedFastest),
		zstd.WithEncoderConcurrency(2),
		zstd.WithWindowSize(1<<20),
	)
	zstdEncDefault, _ = zstd.NewWriter(nil,
		zstd.WithEncoderLevel(zstd.SpeedDefault),
		zstd.WithEncoderConcurrency(2),
		zstd.WithWindowSize(1<<20),
	)
	zstdDec, _ = zstd.NewReader(nil,
		zstd.WithDecoderConcurrency(2),
		zstd.WithDecoderMaxWindow(8<<20),
	)
)

// incompressibleExts skips zstd attempts on already-compressed media/archives.
var incompressibleExts = map[string]bool{
	".jpg": true, ".jpeg": true, ".png": true, ".webp": true, ".avif": true, ".heic": true,
	".gif": true, ".mp4": true, ".mov": true, ".mkv": true, ".webm": true, ".avi": true,
	".mp3": true, ".aac": true, ".m4a": true, ".opus": true, ".flac": true, ".ogg": true,
	".zip": true, ".gz": true, ".bz2": true, ".xz": true, ".zst": true, ".7z": true, ".rar": true,
	".pdf": true, ".dmg": true, ".pkg": true,
}

// ShouldTryCompress returns true if trying Zstd compression is worthwhile for this file/size.
func ShouldTryCompress(filename string, rawLen int) bool {
	if rawLen < 256 || rawLen > 4*1024*1024 {
		return false
	}
	ext := strings.ToLower(filepath.Ext(filename))
	return !incompressibleExts[ext]
}

// DeriveKey derives a 32-byte master key from a passphrase and 32-byte salt using Argon2id.
func DeriveKey(passphrase string, salt []byte) [32]byte {
	k := argon2.IDKey([]byte(passphrase), salt, 2, 64*1024, 4, 32)
	var out [32]byte
	copy(out[:], k)
	return out
}

// RandomBytes fills a new byte slice of size n with cryptographically secure random bytes.
func RandomBytes(n int) ([]byte, error) {
	b := make([]byte, n)
	_, err := rand.Read(b)
	return b, err
}

// HashBytes returns the BLAKE3-256 digest of data.
func HashBytes(data []byte) [32]byte {
	return blake3.Sum256(data)
}

// HashHex encodes a 32-byte digest as lowercase hex.
func HashHex(h [32]byte) string {
	return hex.EncodeToString(h[:])
}

// ParseHashHex decodes a 64-char hex digest into [32]byte.
func ParseHashHex(s string) ([32]byte, error) {
	var h [32]byte
	b, err := hex.DecodeString(s)
	if err != nil {
		return h, err
	}
	if len(b) != 32 {
		return h, fmt.Errorf("invalid hash length %d", len(b))
	}
	copy(h[:], b)
	return h, nil
}

func deriveBlobKey(masterKey [32]byte, blobHash [32]byte) []byte {
	h, err := blake3.NewKeyed(masterKey[:])
	if err != nil {
		panic(err)
	}
	_, _ = h.Write(blobHash[:])
	return h.Sum(nil)
}

func frameNonceAndAAD(blobHash [32]byte, frameIdx uint64) (nonce [chacha20poly1305.NonceSizeX]byte, aad [40]byte) {
	copy(nonce[0:16], blobHash[0:16])
	binary.LittleEndian.PutUint64(nonce[16:24], frameIdx)
	copy(aad[0:32], blobHash[:])
	binary.LittleEndian.PutUint64(aad[32:40], frameIdx)
	return
}

// FramedCipherLen returns the exact ciphertext byte length for a rawLen framed blob.
func FramedCipherLen(rawLen int64) int64 {
	if rawLen <= 0 {
		return 0
	}
	frames := (rawLen + FramePlainSize - 1) / FramePlainSize
	return rawLen + frames*chacha20poly1305.Overhead
}

// FrameCipherRange returns the byte offset and length within a framed blob's ciphertext
// for plaintext byte range [plainOff, plainOff+plainLen), along with the starting frame index
// and starting plaintext offset of that frame.
func FrameCipherRange(rawLen, plainOff, plainLen int64) (startFrame uint64, framePlainStart int64, cipherOff int64, cipherLen int64, err error) {
	if plainOff < 0 || plainLen <= 0 || plainOff >= rawLen {
		return 0, 0, 0, 0, errors.New("range out of bounds")
	}
	end := plainOff + plainLen
	if end > rawLen {
		end = rawLen
	}
	sf := plainOff / FramePlainSize
	ef := (end - 1) / FramePlainSize
	startFrame = uint64(sf)
	framePlainStart = sf * FramePlainSize
	cipherOff = sf * FrameCipherSize
	numFrames := ef - sf + 1
	endPlain := (ef + 1) * FramePlainSize
	if endPlain > rawLen {
		endPlain = rawLen
	}
	totalPlain := endPlain - framePlainStart
	cipherLen = totalPlain + numFrames*chacha20poly1305.Overhead
	return startFrame, framePlainStart, cipherOff, cipherLen, nil
}

// EncryptBlob encrypts raw blob bytes using the default fast Zstd mode when tryCompress is true.
func EncryptBlob(masterKey [32]byte, blobHash [32]byte, raw []byte, tryCompress bool) (enc []byte, flags uint8, err error) {
	mode := CompressionFast
	if !tryCompress {
		mode = CompressionOff
	}
	return EncryptBlobWithMode(masterKey, blobHash, raw, mode)
}

// EncryptBlobWithMode encrypts raw blob bytes. When mode != CompressionOff and Zstd shrinks
// the payload by at least 5%, FlagSingleZstd is used; otherwise FlagFramedRaw is used.
func EncryptBlobWithMode(masterKey [32]byte, blobHash [32]byte, raw []byte, mode CompressionMode) (enc []byte, flags uint8, err error) {
	blobKey := deriveBlobKey(masterKey, blobHash)
	aead, err := chacha20poly1305.NewX(blobKey)
	if err != nil {
		return nil, 0, err
	}

	if mode != CompressionOff && len(raw) >= 256 {
		encoder := zstdEncFast
		if mode == CompressionDefault {
			encoder = zstdEncDefault
		}
		comp := encoder.EncodeAll(raw, nil)
		if len(comp)+chacha20poly1305.NonceSizeX+chacha20poly1305.Overhead < len(raw)*95/100 {
			nonce := make([]byte, chacha20poly1305.NonceSizeX)
			if _, err := rand.Read(nonce); err != nil {
				return nil, 0, err
			}
			var aad [33]byte
			copy(aad[0:32], blobHash[:])
			aad[32] = FlagSingleZstd
			out := make([]byte, len(nonce), len(nonce)+len(comp)+chacha20poly1305.Overhead)
			copy(out, nonce)
			out = aead.Seal(out, nonce, comp, aad[:])
			return out, FlagSingleZstd, nil
		}
	}

	// FlagFramedRaw: 64 KiB independent AEAD frames.
	if len(raw) == 0 {
		return nil, FlagFramedRaw, nil
	}
	numFrames := (len(raw) + FramePlainSize - 1) / FramePlainSize
	out := make([]byte, 0, len(raw)+numFrames*chacha20poly1305.Overhead)
	for i := 0; i < numFrames; i++ {
		s := i * FramePlainSize
		e := s + FramePlainSize
		if e > len(raw) {
			e = len(raw)
		}
		nonce, aad := frameNonceAndAAD(blobHash, uint64(i))
		out = aead.Seal(out, nonce[:], raw[s:e], aad[:])
	}
	return out, FlagFramedRaw, nil
}

// DecryptBlob decrypts a full blob encrypted by EncryptBlob.
func DecryptBlob(masterKey [32]byte, blobHash [32]byte, enc []byte, rawLen int64, flags uint8) ([]byte, error) {
	if rawLen == 0 {
		return nil, nil
	}
	blobKey := deriveBlobKey(masterKey, blobHash)
	aead, err := chacha20poly1305.NewX(blobKey)
	if err != nil {
		return nil, err
	}

	if flags == FlagSingleZstd {
		if len(enc) < chacha20poly1305.NonceSizeX+chacha20poly1305.Overhead {
			return nil, errors.New("ciphertext too short")
		}
		nonce := enc[:chacha20poly1305.NonceSizeX]
		var aad [33]byte
		copy(aad[0:32], blobHash[:])
		aad[32] = FlagSingleZstd
		comp, err := aead.Open(nil, nonce, enc[chacha20poly1305.NonceSizeX:], aad[:])
		if err != nil {
			return nil, fmt.Errorf("decrypt zstd blob: %w", err)
		}
		raw, err := zstdDec.DecodeAll(comp, make([]byte, 0, rawLen))
		if err != nil {
			return nil, fmt.Errorf("decompress zstd blob: %w", err)
		}
		if int64(len(raw)) != rawLen {
			return nil, fmt.Errorf("decompressed size %d != expected %d", len(raw), rawLen)
		}
		return raw, nil
	}

	if flags != FlagFramedRaw {
		return nil, fmt.Errorf("unknown blob flags %d", flags)
	}
	return DecryptFrames(masterKey, blobHash, 0, enc)
}

// DecryptFrames decrypts one or more consecutive 64 KiB frames starting at startFrame.
func DecryptFrames(masterKey [32]byte, blobHash [32]byte, startFrame uint64, enc []byte) ([]byte, error) {
	blobKey := deriveBlobKey(masterKey, blobHash)
	aead, err := chacha20poly1305.NewX(blobKey)
	if err != nil {
		return nil, err
	}
	out := make([]byte, 0, len(enc))
	idx := startFrame
	for pos := 0; pos < len(enc); {
		rem := len(enc) - pos
		clen := FrameCipherSize
		if rem < clen {
			clen = rem
		}
		if clen < chacha20poly1305.Overhead {
			return nil, fmt.Errorf("truncated frame %d (%d bytes)", idx, clen)
		}
		nonce, aad := frameNonceAndAAD(blobHash, idx)
		plain, err := aead.Open(out[len(out):len(out)], nonce[:], enc[pos:pos+clen], aad[:])
		if err != nil {
			return nil, fmt.Errorf("decrypt frame %d: %w", idx, err)
		}
		out = append(out, plain...)
		pos += clen
		idx++
	}
	return out, nil
}

var snapshotAAD = []byte("hollow-meta-snapshot-v1")

// EncryptEnvelope Zstd-compresses and XChaCha20-Poly1305 encrypts an arbitrary metadata payload
// bound to a domain-separated authenticated associated data (AAD) tag.
func EncryptEnvelope(masterKey [32]byte, aad []byte, raw []byte) ([]byte, error) {
	aead, err := chacha20poly1305.NewX(masterKey[:])
	if err != nil {
		return nil, err
	}
	comp := zstdEncFast.EncodeAll(raw, nil)
	nonce := make([]byte, chacha20poly1305.NonceSizeX)
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	out := make([]byte, len(nonce), len(nonce)+len(comp)+chacha20poly1305.Overhead)
	copy(out, nonce)
	return aead.Seal(out, nonce, comp, aad), nil
}

// EncryptEnvelopeFrom is EncryptEnvelope for a large payload, which write produces piece by piece. size is
// how large the result will be, as far as that is known.
func EncryptEnvelopeFrom(masterKey [32]byte, aad []byte, size int, write func(io.Writer) error) ([]byte, error) {
	aead, err := chacha20poly1305.NewX(masterKey[:])
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, chacha20poly1305.NonceSizeX)
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	buf.Grow(size + size/16 + 1<<10)
	buf.Write(nonce)
	if err := CompressTo(&buf, write); err != nil {
		return nil, err
	}
	buf.Grow(chacha20poly1305.Overhead)
	out := buf.Bytes()
	return aead.Seal(out[:len(nonce)], nonce, out[len(nonce):], aad), nil // in place
}

// OpenEnvelope is DecryptEnvelope for a large payload, which is decompressed while it is read.
func OpenEnvelope(masterKey [32]byte, aad []byte, enc []byte) (io.ReadCloser, error) {
	if len(enc) < chacha20poly1305.NonceSizeX+chacha20poly1305.Overhead {
		return nil, errors.New("envelope ciphertext too short")
	}
	aead, err := chacha20poly1305.NewX(masterKey[:])
	if err != nil {
		return nil, err
	}
	comp, err := aead.Open(nil, enc[:chacha20poly1305.NonceSizeX], enc[chacha20poly1305.NonceSizeX:], aad)
	if err != nil {
		return nil, fmt.Errorf("decrypt envelope: %w", err)
	}
	return Decompress(bytes.NewReader(comp))
}

// CompressTo writes what write produces to w, compressed with Zstd as fast as possible.
func CompressTo(w io.Writer, write func(io.Writer) error) error {
	z, err := zstd.NewWriter(w, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1))
	if err != nil {
		return err
	}
	return errors.Join(write(z), z.Close())
}

// Decompress returns what CompressTo was given.
func Decompress(r io.Reader) (io.ReadCloser, error) {
	z, err := zstd.NewReader(r, zstd.WithDecoderConcurrency(1))
	if err != nil {
		return nil, err
	}
	return z.IOReadCloser(), nil
}

// DecryptEnvelope decrypts and Zstd-decompresses a payload produced by EncryptEnvelope.
func DecryptEnvelope(masterKey [32]byte, aad []byte, enc []byte) ([]byte, error) {
	if len(enc) < chacha20poly1305.NonceSizeX+chacha20poly1305.Overhead {
		return nil, errors.New("envelope ciphertext too short")
	}
	aead, err := chacha20poly1305.NewX(masterKey[:])
	if err != nil {
		return nil, err
	}
	nonce := enc[:chacha20poly1305.NonceSizeX]
	comp, err := aead.Open(nil, nonce, enc[chacha20poly1305.NonceSizeX:], aad)
	if err != nil {
		return nil, fmt.Errorf("decrypt envelope: %w", err)
	}
	return zstdDec.DecodeAll(comp, nil)
}

// EncryptSnapshot Zstd-compresses and XChaCha20-Poly1305 encrypts a SQLite metadata snapshot.
func EncryptSnapshot(masterKey [32]byte, raw []byte) ([]byte, error) {
	return EncryptEnvelope(masterKey, snapshotAAD, raw)
}

// DecryptSnapshot decrypts and Zstd-decompresses a metadata snapshot produced by EncryptSnapshot
// or EncryptSnapshotStream (HLWS2).
func DecryptSnapshot(masterKey [32]byte, enc []byte) ([]byte, error) {
	return decryptSnapshotAny(masterKey, enc)
}
