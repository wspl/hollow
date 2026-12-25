package nfsmount

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"time"
)

// This file is ONC RPC over TCP (RFC 5531) and its data format XDR (RFC 4506), as far as NFSv3 needs them.

const (
	transferSize  = 1 << 20 // the most data in one READ or WRITE
	maxRecordSize = transferSize + 64<<10
	maxInFlight   = 256 // calls of one connection
)

// xdrReader takes a message apart. After reading past its end, bad is set and everything reads as zero.
type xdrReader struct {
	b   []byte
	bad bool
}

func (r *xdrReader) fixed(n int) []byte {
	pad := (4 - n%4) % 4
	if n < 0 || n > len(r.b) || n+pad > len(r.b) {
		r.b, r.bad = nil, true
		return nil
	}
	out := r.b[:n:n]
	r.b = r.b[n+pad:]
	return out
}

func (r *xdrReader) u32() uint32 {
	if b := r.fixed(4); b != nil {
		return binary.BigEndian.Uint32(b)
	}
	return 0
}

func (r *xdrReader) u64() uint64 {
	if b := r.fixed(8); b != nil {
		return binary.BigEndian.Uint64(b)
	}
	return 0
}

func (r *xdrReader) bool() bool { return r.u32() != 0 }

func (r *xdrReader) opaque(limit uint32) []byte {
	n := r.u32()
	if n > limit {
		r.b, r.bad = nil, true
		return nil
	}
	return r.fixed(int(n))
}

type xdrWriter struct{ b []byte }

func (w *xdrWriter) u32(v uint32) { w.b = binary.BigEndian.AppendUint32(w.b, v) }
func (w *xdrWriter) u64(v uint64) { w.b = binary.BigEndian.AppendUint64(w.b, v) }

func (w *xdrWriter) bool(v bool) {
	if v {
		w.u32(1)
	} else {
		w.u32(0)
	}
}

func (w *xdrWriter) fixed(b []byte) {
	w.b = append(w.b, b...)
	w.pad(len(b))
}

func (w *xdrWriter) pad(n int) { w.b = append(w.b, "\x00\x00\x00"[:(4-n%4)%4]...) }

func (w *xdrWriter) opaque(b []byte) {
	w.u32(uint32(len(b)))
	w.fixed(b)
}

// caller is the local user a call is made for. The kernel vouches for it: only it knows the file handles.
type caller struct {
	uid    uint32
	groups []uint32
	known  bool
}

func (c caller) inGroup(gid uint32) bool {
	for _, g := range c.groups {
		if g == gid {
			return true
		}
	}
	return false
}

const (
	acceptSuccess      = 0
	acceptProgUnavail  = 1
	acceptProgMismatch = 2
	acceptProcUnavail  = 3
	acceptGarbageArgs  = 4

	authSys = 1
)

type rpcCall struct {
	prog, vers, proc uint32
	from             caller
	args             xdrReader
}

func parseCall(record []byte) (xid uint32, call rpcCall, err error) {
	r := xdrReader{b: record}
	xid = r.u32()
	msgType, rpcVersion := r.u32(), r.u32()
	call.prog, call.vers, call.proc = r.u32(), r.u32(), r.u32()
	flavor, cred := r.u32(), xdrReader{b: r.opaque(400)}
	r.u32() // the verifier
	r.opaque(400)
	if r.bad || msgType != 0 || rpcVersion != 2 {
		return 0, rpcCall{}, errors.New("not an RPC call")
	}
	if flavor == authSys {
		cred.u32() // stamp
		cred.opaque(255)
		uid := cred.u32()
		groups := []uint32{cred.u32()}
		for n := cred.u32(); n > 0 && !cred.bad; n-- {
			groups = append(groups, cred.u32())
		}
		if !cred.bad {
			call.from = caller{uid: uid, groups: groups, known: true}
		}
	}
	call.args = r
	return xid, call, nil
}

var recordBuffers = sync.Pool{New: func() any { b := make([]byte, 0, maxRecordSize); return &b }}

// readRecord reads a message, which may come in several parts, into buf.
func readRecord(r io.Reader, buf []byte) ([]byte, error) {
	for {
		var head [4]byte
		if _, err := io.ReadFull(r, head[:]); err != nil {
			return nil, err
		}
		v := binary.BigEndian.Uint32(head[:])
		n, last := int(v&0x7fffffff), v>>31 != 0
		if len(buf)+n > maxRecordSize {
			return nil, errors.New("RPC message too long")
		}
		start := len(buf)
		buf = append(buf, make([]byte, n)...)
		if _, err := io.ReadFull(r, buf[start:]); err != nil {
			return nil, err
		}
		if last {
			return buf, nil
		}
	}
}

// serveConn answers the calls that arrive on c, many at a time and in any order: one that waits for the
// cloud must not hold up the others.
func serveConn(c net.Conn, handle func(call *rpcCall, w *xdrWriter) (acceptStat uint32)) {
	var sending sync.Mutex
	var calls sync.WaitGroup
	defer calls.Wait()
	defer c.Close()
	slots := make(chan struct{}, maxInFlight)
	in := bufio.NewReaderSize(c, 256<<10)
	for {
		buf := recordBuffers.Get().(*[]byte)
		record, err := readRecord(in, (*buf)[:0])
		if err != nil {
			return
		}
		xid, call, err := parseCall(record)
		if err != nil {
			return
		}
		slots <- struct{}{}
		calls.Add(1)
		go func() {
			defer calls.Done()
			w := &xdrWriter{b: make([]byte, 0, 512)}
			head := func(stat uint32) {
				w.b = w.b[:0]
				w.u32(0) // length of the record
				w.u32(xid)
				w.u32(1) // reply
				w.u32(0) // accepted
				w.u32(0) // no verifier
				w.u32(0)
				w.u32(stat)
			}
			head(acceptSuccess)
			switch stat := handle(&call, w); stat {
			case acceptSuccess:
			case acceptProgMismatch:
				head(stat)
				w.u32(3) // lowest and highest version
				w.u32(3)
			default:
				head(stat)
			}
			*buf = record[:0]
			recordBuffers.Put(buf)
			binary.BigEndian.PutUint32(w.b, 1<<31|uint32(len(w.b)-4))
			sending.Lock()
			_ = c.SetWriteDeadline(time.Now().Add(time.Minute))
			if _, err := c.Write(w.b); err != nil {
				_ = c.Close()
			}
			sending.Unlock()
			<-slots
		}()
	}
}
