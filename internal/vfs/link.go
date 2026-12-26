package vfs

import (
	"context"
	"sync"
	"time"
)

// What a request costs depends on how far away the cloud is and how fast a connection is. Both are
// measured: small downloads tell the round trip, large ones the speed.

const (
	linkLarge   = 1 << 20 // the time of a download from that size on tells the speed, others the round trip
	linkSpeed   = 25e6    // bytes per second, until there is a measurement
	minPartSize = 4 << 20
	maxParts    = 8
)

// roundTrip is about how long a read waits for a small file.
func (f *FS) roundTrip() time.Duration {
	rtt := time.Duration(f.rttEWMANS.Load())
	if rtt < 0 {
		rtt = 500 * time.Millisecond
	}
	return min(max(rtt, 20*time.Millisecond), 2*time.Second)
}

// connSpeed is about how many bytes per second a connection gets.
func (f *FS) connSpeed() float64 {
	if s := f.speedEWMA.Load(); s > 0 {
		return min(max(float64(s), 500e3), 200e6)
	}
	return linkSpeed
}

// Link is what is known about the way to the cloud.
type Link struct {
	RoundTripMS       int64   `json:"round_trip_ms"`                 // 0: not known yet
	BytesPerSecond    int64   `json:"bytes_per_second"`              // of a connection; 0: not known yet
	RequestsPerSecond float64 `json:"requests_per_second,omitempty"` // that are allowed at the moment
}

func (f *FS) LinkInfo() Link {
	l := Link{RoundTripMS: max(f.rttEWMANS.Load(), 0) / 1e6, BytesPerSecond: f.speedEWMA.Load()}
	if b, ok := f.backend.(interface{ RequestsPerSecond() float64 }); ok {
		l.RequestsPerSecond = b.RequestsPerSecond()
	}
	return l
}

// recordGet learns from a download.
func (f *FS) recordGet(d time.Duration, size int64) {
	rtt := time.Duration(f.rttEWMANS.Load())
	if size < linkLarge || rtt < 0 {
		f.recordBackendRTT(d)
		return
	}
	transfer := max(d-rtt, d/10) // that round trip can have been a short one
	s := int64(float64(size) / max(transfer.Seconds(), 1e-6))
	for {
		old := f.speedEWMA.Load()
		next := s
		if old > 0 {
			next = (old*3 + s) / 4
		}
		if f.speedEWMA.CompareAndSwap(old, next) {
			return
		}
	}
}

// getRange downloads a range of a pack. If that takes much longer than a round trip, several connections
// share the work.
func (f *FS) getRange(ctx context.Context, remoteID string, off, size int64) ([]byte, error) {
	get := func(ctx context.Context, off, size int64) ([]byte, error) {
		begin := time.Now()
		data, err := f.backend.GetRange(ctx, remoteID, off, size)
		if err == nil {
			f.recordGet(time.Since(begin), size)
		}
		return data, err
	}
	part := max(int64(f.connSpeed()*f.roundTrip().Seconds()/2), minPartSize)
	parts := min(size/part, maxParts)
	if parts < 2 || !f.isHighRTT() {
		return get(ctx, off, size)
	}
	part = (size + parts - 1) / parts
	out := make([]byte, size)
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var wg sync.WaitGroup
	for at := int64(0); at < size; at += part {
		wg.Add(1)
		go func() {
			defer wg.Done()
			n := min(part, size-at)
			data, err := get(ctx, off+at, n)
			if err != nil {
				cancel(err)
				return
			}
			copy(out[at:at+n], data)
		}()
	}
	wg.Wait()
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	return out, nil
}
