package vfs

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/time/rate"

	"github.com/wspl/hollow/internal/store"
)

// farCloud is a cloud that is far away: every request waits for the round trip, each connection has its
// speed, and all of them share the line and the number of requests per second.
type farCloud struct {
	store.Backend
	rtt      time.Duration
	conn     float64       // bytes/s
	line     *rate.Limiter // bytes
	requests *rate.Limiter // nil: as many as anybody wants

	gets   atomic.Int64
	bytes  atomic.Int64
	mu     sync.Mutex
	open   int
	widest int
}

func newFarCloud(b store.Backend, rtt time.Duration, conn, line float64) *farCloud {
	return &farCloud{Backend: b, rtt: rtt, conn: conn, line: rate.NewLimiter(rate.Limit(line), 1<<20)}
}

func (c *farCloud) RequestsPerSecond() float64 {
	if c.requests == nil {
		return 1e6
	}
	return float64(c.requests.Limit())
}

func (c *farCloud) GetRange(ctx context.Context, id string, off, n int64) ([]byte, error) {
	if c.requests != nil {
		if err := c.requests.Wait(ctx); err != nil {
			return nil, err
		}
	}
	c.gets.Add(1)
	c.mu.Lock()
	c.open++
	c.widest = max(c.widest, c.open)
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		c.open--
		c.mu.Unlock()
	}()
	data, err := c.Backend.GetRange(ctx, id, off, n)
	if err != nil {
		return nil, err
	}
	c.bytes.Add(int64(len(data)))
	ready := time.Now().Add(c.rtt)
	const step = 256 << 10
	for left := len(data); left > 0; left -= step {
		part := min(left, step)
		ready = ready.Add(time.Duration(float64(part) / c.conn * 1e9))
		if err := c.line.WaitN(ctx, part); err != nil {
			return nil, err
		}
	}
	select {
	case <-time.After(time.Until(ready)):
		return data, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
