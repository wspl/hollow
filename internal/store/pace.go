package store

import (
	"context"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

const (
	defaultRPS  = 24
	maxRPS      = 4 * defaultRPS
	paceBurst   = 32
	paceReserve = 8 // requests that are left to readers at any time
)

// pacer decides how many requests per second are made. Drive does not say how many it allows, and refuses
// what is too much. So there are more and more as long as requests have to wait here, and fewer when some are
// refused.
type pacer struct {
	lim *rate.Limiter
	max float64

	mu      sync.Mutex
	short   bool    // since the last change, a request had to wait
	refused float64 // the limit when that happened last
	changed time.Time
}

func newPacer(rps float64) *pacer {
	p := &pacer{lim: rate.NewLimiter(rate.Limit(rps), paceBurst), max: rps, changed: time.Now()}
	if rps == defaultRPS { // nobody has chosen it
		p.max = maxRPS
	}
	return p
}

func (p *pacer) wait(ctx context.Context) error {
	if p.lim.Tokens() < 1 {
		p.isShort()
	}
	return p.lim.Wait(ctx)
}

func (p *pacer) isShort() {
	p.mu.Lock()
	p.short = true
	p.mu.Unlock()
}

// busy reports whether requests that nobody waits for should be made later.
func (p *pacer) busy() bool {
	if p.lim.Tokens() >= paceReserve {
		return false
	}
	p.isShort()
	return true
}

func (p *pacer) accepted() {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	if !p.short || now.Sub(p.changed) < time.Second {
		return
	}
	limit := float64(p.lim.Limit())
	if p.refused == 0 || limit*1.25 < p.refused*0.9 {
		limit *= 1.25
	} else {
		limit += 0.5
	}
	p.lim.SetLimit(rate.Limit(min(limit, p.max)))
	p.short, p.changed = false, now
}

// refuse is called when Drive has said that there are too many requests.
func (p *pacer) refuse() {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	if p.refused > 0 && now.Sub(p.changed) < 2*time.Second { // the others were sent before the last change
		return
	}
	p.refused = float64(p.lim.Limit())
	p.lim.SetLimit(max(p.lim.Limit()*0.6, 4))
	p.lim.ReserveN(now, paceBurst) // a short rest
	p.short, p.changed = false, now
}
