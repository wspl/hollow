package store

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

// The requests per second go up until the cloud refuses some, and stay near what it allows.
func TestPacer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const allowed = 60
		p := newPacer(defaultRPS)
		var sent []time.Time
		refused, done := 0, 0
		start := time.Now()
		var after20 int
		for time.Since(start) < 2*time.Minute {
			if err := p.wait(context.Background()); err != nil {
				t.Fatal(err)
			}
			now := time.Now()
			for len(sent) > 0 && now.Sub(sent[0]) >= time.Second {
				sent = sent[1:]
			}
			sent = append(sent, now)
			if len(sent) > allowed+paceBurst {
				refused++
				p.refuse()
				time.Sleep(300 * time.Millisecond) // as doWithRetry does
			} else {
				done++
				p.accepted()
			}
			if after20 == 0 && time.Since(start) > 20*time.Second {
				after20 = done
			}
		}
		t.Logf("%d done (%d in the first 20 s), %d refused, now %.0f per second", done, after20, refused, float64(p.lim.Limit()))
		if after20 < 20*defaultRPS*3/2 {
			t.Errorf("only %d requests in the first 20 s", after20)
		}
		if done < 120*allowed*3/4 {
			t.Errorf("only %d requests in 2 minutes", done)
		}
		if refused > done/50 {
			t.Errorf("%d requests refused, %d done", refused, done)
		}

		// Nobody waits: it stays as it is.
		time.Sleep(time.Minute)
		p.accepted()
		before := p.lim.Limit()
		for range 100 {
			time.Sleep(200 * time.Millisecond)
			_ = p.wait(context.Background())
			p.accepted()
		}
		if p.lim.Limit() != before {
			t.Errorf("the limit went from %v to %v without need", before, p.lim.Limit())
		}
	})
}

// A limit that somebody has chosen is never exceeded.
func TestPacerWithFixedLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newPacer(10)
		for range 600 {
			_ = p.wait(context.Background())
			p.accepted()
		}
		if p.lim.Limit() != 10 {
			t.Errorf("the limit is %v", p.lim.Limit())
		}
		p.refuse()
		if p.lim.Limit() >= 10 {
			t.Errorf("the limit is still %v", p.lim.Limit())
		}
		for range 600 {
			_ = p.wait(context.Background())
			p.accepted()
		}
		if p.lim.Limit() != 10 {
			t.Errorf("the limit is %v and does not recover", p.lim.Limit())
		}
	})
}

// What nobody waits for leaves some requests to those who do.
func TestPacerLeavesRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newPacer(10)
		n := 0
		for ; !p.busy(); n++ {
			_ = p.wait(context.Background())
		}
		start := time.Now()
		for range paceReserve - 1 {
			_ = p.wait(context.Background())
		}
		if n == 0 || time.Since(start) > 0 {
			t.Errorf("after %d background requests, a reader waits %v", n, time.Since(start))
		}
	})
}
