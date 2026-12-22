package controller

import (
	"math"
	"time"

	"github.com/dbphx/my-wr/internal/store"
)

// Pacer decides how many numbers to call so slots stay filled although some
// people never show up. It only shapes demand; Postgres enforces the limit.
type Pacer struct {
	window time.Duration
	ratio  float64 // share of called numbers expected to claim
	calls  []call
	review time.Time
}

type call struct {
	at time.Time
	n  int
}

func NewPacer(window time.Duration) *Pacer { return &Pacer{window: window, ratio: 1} }

// Next returns how many numbers to call now. claims counts claims made within
// the last window, rate caps the result.
func (p *Pacer) Next(now time.Time, free, claims, rate int) int {
	called := 0
	for _, c := range p.calls {
		called += c.n
	}
	if p.review.IsZero() {
		p.review = now
	}
	if now.Sub(p.review) >= p.window {
		p.review = now
		// Without free slots a missing claim says nothing about no-shows.
		if called > 0 && (free > 0 || claims > 0) {
			if claims == 0 {
				p.ratio /= 2
			} else {
				p.ratio = (p.ratio + min(1, float64(claims)/float64(called))) / 2
			}
			p.ratio = max(p.ratio, 1/(float64(rate)*max(1, p.window.Seconds())))
		}
	}
	for len(p.calls) > 0 && now.Sub(p.calls[0].at) >= p.window {
		called -= p.calls[0].n
		p.calls = p.calls[1:]
	}
	expected := max(0, called-claims)
	return min(rate, max(0, int(math.Ceil(float64(free)/p.ratio))-expected))
}

// Called records numbers actually called.
func (p *Pacer) Called(now time.Time, n int) {
	if n > 0 {
		p.calls = append(p.calls, call{at: now, n: n})
	}
}

// Advance moves serving forward by up to n issued numbers. Gaps are crossed in
// one step, which also calls anyone who does hold a number inside. It returns
// the new serving number and how many of n were used.
func Advance(serving int64, n int, issued int64, gaps []store.Gap) (int64, int) {
	left := int64(n)
	for left > 0 && serving < issued {
		stop := issued
		jumped := false
		for _, g := range gaps {
			if g.From <= serving && serving < g.To {
				serving, jumped = min(g.To, issued), true
				break
			}
			if g.From > serving {
				stop = min(stop, g.From)
			}
		}
		if jumped {
			continue
		}
		step := min(left, stop-serving)
		serving += step
		left -= step
	}
	return serving, n - int(left)
}
