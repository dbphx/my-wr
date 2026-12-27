// Package controller calls numbers, reserves ranges and recovers Redis.
package controller

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/dbphx/my-wr/internal/metrics"
	"github.com/dbphx/my-wr/internal/queue"
	"github.com/dbphx/my-wr/internal/store"
)

const (
	leaderKey   = 7201002
	interval    = time.Second
	tickTimeout = 3 * time.Second
	statsEvery  = 15 * time.Second
	parallel    = 16
)

type Config struct {
	Block  int64         // numbers reserved at a time
	Window time.Duration // how long a called person is expected to take to claim
}

type Controller struct {
	store *store.Store
	queue *queue.Queue
	cfg   Config

	mu     sync.Mutex
	pacers map[string]*Pacer
	stats  time.Time
	ticks  int
}

func New(s *store.Store, q *queue.Queue, cfg Config) *Controller {
	return &Controller{store: s, queue: q, cfg: cfg, pacers: map[string]*Pacer{}}
}

// Run competes for leadership and ticks while leading, until ctx ends. Two
// leaders overlapping briefly is safe: every write is guarded by the epoch.
func (c *Controller) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		if err := c.lead(ctx); err != nil && ctx.Err() == nil {
			slog.Error("controller", "err", err)
		}
		sleep(ctx, interval)
	}
	return nil
}

func (c *Controller) lead(ctx context.Context) error {
	tctx, cancel := context.WithTimeout(ctx, tickTimeout)
	defer cancel()
	leader, err := c.store.TryLead(tctx, leaderKey)
	if err != nil || leader == nil {
		return err
	}
	slog.Info("leading")
	metrics.Leader.Set(1)
	defer func() {
		metrics.Leader.Set(0)
		rctx, cancel := context.WithTimeout(context.Background(), tickTimeout)
		defer cancel()
		leader.Resign(rctx)
	}()
	for {
		// Waiting a full second after the last call, by this leader or the one
		// before, keeps the shared rate within any second. A ticker would catch up
		// after a slow tick and call twice in a row.
		sleep(ctx, interval)
		if ctx.Err() != nil {
			return nil
		}
		cctx, cancel := context.WithTimeout(ctx, tickTimeout)
		err := leader.Check(cctx)
		cancel()
		if err != nil {
			return err
		}
		if err := c.Tick(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("tick", "err", err)
		}
	}
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

// Tick handles every active event once.
func (c *Controller) Tick(ctx context.Context) error {
	lctx, cancel := context.WithTimeout(ctx, tickTimeout)
	defer cancel()
	events, err := c.store.ActiveEvents(lctx)
	if err != nil {
		return err
	}
	limits, err := c.store.Limits(lctx)
	if err != nil {
		return err
	}
	c.forgetInactive(events)
	withStats := time.Since(c.stats) >= statsEvery
	if withStats {
		c.stats = time.Now()
	}
	failed := func(e store.Event, err error) {
		if err != nil {
			metrics.TickErrors.WithLabelValues(e.ID).Inc()
			slog.Warn("event tick", "event", e.ID, "err", err)
		}
	}
	plans := make([]plan, len(events))
	var g errgroup.Group
	g.SetLimit(parallel)
	if limits.MaxRate > 0 {
		// The rate can only be shared once it is known what every event wants.
		for i, e := range events {
			g.Go(func() error {
				tctx, cancel := context.WithTimeout(ctx, tickTimeout)
				defer cancel()
				var err error
				plans[i], err = c.plan(tctx, e)
				failed(e, err)
				return nil
			})
		}
		g.Wait()
		want := make([]int, len(plans))
		for i, p := range plans {
			want[i] = p.n
		}
		c.ticks++
		for i, n := range share(want, limits.MaxRate, c.ticks) {
			plans[i].n = n
		}
	}
	for i, e := range events {
		g.Go(func() error {
			tctx, cancel := context.WithTimeout(ctx, tickTimeout)
			defer cancel()
			if limits.MaxRate > 0 {
				if plans[i].ok {
					failed(e, c.call(tctx, plans[i]))
				}
			} else {
				failed(e, c.tickEvent(tctx, e))
			}
			if withStats {
				if counts, err := c.store.SlotCounts(tctx, e.ID); err == nil {
					for state, n := range counts {
						metrics.Slots.WithLabelValues(e.ID, state).Set(float64(n))
					}
				}
			}
			return nil // one failing event must not stop the others
		})
	}
	return g.Wait()
}

func (c *Controller) forgetInactive(events []store.Event) {
	active := make(map[string]bool, len(events))
	for _, e := range events {
		active[e.ID] = true
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for id := range c.pacers {
		if !active[id] {
			delete(c.pacers, id)
		}
	}
}

func (c *Controller) pacer(id string) *Pacer {
	c.mu.Lock()
	defer c.mu.Unlock()
	p := c.pacers[id]
	if p == nil {
		p = NewPacer(c.cfg.Window)
		c.pacers[id] = p
	}
	return p
}

// plan is what one event is about to call.
type plan struct {
	event store.Event
	n     int  // people to call
	ok    bool // false when Postgres could not be asked; nothing is called then
}

func (c *Controller) tickEvent(ctx context.Context, e store.Event) error {
	p, err := c.plan(ctx, e)
	if p.ok {
		err = errors.Join(err, c.call(ctx, p))
	}
	return err
}

// share divides budget as evenly as the wishes allow. The odd ones left over
// start at a different event every time.
func share(want []int, budget, first int) []int {
	out := make([]int, len(want))
	for budget > 0 {
		hungry := 0
		for i := range want {
			if out[i] < want[i] {
				hungry++
			}
		}
		if hungry == 0 {
			break
		}
		each := max(1, budget/hungry)
		for k := range want {
			i := (first + k) % len(want)
			n := min(each, want[i]-out[i], budget)
			out[i] += n
			budget -= n
		}
	}
	return out
}

// redisCtx bounds one step on Redis so that a dead server leaves time to call
// numbers. Postgres work is not counted: a slow commit must not use up the time
// for installing the range it just reserved.
func redisCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, tickTimeout/3)
}

// syncRedis makes sure Redis owns a range with room and returns the event with
// the latest issued number.
func (c *Controller) syncRedis(ctx context.Context, e store.Event) (store.Event, error) {
	mctx, cancel := redisCtx(ctx)
	defer cancel()
	m, err := c.queue.Meta(mctx, e.ID)
	if err != nil {
		return e, err
	}
	if !m.Valid || m.Epoch != e.Epoch {
		ep, err := c.store.BeginEpoch(ctx, e.ID, m.Seq, c.cfg.Block)
		if err != nil {
			return e, err
		}
		slog.Info("installing range", "event", e.ID, "epoch", ep.Epoch, "base", ep.Base, "ceiling", ep.Ceiling)
		// Reload first so calling continues under the new epoch if Redis fails.
		fresh, err := c.store.GetEvent(ctx, e.ID)
		if err != nil {
			return e, err
		}
		e = fresh
		// On failure the next tick reserves another range; never retry this one.
		ictx, cancel := redisCtx(ctx)
		defer cancel()
		if err := c.queue.Install(ictx, e.ID, ep.Epoch, ep.Base, ep.Ceiling); err != nil {
			return e, err
		}
		metrics.Recoveries.WithLabelValues(e.ID).Inc()
		return e, c.queue.Touch(ictx, e.ID)
	}
	e.Issued = max(e.Issued, m.Seq)
	if e.Ceiling-m.Seq < c.cfg.Block/2 {
		ceiling, err := c.store.ExtendCeiling(ctx, e.ID, e.Epoch, e.Ceiling, c.cfg.Block)
		if err != nil {
			return e, err
		}
		e.Ceiling = ceiling
	}
	xctx, cancel := redisCtx(ctx)
	defer cancel()
	if m.Ceiling < e.Ceiling {
		if err := c.queue.Extend(xctx, e.ID, e.Epoch, e.Ceiling); err != nil {
			return e, err
		}
	}
	metrics.Headroom.WithLabelValues(e.ID).Set(float64(e.Ceiling - m.Seq))
	return e, c.queue.Touch(xctx, e.ID)
}

// plan brings Redis up to date and works out how many people to call.
func (c *Controller) plan(ctx context.Context, e store.Event) (plan, error) {
	// Numbers already issued are still called when Redis is unavailable.
	e, redisErr := c.syncRedis(ctx, e)
	if e.State == store.StateOpen && e.Draw && e.DrawSeed == "" {
		// Only Redis knows everyone who joined, so the opening waits for it.
		if redisErr != nil {
			return plan{event: e}, redisErr
		}
		drawn, err := c.store.DrawNow(ctx, e.ID, e.Epoch, e.Issued)
		if err != nil {
			return plan{event: e}, err
		}
		slog.Info("drawn", "event", e.ID, "to", drawn.DrawTo, "seed", drawn.DrawSeed)
		e = drawn
	}
	p := plan{event: e, ok: true}
	if e.State == store.StateOpen {
		// More supply than this cannot change the result.
		limit := e.Rate * (int(c.cfg.Window/time.Second) + 1)
		free, claims, err := c.store.Supply(ctx, e.ID, limit, c.cfg.Window)
		if err != nil {
			return plan{event: e}, errors.Join(redisErr, err)
		}
		_, p.n = Advance(e.Serving, c.pacer(e.ID).Next(time.Now(), free, claims, e.Rate), e.Issued, e.Gaps)
	}
	return p, redisErr
}

// call moves serving forward by the planned number of people.
func (c *Controller) call(ctx context.Context, p plan) error {
	e := p.event
	serving, used := Advance(e.Serving, p.n, e.Issued, e.Gaps)
	c.pacer(e.ID).Called(time.Now(), used)
	metrics.Serving.WithLabelValues(e.ID).Set(float64(serving))
	waiting := e.Issued - serving
	for _, g := range e.Gaps {
		waiting -= max(0, g.To-max(g.From, serving))
	}
	metrics.Waiting.WithLabelValues(e.ID).Set(float64(max(0, waiting)))
	if err := c.store.Progress(ctx, e.ID, e.Epoch, e.Issued, serving); err != nil {
		return err
	}
	// Only a committed number may be shown to anyone.
	rctx, cancel := context.WithTimeout(ctx, tickTimeout/6)
	defer cancel()
	return c.queue.PublishCursor(rctx, e.ID, serving)
}
