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
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		cctx, cancel := context.WithTimeout(ctx, tickTimeout)
		err := leader.Check(cctx)
		cancel()
		if err != nil {
			return err
		}
		if err := c.Tick(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("tick", "err", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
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
	c.forgetInactive(events)
	withStats := time.Since(c.stats) >= statsEvery
	if withStats {
		c.stats = time.Now()
	}
	var g errgroup.Group
	g.SetLimit(parallel)
	for _, e := range events {
		g.Go(func() error {
			tctx, cancel := context.WithTimeout(ctx, tickTimeout)
			defer cancel()
			if err := c.tickEvent(tctx, e); err != nil {
				metrics.TickErrors.WithLabelValues(e.ID).Inc()
				slog.Warn("event tick", "event", e.ID, "err", err)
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

func (c *Controller) tickEvent(ctx context.Context, e store.Event) error {
	// Numbers already issued are still called when Redis is unavailable.
	e, redisErr := c.syncRedis(ctx, e)
	return errors.Join(redisErr, c.advance(ctx, e))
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

func (c *Controller) advance(ctx context.Context, e store.Event) error {
	serving := e.Serving
	if e.State == store.StateOpen {
		// More supply than this cannot change the result.
		limit := e.Rate * (int(c.cfg.Window/time.Second) + 1)
		free, claims, err := c.store.Supply(ctx, e.ID, limit, c.cfg.Window)
		if err != nil {
			return err
		}
		p, now := c.pacer(e.ID), time.Now()
		var used int
		serving, used = Advance(e.Serving, p.Next(now, free, claims, e.Rate), e.Issued, e.Gaps)
		p.Called(now, used)
	}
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
