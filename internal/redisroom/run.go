package redisroom

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/dbphx/my-wr/internal/controller"
	"github.com/dbphx/my-wr/internal/metrics"
	"github.com/dbphx/my-wr/internal/store"
)

const (
	leaderKey   = "wr:r:leader"
	leaderTTL   = 5 * time.Second
	tickEvery   = time.Second
	tickTimeout = 3 * time.Second
)

// Run competes to call numbers until ctx ends. Two instances calling at once is
// safe: the called number only moves forward and slots are limited by the scripts.
func (r *Room) Run(ctx context.Context) {
	t := time.NewTicker(tickEvery)
	defer t.Stop()
	for {
		tctx, cancel := context.WithTimeout(ctx, tickTimeout)
		if err := r.Tick(tctx); err != nil && ctx.Err() == nil {
			slog.Warn("tick", "err", err)
		}
		cancel()
		select {
		case <-ctx.Done():
			if r.leading {
				rctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				r.redis.Eval(rctx, `if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end`,
					[]string{leaderKey}, r.id)
			}
			return
		case <-t.C:
		}
	}
}

// Tick calls numbers once if this instance leads.
func (r *Room) Tick(ctx context.Context) error {
	// Losing the lease in a failover is harmless, so this does not wait for replicas.
	n, err := r.redis.Eval(ctx, `local v = redis.call('GET', KEYS[1])
		if v and v ~= ARGV[1] then return 0 end
		redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
		return 1`, []string{leaderKey}, r.id, leaderTTL.Milliseconds()).Int()
	if err != nil {
		return err // without Redis there is nothing to call
	}
	if (n == 1) != r.leading {
		r.leading = n == 1
		slog.Info("leader", "leading", r.leading)
		metrics.Leader.Set(float64(n))
	}
	if !r.leading {
		return nil
	}
	events, err := r.Snapshot(ctx)
	if err != nil {
		return err
	}
	var errs []error
	for id, e := range events {
		if e.State == store.StateScheduled || e.State == store.StateClosed {
			delete(r.pacers, id)
			continue
		}
		errs = append(errs, r.advance(ctx, e))
	}
	return errors.Join(errs...)
}

func (r *Room) advance(ctx context.Context, e store.Event) error {
	serving := e.Serving
	if e.State == store.StateOpen {
		p := r.pacers[e.ID]
		if p == nil {
			p = controller.NewPacer(r.cfg.Window)
			r.pacers[e.ID] = p
		}
		free, claims, err := r.supply(ctx, e.ID)
		if err != nil {
			return err
		}
		now := time.Now()
		var used int
		serving, used = controller.Advance(serving, p.Next(now, free, claims, e.Rate), e.Issued, nil)
		p.Called(now, used)
	}
	metrics.Serving.WithLabelValues(e.ID).Set(float64(serving))
	metrics.Waiting.WithLabelValues(e.ID).Set(float64(max(0, e.Issued-serving)))
	if serving == e.Serving {
		return nil
	}
	return r.serve(ctx, e.ID, serving)
}

func (r *Room) serve(ctx context.Context, event string, no int64) error {
	_, err := r.run(ctx, serveScript, event, "serve", no)
	return err
}
