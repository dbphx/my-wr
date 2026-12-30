package redisroom

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/dbphx/my-wr/internal/store"
)

// Claim exchanges a called ticket for a slot. Repeating it returns the same claim.
func (r *Room) Claim(ctx context.Context, event, user string, no int64) (store.Claim, error) {
	// The id names its event, so a claim can be found without another key.
	cmd, err := r.run(ctx, claimScript, event, "claim", user, no, event+"."+uuid.NewString())
	if err != nil {
		return store.Claim{}, err
	}
	v, err := cmd.Slice()
	if err != nil || len(v) != 2 {
		return store.Claim{}, fmt.Errorf("unexpected claim reply %v, %w", v, err)
	}
	id, _ := v[0].(string)
	return store.Claim{ID: id, Event: event, User: user, State: store.SlotHeld, ExpiresAt: millis(v[1])}, nil
}

func millis(v any) time.Time { ms, _ := v.(int64); return time.UnixMilli(ms) }

// Confirm consumes the slot for good, even after expiry if nobody else has it.
func (r *Room) Confirm(ctx context.Context, id string) (store.Claim, error) {
	return r.change(ctx, "confirm", id)
}

// Heartbeat extends an unexpired session slot.
func (r *Room) Heartbeat(ctx context.Context, id string) (store.Claim, error) {
	return r.change(ctx, "heartbeat", id)
}

// Release returns the slot early.
func (r *Room) Release(ctx context.Context, id string) (store.Claim, error) {
	return r.change(ctx, "release", id)
}

func (r *Room) change(ctx context.Context, op, id string) (store.Claim, error) {
	event, rest, _ := strings.Cut(id, ".")
	if uuid.Validate(rest) != nil {
		return store.Claim{}, store.ErrNotFound
	}
	cmd, err := r.run(ctx, changeScript, event, op, id)
	if err != nil {
		return store.Claim{}, err
	}
	v, err := cmd.Slice()
	if err != nil || len(v) != 3 {
		return store.Claim{}, fmt.Errorf("unexpected %s reply %v, %w", op, v, err)
	}
	c := store.Claim{ID: id, Event: event, ExpiresAt: millis(v[1])}
	c.State, _ = v[0].(string)
	c.User, _ = v[2].(string)
	return c, nil
}

// TicketSpent reports whether a ticket was exchanged and its slot is gone.
func (r *Room) TicketSpent(ctx context.Context, event string, no int64) (bool, error) {
	n, err := r.redis.Eval(ctx, spentScript, []string{key(event, "tickets"), key(event, "claims")}, no).Int()
	return n == 1, outcome(err)
}

// supply counts reusable slots and the claims made within the window.
func (r *Room) supply(ctx context.Context, event string) (free, claims int, err error) {
	cmd, err := r.run(ctx, supplyScript, event, "supply", r.cfg.Window.Milliseconds())
	if err != nil {
		return 0, 0, err
	}
	v, err := cmd.Int64Slice()
	if err != nil || len(v) != 2 {
		return 0, 0, fmt.Errorf("unexpected supply reply %v, %w", v, err)
	}
	return int(v[0]), int(v[1]), nil
}
