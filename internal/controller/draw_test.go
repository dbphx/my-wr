package controller

import (
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/dbphx/my-wr/internal/queue"
	"github.com/dbphx/my-wr/internal/store"
)

func TestOpeningDrawsEveryoneWhoWaits(t *testing.T) {
	s, q, _, ev := setup(t)
	draw := store.NewEvent{ID: ev + "-d", Mode: store.ModeInventory, Capacity: 3, Rate: 100, HoldSeconds: 60, Draw: true}
	if err := s.CreateEvent(ctx, draw); err != nil {
		t.Fatal(err)
	}
	ev = draw.ID
	setState(t, s, ev, store.StateQueueing)
	t.Cleanup(func() { c := store.StateClosed; s.UpdateEvent(ctx, ev, store.Patch{State: &c}) })
	c := New(s, q, Config{Block: 1000, Window: 10 * time.Second})
	c.mustTick(t, s, ev)
	join(t, q, ev, 0, 50) // the controller has not seen these yet
	setState(t, s, ev, store.StateOpen)

	// Without Redis nobody knows who waits: no draw, and nobody is called.
	dead := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1})
	dq := queue.New(dead, 0)
	defer func() { dq.Close(); dead.Close() }()
	e, _ := s.GetEvent(ctx, ev)
	if err := New(s, dq, Config{Block: 1000, Window: 10 * time.Second}).tickEvent(ctx, e); err == nil {
		t.Fatal("no error without Redis")
	}
	if e, _ = s.GetEvent(ctx, ev); e.DrawSeed != "" || e.Serving != 0 {
		t.Fatalf("%+v", e)
	}

	e = c.mustTick(t, s, ev)
	if e.DrawTo != 50 || e.DrawSeed == "" || e.Serving != 3 {
		t.Fatalf("%+v", e)
	}
	if late := join(t, q, ev, 100, 1); late != 51 {
		t.Fatal(late)
	}
	if again := c.mustTick(t, s, ev); again.DrawSeed != e.DrawSeed || again.DrawTo != 50 {
		t.Fatalf("%+v", again)
	}
}
