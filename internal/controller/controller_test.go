package controller

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"

	"github.com/dbphx/my-wr/internal/queue"
	"github.com/dbphx/my-wr/internal/store"
	"github.com/dbphx/my-wr/internal/testenv"
)

var ctx = context.Background()

func setup(t *testing.T) (*store.Store, *queue.Queue, *redis.Client, string) {
	t.Helper()
	s, err := store.Open(ctx, testenv.Database(t, "wr_controller"), 10)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	r := redis.NewClient(&redis.Options{Addr: testenv.Must(t, "TEST_REDIS_C"), MaxRetries: -1})
	q := queue.New(r, 0)
	t.Cleanup(func() { q.Close(); r.Close() })
	ev := testenv.EventID()
	if err := s.CreateEvent(ctx, store.NewEvent{ID: ev, Mode: store.ModeInventory, Capacity: 3, Rate: 100, HoldSeconds: 60}); err != nil {
		t.Fatal(err)
	}
	setState(t, s, ev, store.StateQueueing)
	t.Cleanup(func() { c := store.StateClosed; s.UpdateEvent(ctx, ev, store.Patch{State: &c}) })
	return s, q, r, ev
}

func setState(t *testing.T, s *store.Store, ev, state string) {
	t.Helper()
	if _, err := s.UpdateEvent(ctx, ev, store.Patch{State: &state}); err != nil {
		t.Fatal(err)
	}
}

func (c *Controller) mustTick(t *testing.T, s *store.Store, ev string) store.Event {
	t.Helper()
	e, err := s.GetEvent(ctx, ev)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.tickEvent(ctx, e); err != nil {
		t.Fatal(err)
	}
	e, _ = s.GetEvent(ctx, ev)
	return e
}

func join(t *testing.T, q *queue.Queue, ev string, from, n int) (last int64) {
	t.Helper()
	for i := from; i < from+n; i++ {
		no, err := q.Join(ctx, ev, fmt.Sprint("u", i), 0)
		if err != nil {
			t.Fatal(err)
		}
		last = no
	}
	return last
}

func TestTickLifecycle(t *testing.T) {
	s, q, r, ev := setup(t)
	c := New(s, q, Config{Block: 20, Window: 10 * time.Second})
	c.mustTick(t, s, ev)
	join(t, q, ev, 0, 12)
	e := c.mustTick(t, s, ev)
	if e.Serving != 0 || e.Issued != 12 {
		t.Fatalf("queueing must not call: %+v", e)
	}
	if e.Ceiling != 40 {
		t.Fatalf("ceiling not extended: %d", e.Ceiling)
	}
	if m, _ := q.Meta(ctx, ev); m.Ceiling != 40 {
		t.Fatalf("redis ceiling %d", m.Ceiling)
	}
	setState(t, s, ev, store.StateOpen)
	if e = c.mustTick(t, s, ev); e.Serving != 3 {
		t.Fatalf("3 slots, serving %d", e.Serving)
	}

	// Redis loses everything: new numbers start above every reserved one.
	if err := r.Del(ctx, "wr:{"+ev+"}:meta", "wr:{"+ev+"}:users").Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := q.Join(ctx, ev, "x", 0); !errors.Is(err, queue.ErrRecovering) {
		t.Fatalf("got %v", err)
	}
	e = c.mustTick(t, s, ev)
	if no := join(t, q, ev, 100, 1); no != 41 {
		t.Fatalf("got number %d, want 41", no)
	}
	if len(e.Gaps) != 1 || e.Gaps[0] != (store.Gap{From: 12, To: 40}) {
		t.Fatalf("%+v", e.Gaps)
	}
}

func TestReconcilesLostExtend(t *testing.T) {
	s, q, _, ev := setup(t)
	c := New(s, q, Config{Block: 20, Window: 10 * time.Second})
	e := c.mustTick(t, s, ev)
	if _, err := s.ExtendCeiling(ctx, ev, e.Epoch, e.Ceiling, 20); err != nil {
		t.Fatal(err)
	}
	c.mustTick(t, s, ev)
	if m, _ := q.Meta(ctx, ev); m.Ceiling != 40 || m.Epoch != e.Epoch {
		t.Fatalf("%+v", m)
	}
}

func TestCallsContinueWithoutRedis(t *testing.T) {
	s, q, _, ev := setup(t)
	c := New(s, q, Config{Block: 20, Window: 10 * time.Second})
	c.mustTick(t, s, ev)
	join(t, q, ev, 0, 5)
	c.mustTick(t, s, ev)
	setState(t, s, ev, store.StateOpen)
	dead := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1})
	defer dead.Close()
	broken := New(s, queue.New(dead, 0), Config{Block: 20, Window: 10 * time.Second})
	e, _ := s.GetEvent(ctx, ev)
	if err := broken.tickEvent(ctx, e); err == nil {
		t.Fatal("redis failure must be reported")
	}
	if e, _ = s.GetEvent(ctx, ev); e.Serving != 3 {
		t.Fatalf("serving %d, ticket holders must still be called", e.Serving)
	}
}

// Reserving a range may be slow; installing it must still get its own time.
func TestInstallSurvivesSlowPostgres(t *testing.T) {
	s, q, _, ev := setup(t)
	conn, err := pgx.Connect(ctx, testenv.Database(t, "wr_controller"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `SELECT 1 FROM events WHERE id=$1 FOR UPDATE`, ev); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { defer close(done); time.Sleep(1200 * time.Millisecond); tx.Rollback(ctx) }()
	defer func() { <-done }()
	c := New(s, q, Config{Block: 20, Window: 10 * time.Second})
	c.mustTick(t, s, ev)
	if m, err := q.Meta(ctx, ev); err != nil || !m.Valid {
		t.Fatalf("%+v %v", m, err)
	}
}

func TestSingleLeader(t *testing.T) {
	s, _, _, _ := setup(t)
	key := time.Now().UnixNano()
	a, err := s.TryLead(ctx, key)
	if err != nil || a == nil {
		t.Fatal(a, err)
	}
	if b, err := s.TryLead(ctx, key); err != nil || b != nil {
		t.Fatal("two leaders", err)
	}
	a.Resign(ctx)
	for range 50 { // the server notices the closed session asynchronously
		if b, _ := s.TryLead(ctx, key); b != nil {
			b.Resign(ctx)
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("leadership not handed over")
}

func TestTickPublishesCursor(t *testing.T) {
	s, q, r, ev := setup(t)
	c := New(s, q, Config{Block: 20, Window: 10 * time.Second})
	c.mustTick(t, s, ev)
	join(t, q, ev, 0, 5)
	setState(t, s, ev, store.StateOpen)
	c.mustTick(t, s, ev)
	if n, err := q.Cursor(ctx, ev); err != nil || n != 3 {
		t.Fatalf("%d %v", n, err)
	}
	r.Del(ctx, "wr:{"+ev+"}:cursor") // rebuilt from Postgres
	c.mustTick(t, s, ev)
	if n, _ := q.Cursor(ctx, ev); n != 3 {
		t.Fatalf("cursor not restored: %d", n)
	}
}
