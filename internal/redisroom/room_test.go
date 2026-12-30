package redisroom

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/dbphx/my-wr/internal/store"
	"github.com/dbphx/my-wr/internal/testenv"
)

type env struct {
	t       *testing.T
	ctx     context.Context
	redis   *redis.Client // the master
	replica *redis.Client
	ev      string
	a, b    *Room // two API instances
}

// setup opens an inventory event unless changed by the given function.
func setup(t *testing.T, capacity int, change ...func(*store.NewEvent)) *env {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	connect := func(key string) *redis.Client {
		c := redis.NewClient(&redis.Options{Addr: testenv.Must(t, key), MaxRetries: -1})
		t.Cleanup(func() { c.Close() })
		return c
	}
	e := &env{t: t, ctx: ctx, redis: connect("TEST_REDIS_C"), replica: connect("TEST_REDIS_D"), ev: testenv.EventID()}
	open := func() *Room {
		r := New(connect("TEST_REDIS_C"), Config{Replicas: 1, Window: 10 * time.Second})
		t.Cleanup(r.Close)
		return r
	}
	e.a, e.b = open(), open()
	n := store.NewEvent{ID: e.ev, Mode: store.ModeInventory, Capacity: capacity, Rate: 1000, HoldSeconds: 60}
	for _, f := range change {
		f(&n)
	}
	if err := e.a.CreateEvent(ctx, n); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.a.UpdateEvent(ctx, e.ev, store.Patch{State: ptr(store.StateClosed)}) }) // Tick visits every open event
	e.patch(store.Patch{State: ptr(store.StateOpen)})
	return e
}

func ptr[T any](v T) *T { return &v }

func (e *env) patch(p store.Patch) store.Event {
	e.t.Helper()
	out, err := e.a.UpdateEvent(e.ctx, e.ev, p)
	if err != nil {
		e.t.Fatal(err)
	}
	return out
}

func (e *env) event() store.Event {
	e.t.Helper()
	s, err := e.b.Snapshot(e.ctx)
	if err != nil {
		e.t.Fatal(err)
	}
	return s[e.ev]
}

// joinAll has n people join through both rooms at once.
func (e *env) joinAll(n int) map[string]int64 {
	e.t.Helper()
	var mu sync.Mutex
	var wg sync.WaitGroup
	got := map[string]int64{}
	for i := range n {
		wg.Go(func() {
			user := fmt.Sprint("u", i)
			no, err := []*Room{e.a, e.b}[i%2].Join(e.ctx, e.ev, user, 0)
			if err != nil {
				e.t.Error(err)
			}
			mu.Lock()
			defer mu.Unlock()
			got[user] = no
		})
	}
	wg.Wait()
	if e.t.Failed() {
		e.t.FailNow()
	}
	return got
}

func want(t *testing.T, err, target error) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf("got %v, want %v", err, target)
	}
}

func TestNumbersAreUniqueAndStable(t *testing.T) {
	const people = 3000
	e := setup(t, 1)
	before := e.joinAll(people)
	owner := map[int64]string{}
	for user, no := range before {
		if no < 1 || no > people || owner[no] != "" {
			t.Fatalf("%s got %d, which is out of range or belongs to %q", user, no, owner[no])
		}
		owner[no] = user
	}
	for user, no := range e.joinAll(people) {
		if before[user] != no {
			t.Fatalf("%s had %d, now %d", user, before[user], no)
		}
	}
	if got := e.event().Issued; got != people {
		t.Fatalf("issued %d", got)
	}
}

func TestRejoinGetsNewNumber(t *testing.T) {
	e := setup(t, 1)
	first, err := e.a.Join(e.ctx, e.ev, "u", 0)
	want(t, err, nil)
	second, err := e.b.Join(e.ctx, e.ev, "u", first)
	if err != nil || second <= first {
		t.Fatalf("got %d after %d, %v", second, first, err)
	}
	if no, err := e.a.Join(e.ctx, e.ev, "u", first); err != nil || no != second {
		t.Fatalf("asking again got %d, want %d, %v", no, second, err)
	}
}

func TestEmptyRedisIssuesNothing(t *testing.T) {
	e := setup(t, 1)
	e.joinAll(3)
	all, err := e.redis.Keys(e.ctx, "wr:{"+e.ev+"}:*").Result()
	want(t, err, nil)
	want(t, e.redis.Del(e.ctx, all...).Err(), nil)
	_, err = e.a.Join(e.ctx, e.ev, "new", 0)
	want(t, err, store.ErrNotFound)
	if _, ok := func() (store.Event, bool) { s, _ := e.a.Snapshot(e.ctx); v, ok := s[e.ev]; return v, ok }(); ok {
		t.Fatal("a lost event is still listed")
	}
	// Asking about unknown events must not fill Redis.
	if n, _ := e.redis.Exists(e.ctx, "wr:{"+e.ev+"}:r:touch").Result(); n != 0 {
		t.Fatal("an unknown event left a key behind")
	}
}

func TestUpdateEvent(t *testing.T) {
	e := setup(t, 7)
	got := e.patch(store.Patch{Rate: ptr(5), HoldSeconds: ptr(9)})
	if got.ID != e.ev || got.State != store.StateOpen || got.Rate != 5 || got.HoldSeconds != 9 || got.Capacity != 7 || got.Mode != store.ModeInventory {
		t.Fatalf("got %+v", got)
	}
	want(t, e.a.CreateEvent(e.ctx, store.NewEvent{ID: e.ev, Mode: store.ModeSession, Capacity: 1, Rate: 1, HoldSeconds: 1}), store.ErrExists)
	want(t, e.a.CreateEvent(e.ctx, store.NewEvent{ID: testenv.EventID(), Draw: true}), store.ErrWrongMode)
	want(t, e.a.CreateEvent(e.ctx, store.NewEvent{ID: testenv.EventID(), FixedTurn: true}), store.ErrWrongMode)
	_, err := e.a.UpdateEvent(e.ctx, e.ev, store.Patch{Draw: ptr(true)})
	want(t, err, store.ErrWrongMode)
	_, err = e.a.UpdateEvent(e.ctx, "missing", store.Patch{Rate: ptr(1)})
	want(t, err, store.ErrNotFound)
	e.patch(store.Patch{State: ptr(store.StateClosed)})
	_, err = e.a.UpdateEvent(e.ctx, e.ev, store.Patch{State: ptr(store.StateOpen), Rate: ptr(77)})
	want(t, err, store.ErrBadTransition)
	if got := e.event(); got.State != store.StateClosed || got.Rate != 5 {
		t.Fatalf("a refused change was applied: %+v", got)
	}
}
