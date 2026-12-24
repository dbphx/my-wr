package kafkaroom

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/dbphx/my-wr/internal/queue"
	"github.com/dbphx/my-wr/internal/store"
	"github.com/dbphx/my-wr/internal/testenv"
)

type env struct {
	t      *testing.T
	ctx    context.Context
	redis  *redis.Client
	prefix string
	ev     string
	a      *Room
}

func setup(t *testing.T, capacity int) *env {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	e := &env{t: t, ctx: ctx, prefix: testenv.EventID(), ev: testenv.EventID(),
		redis: redis.NewClient(&redis.Options{Addr: testenv.Must(t, "TEST_REDIS_C"), MaxRetries: -1})}
	t.Cleanup(func() { e.redis.Close() })
	e.a = e.open()
	if err := e.a.CreateEvent(ctx, store.NewEvent{ID: e.ev, Mode: store.ModeInventory, Capacity: capacity, Rate: 1000, HoldSeconds: 60}); err != nil {
		t.Fatal(err)
	}
	state := store.StateOpen
	if _, err := e.a.UpdateEvent(ctx, e.ev, store.Patch{State: &state}); err != nil {
		t.Fatal(err)
	}
	e.fill(e.a)
	return e
}

func (e *env) open() *Room {
	e.t.Helper()
	r, err := Open(e.ctx, e.redis, Config{Brokers: []string{testenv.Must(e.t, "TEST_KAFKA")}, Replicas: 1, Window: 10 * time.Second, Prefix: e.prefix})
	if err != nil {
		e.t.Fatal(err)
	}
	e.t.Cleanup(r.Close)
	e.wait("replay of commands", func() bool { return r.ready() == nil })
	return r
}

func (e *env) wait(what string, ok func() bool) {
	e.t.Helper()
	for !ok() {
		if e.ctx.Err() != nil {
			e.t.Fatal("timed out: " + what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// fill waits until Redis holds all joins.
func (e *env) fill(r *Room) {
	e.t.Helper()
	e.wait("replay of joins", func() bool {
		if err := r.ensureUsers(e.ctx, e.ev); err != nil {
			e.t.Fatal(err)
		}
		_, complete, err := r.owner(e.ctx, e.ev, "")
		return err == nil && complete
	})
}

// joinAll has n people join through both rooms at once.
func (e *env) joinAll(n int, rooms ...*Room) map[string]int64 {
	e.t.Helper()
	var mu sync.Mutex
	var wg sync.WaitGroup
	got, owner := map[string]int64{}, map[int64]string{}
	for i := range n {
		wg.Go(func() {
			user := fmt.Sprint("u", i)
			no, err := rooms[i%len(rooms)].Join(e.ctx, e.ev, user, 0)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				e.t.Error(err)
			} else if owner[no] != "" {
				e.t.Errorf("number %d given to %s and %s", no, owner[no], user)
			}
			got[user], owner[no] = no, user
		})
	}
	wg.Wait()
	return got
}

func TestNumbersSurviveLosingRedis(t *testing.T) {
	e := setup(t, 1)
	b := e.open()
	before := e.joinAll(3000, e.a, b)
	if t.Failed() {
		return
	}
	// The same user keeps one number, even asking twice at once.
	var x, y int64
	var wg sync.WaitGroup
	wg.Go(func() { x, _ = e.a.Join(e.ctx, e.ev, "twice", 0) })
	wg.Go(func() { y, _ = b.Join(e.ctx, e.ev, "twice", 0) })
	wg.Wait()
	if x == 0 || x != y {
		t.Fatalf("one user got %d and %d", x, y)
	}

	if err := e.redis.Del(e.ctx, keys(e.ev)...).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := e.a.Join(e.ctx, e.ev, "new", 0); !errors.Is(err, queue.ErrRecovering) {
		t.Fatalf("an empty Redis must not issue numbers: %v", err)
	}
	e.fill(b)
	for user, no := range e.joinAll(3000, e.a, b) {
		if before[user] != no {
			t.Fatalf("%s had %d, now %d", user, before[user], no)
		}
	}
	if no, err := e.a.Join(e.ctx, e.ev, "new", 0); err != nil || no <= 3000 {
		t.Fatalf("new user got %d, %v", no, err)
	}
}

func TestRejoinGetsNewNumber(t *testing.T) {
	e := setup(t, 1)
	first, err := e.a.Join(e.ctx, e.ev, "u", 0)
	if err != nil {
		t.Fatal(err)
	}
	second, err := e.a.Join(e.ctx, e.ev, "u", first)
	if err != nil || second <= first {
		t.Fatalf("got %d after %d, %v", second, first, err)
	}
	e.redis.Del(e.ctx, keys(e.ev)...)
	e.fill(e.a)
	if no, err := e.a.Join(e.ctx, e.ev, "u", first); err != nil || no != second {
		t.Fatalf("after replay got %d, want %d, %v", no, second, err)
	}
}

func TestTwoRoomsNeverOversell(t *testing.T) {
	const people, capacity = 400, 50
	e := setup(t, capacity)
	b := e.open()
	numbers := e.joinAll(people, e.a, b)
	if t.Failed() {
		return
	}
	if _, err := e.a.Claim(e.ctx, e.ev, "u0", numbers["u0"]); !errors.Is(err, store.ErrNotCalled) {
		t.Fatalf("got %v", err)
	}
	if _, err := e.a.submit(e.ctx, command{Op: opServe, Event: e.ev, No: people, Issued: people}); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	sold := 0
	for user, no := range numbers {
		for _, r := range []*Room{e.a, b} { // everyone clicks twice, on different servers
			wg.Go(func() {
				c, err := r.Claim(e.ctx, e.ev, user, no)
				if err != nil {
					return
				}
				if _, err := r.Confirm(e.ctx, c.ID); err != nil {
					t.Error(err)
				}
				mu.Lock()
				sold++
				mu.Unlock()
			})
		}
	}
	wg.Wait()
	c := e.open() // a new server learns everything from the log
	for name, r := range map[string]*Room{"a": e.a, "b": b, "new": c} {
		e.wait(name+" catching up", func() bool { s, _ := r.Snapshot(e.ctx); return s[e.ev].SoldOut })
		r.machine.mu.Lock()
		if n := len(r.machine.rooms[e.ev].owner); n != capacity {
			t.Errorf("%s sees %d sold, want %d", name, n, capacity)
		}
		r.machine.mu.Unlock()
	}
	if sold < capacity {
		t.Fatalf("only %d confirmed", sold)
	}
}

func TestOnlyOneRoomCallsNumbers(t *testing.T) {
	e := setup(t, 10)
	b := e.open()
	e.joinAll(30, e.a, b)
	e.redis.Del(e.ctx, leaderKey)
	if err := e.a.Tick(e.ctx); err != nil {
		t.Fatal(err)
	}
	if err := b.Tick(e.ctx); err != nil {
		t.Fatal(err)
	}
	if !e.a.leading || b.leading {
		t.Fatalf("a=%v b=%v", e.a.leading, b.leading)
	}
	e.wait("cursor on the other server", func() bool { n, _ := b.Cursor(e.ctx, e.ev); return n == 10 })
}
