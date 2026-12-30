package redisroom

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dbphx/my-wr/internal/queue"
	"github.com/dbphx/my-wr/internal/store"
)

// call lets everyone up to number no claim.
func (e *env) call(no int) {
	e.t.Helper()
	want(e.t, e.redis.HSet(e.ctx, key(e.ev, "event"), "serving", no).Err(), nil)
}

func (e *env) claim(user string, no int64) store.Claim {
	e.t.Helper()
	c, err := e.a.Claim(e.ctx, e.ev, user, no)
	want(e.t, err, nil)
	return c
}

func (e *env) free() int {
	e.t.Helper()
	n, err := e.redis.HGet(e.ctx, key(e.ev, "event"), "free").Int()
	want(e.t, err, nil)
	return n
}

func session(n *store.NewEvent) { n.Mode = store.ModeSession }

func TestNeverOversells(t *testing.T) {
	const people, capacity = 400, 50
	e := setup(t, capacity)
	numbers := e.joinAll(people)
	_, err := e.a.Claim(e.ctx, e.ev, "u0", numbers["u0"])
	want(t, err, store.ErrNotCalled)
	e.call(people)
	var mu sync.Mutex
	var wg sync.WaitGroup
	sold := map[string]string{}
	for user, no := range numbers {
		for _, r := range []*Room{e.a, e.b} { // everyone clicks twice, on different servers
			wg.Go(func() {
				c, err := r.Claim(e.ctx, e.ev, user, no)
				if errors.Is(err, store.ErrNoSlot) || errors.Is(err, store.ErrSoldOut) || errors.Is(err, store.ErrAlreadyConfirmed) {
					return
				}
				if err == nil {
					_, err = r.Confirm(e.ctx, c.ID)
				}
				if err != nil {
					t.Error(err)
				}
				mu.Lock()
				defer mu.Unlock()
				if had := sold[user]; had != "" && had != c.ID {
					t.Errorf("%s has two slots", user)
				}
				sold[user] = c.ID
			})
		}
	}
	wg.Wait()
	if len(sold) != capacity || !e.event().SoldOut {
		t.Fatalf("sold %d of %d, sold out: %v", len(sold), capacity, e.event().SoldOut)
	}
}

func TestConfirmRacesReclaim(t *testing.T) {
	t.Parallel()
	var events []*env
	var claims []store.Claim
	for range 20 {
		e := setup(t, 1, func(n *store.NewEvent) { n.HoldSeconds = 1 })
		e.call(2)
		events, claims = append(events, e), append(claims, e.claim("a", 1))
	}
	_, err := events[0].a.Claim(events[0].ctx, events[0].ev, "b", 2)
	want(t, err, store.ErrNoSlot)
	time.Sleep(time.Until(claims[len(claims)-1].ExpiresAt.Add(5*time.Second + 300*time.Millisecond)))
	var wg sync.WaitGroup
	for i, e := range events {
		wg.Go(func() {
			var confirmed, taken error
			var both sync.WaitGroup
			both.Go(func() { _, confirmed = e.a.Confirm(e.ctx, claims[i].ID) })
			both.Go(func() { _, taken = e.b.Claim(e.ctx, e.ev, "b", 2) })
			both.Wait()
			aWon := confirmed == nil && errors.Is(taken, store.ErrSoldOut)
			bWon := errors.Is(confirmed, store.ErrExpired) && taken == nil
			if !aWon && !bWon {
				t.Errorf("confirm: %v, claim: %v", confirmed, taken)
			}
		})
	}
	wg.Wait()
}

func TestExpiredTicketNeedsANewNumber(t *testing.T) {
	t.Parallel()
	e := setup(t, 1, func(n *store.NewEvent) { n.HoldSeconds = 1 })
	e.call(1)
	c := e.claim("a", 1)
	if spent, err := e.b.TicketSpent(e.ctx, e.ev, 1); err != nil || spent {
		t.Fatalf("a live ticket is spent: %v, %v", spent, err)
	}
	time.Sleep(time.Until(c.ExpiresAt.Add(200 * time.Millisecond)))
	_, err := e.a.Claim(e.ctx, e.ev, "a", 1)
	want(t, err, store.ErrExpired)
	if spent, err := e.b.TicketSpent(e.ctx, e.ev, 1); err != nil || !spent {
		t.Fatalf("an expired ticket is not spent: %v, %v", spent, err)
	}
	if spent, err := e.b.TicketSpent(e.ctx, e.ev, 2); err != nil || spent {
		t.Fatalf("an unused ticket is spent: %v, %v", spent, err)
	}
	_, err = e.a.Confirm(e.ctx, c.ID) // late, but nobody took the slot
	want(t, err, nil)
}

func TestUnreplicatedClaimIsNotReported(t *testing.T) {
	e := setup(t, 3)
	e.call(1)
	attach := func() {
		e.replica.Do(e.ctx, "REPLICAOF", "redis-c", "6379")
		for range 200 {
			if n, _ := e.redis.Do(e.ctx, "WAIT", 1, 100).Int(); n == 1 {
				return
			}
		}
		t.Error("the replica did not come back")
	}
	t.Cleanup(attach)
	want(t, e.replica.Do(e.ctx, "REPLICAOF", "NO", "ONE").Err(), nil)
	for range 2 {
		_, err := e.a.Claim(e.ctx, e.ev, "a", 1)
		want(t, err, queue.ErrRecovering)
	}
	_, err := e.a.Join(e.ctx, e.ev, "b", 0)
	want(t, err, queue.ErrRecovering)
	attach()
	first, again := e.claim("a", 1), e.claim("a", 1)
	if first.ID != again.ID || e.free() != 2 {
		t.Fatalf("claims %s and %s, %d free", first.ID, again.ID, e.free())
	}
}

func TestRepeatedAnswersStillWrite(t *testing.T) {
	e := setup(t, 1)
	e.call(1)
	c := e.claim("a", 1)
	touched := func() int { n, _ := e.redis.Get(e.ctx, key(e.ev, "touch")).Int(); return n }
	confirm := func() { _, err := e.b.Confirm(e.ctx, c.ID); want(t, err, nil) }
	for name, repeat := range map[string]func(){
		"claim": func() { e.claim("a", 1) },
		"join":  func() { _, err := e.a.Join(e.ctx, e.ev, "z", 0); want(t, err, nil) },
	} {
		repeat()
		before := touched()
		if repeat(); touched() == before {
			t.Errorf("repeating a %s wrote nothing, so WAIT proves nothing", name)
		}
	}
	confirm()
	before := touched()
	if confirm(); touched() == before {
		t.Error("repeating a confirm wrote nothing")
	}
}

func TestSessionHeartbeatAndRelease(t *testing.T) {
	e := setup(t, 2, session)
	e.call(1)
	c := e.claim("a", 1)
	if left := time.Until(c.ExpiresAt); c.User != "a" || c.Event != e.ev || c.State != store.SlotHeld || left < 55*time.Second || left > 65*time.Second {
		t.Fatalf("got %+v", c)
	}
	time.Sleep(5 * time.Millisecond)
	later, err := e.b.Heartbeat(e.ctx, c.ID)
	if err != nil || !later.ExpiresAt.After(c.ExpiresAt) || later.User != "a" || later.ID != c.ID {
		t.Fatalf("got %+v, %v", later, err)
	}
	_, err = e.a.Confirm(e.ctx, c.ID)
	want(t, err, store.ErrWrongMode)
	for range 2 {
		out, err := e.a.Release(e.ctx, c.ID)
		if err != nil || out.State != store.SlotReleased || e.free() != 2 {
			t.Fatalf("got %+v, %v, %d free", out, err, e.free())
		}
	}
	_, err = e.a.Heartbeat(e.ctx, c.ID)
	want(t, err, store.ErrExpired)
}

func TestReleaseAfterConfirm(t *testing.T) {
	e := setup(t, 1)
	e.call(1)
	c := e.claim("a:with:colons", 1)
	out, err := e.a.Confirm(e.ctx, c.ID)
	if err != nil || out.User != "a:with:colons" || out.State != store.SlotConfirmed {
		t.Fatalf("got %+v, %v", out, err)
	}
	_, err = e.a.Release(e.ctx, c.ID)
	want(t, err, store.ErrAlreadyConfirmed)
	_, err = e.a.Heartbeat(e.ctx, c.ID)
	want(t, err, store.ErrWrongMode)
	_, err = e.a.Claim(e.ctx, e.ev, "a:with:colons", 1)
	want(t, err, store.ErrAlreadyConfirmed)
}

func TestUnknownClaims(t *testing.T) {
	e := setup(t, 1)
	for _, id := range []string{"", "x", "a.b.c", ".", e.ev, e.ev + ".", e.ev + "." + uuid.NewString(), "missing." + uuid.NewString(), uuid.NewString()} {
		_, err := e.a.Confirm(e.ctx, id)
		if !errors.Is(err, store.ErrNotFound) {
			t.Errorf("%q: got %v", id, err)
		}
	}
}

func TestShrinkCapacity(t *testing.T) {
	e := setup(t, 10, session)
	e.call(4)
	for i, user := range []string{"a", "b", "c", "d"} {
		e.claim(user, int64(i+1))
	}
	_, err := e.a.UpdateEvent(e.ctx, e.ev, store.Patch{Capacity: ptr(3), State: ptr(store.StatePaused)})
	var ce *store.CapacityError
	if !errors.As(err, &ce) || ce.Min != 4 {
		t.Fatalf("got %v", err)
	}
	if got := e.event(); got.State != store.StateOpen || got.Capacity != 10 {
		t.Fatalf("a refused change was applied: %+v", got)
	}
	if got := e.patch(store.Patch{Capacity: ptr(4)}); got.Capacity != 4 || e.free() != 0 {
		t.Fatalf("got %+v, %d free", got, e.free())
	}
	if e.patch(store.Patch{Capacity: ptr(6)}); e.free() != 2 {
		t.Fatalf("%d free", e.free())
	}
}

func TestSupply(t *testing.T) {
	e := setup(t, 3)
	e.call(1)
	e.claim("a", 1)
	free, claims, err := e.b.supply(e.ctx, e.ev)
	if err != nil || free != 2 || claims != 1 {
		t.Fatalf("got %d free, %d claims, %v", free, claims, err)
	}
	e.a.cfg.Window = 0 // the claim is now outside the window
	if _, claims, _ := e.a.supply(e.ctx, e.ev); claims != 0 {
		t.Fatalf("got %d claims", claims)
	}
}

// Slots left behind come back exactly once, whichever way they are taken.
func TestAbandonedSlotsAreCountedOnce(t *testing.T) {
	t.Parallel()
	e := setup(t, 3, func(n *store.NewEvent) { n.HoldSeconds = 1 })
	e.call(9)
	balanced := func(when string, capacity, held int) {
		t.Helper()
		n, err := e.redis.ZCard(e.ctx, key(e.ev, "held")).Result()
		want(t, err, nil)
		if int(n) != held || e.free()+held != capacity {
			t.Fatalf("%s: %d free, %d held, want %d held of %d", when, e.free(), n, held, capacity)
		}
	}
	a := e.claim("a", 1)
	e.claim("b", 2)
	c := e.claim("c", 3)
	time.Sleep(time.Until(c.ExpiresAt.Add(200 * time.Millisecond)))
	if again := e.claim("c", 4); again.ID == c.ID { // expired, with a new number, before anyone took it
		t.Fatal("an expired claim was returned")
	}
	balanced("claiming again", 3, 3)
	time.Sleep(time.Until(c.ExpiresAt.Add(5*time.Second + 300*time.Millisecond)))
	if free, _, err := e.a.supply(e.ctx, e.ev); err != nil || free != 2 {
		t.Fatalf("%d reusable, %v", free, err)
	}
	e.patch(store.Patch{Capacity: ptr(2)}) // takes the slot of a, the oldest
	balanced("shrinking", 2, 2)
	_, err := e.a.Confirm(e.ctx, a.ID)
	want(t, err, store.ErrExpired)
	e.claim("d", 5) // takes the slot of b
	balanced("reclaiming", 2, 2)
}
