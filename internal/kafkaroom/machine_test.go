package kafkaroom

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/dbphx/my-wr/internal/store"
)

var t0 = time.Date(2026, 12, 24, 0, 0, 0, 0, time.UTC)

func open(t *testing.T, mode string, capacity int) *machine {
	t.Helper()
	m := newMachine()
	state := store.StateOpen
	for _, c := range []command{
		{Op: opCreate, New: &store.NewEvent{ID: "e", Mode: mode, Capacity: capacity, Rate: 100, HoldSeconds: 60}},
		{Op: opPatch, Event: "e", Patch: &store.Patch{State: &state}},
		{Op: opServe, Event: "e", No: 100, Issued: 100},
	} {
		if o := m.apply(c, t0); o.err != nil {
			t.Fatal(o.err)
		}
	}
	return m
}

func take(user string, no int64, id string) command {
	return command{Op: opClaim, Event: "e", User: user, No: no, Claim: id}
}

func check(t *testing.T, what string, got outcome, want error) {
	t.Helper()
	if !errors.Is(got.err, want) {
		t.Fatalf("%s: got %v, want %v", what, got.err, want)
	}
}

func TestInventory(t *testing.T) {
	m := open(t, store.ModeInventory, 1)
	check(t, "early", m.apply(take("a", 101, "x"), t0), store.ErrNotCalled)
	check(t, "claim", m.apply(take("a", 1, "a1"), t0), nil)
	if again := m.apply(take("a", 1, "a2"), t0); again.err != nil || again.claim.ID != "a1" {
		t.Fatalf("repeat must return the same claim: %+v", again)
	}
	check(t, "full", m.apply(take("b", 2, "b1"), t0), store.ErrNoSlot)
	check(t, "grace", m.apply(take("b", 2, "b1"), t0.Add(63*time.Second)), store.ErrNoSlot)
	check(t, "reuse", m.apply(take("b", 2, "b1"), t0.Add(66*time.Second)), nil)
	check(t, "lost slot", m.apply(command{Op: opConfirm, Claim: "a1"}, t0), store.ErrExpired)
	check(t, "spent ticket", m.apply(take("a", 1, "a3"), t0), store.ErrExpired)
	check(t, "late confirm", m.apply(command{Op: opConfirm, Claim: "b1"}, t0.Add(300*time.Second)), nil)
	check(t, "confirm twice", m.apply(command{Op: opConfirm, Claim: "b1"}, t0), nil)
	check(t, "release bought", m.apply(command{Op: opRelease, Claim: "b1"}, t0), store.ErrAlreadyConfirmed)
	check(t, "sold out", m.apply(take("c", 3, "c1"), t0), store.ErrSoldOut)
	check(t, "wrong mode", m.apply(command{Op: opHeartbeat, Claim: "b1"}, t0), store.ErrWrongMode)
}

func TestSession(t *testing.T) {
	m := open(t, store.ModeSession, 1)
	check(t, "claim", m.apply(take("a", 1, "a1"), t0), nil)
	check(t, "heartbeat", m.apply(command{Op: opHeartbeat, Claim: "a1"}, t0.Add(50*time.Second)), nil)
	check(t, "kept", m.apply(take("b", 2, "b1"), t0.Add(100*time.Second)), store.ErrNoSlot)
	check(t, "release", m.apply(command{Op: opRelease, Claim: "a1"}, t0), nil)
	check(t, "release twice", m.apply(command{Op: opRelease, Claim: "a1"}, t0), nil)
	check(t, "next", m.apply(take("b", 2, "b1"), t0), nil)
	if !m.ticketSpent("e", 1, m.now) || m.ticketSpent("e", 2, m.now) {
		t.Fatal("only the released ticket is spent")
	}
}

func TestCapacityChange(t *testing.T) {
	m := open(t, store.ModeInventory, 3)
	m.apply(take("a", 1, "a1"), t0)
	m.apply(take("b", 2, "b1"), t0)
	resize := func(n int, at time.Time) error {
		return m.apply(command{Op: opPatch, Event: "e", Patch: &store.Patch{Capacity: &n}}, at).err
	}
	var ce *store.CapacityError
	if err := resize(1, t0); !errors.As(err, &ce) || ce.Min != 2 {
		t.Fatalf("got %v", err)
	}
	if err := resize(1, t0.Add(70*time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := resize(2, t0); err != nil {
		t.Fatal(err)
	}
	if r := m.rooms["e"]; r.free != 1 || len(r.held) != 1 {
		t.Fatalf("free=%d held=%d", r.free, len(r.held))
	}
}

// Random commands must keep slots accounted for, and replaying the log must
// give every API the same answers.
func TestReplayIsDeterministicAndNeverOversells(t *testing.T) {
	a, b := open(t, store.ModeInventory, 20), open(t, store.ModeInventory, 20)
	rng := rand.New(rand.NewPCG(1, 2))
	at := t0
	for i := range 20000 {
		at = at.Add(time.Duration(rng.IntN(500)) * time.Millisecond)
		no := rng.Int64N(120)
		c := take(fmt.Sprint("u", no%60), no, fmt.Sprint("c", i))
		switch rng.IntN(10) {
		case 0:
			c = command{Op: opConfirm, Claim: fmt.Sprint("c", rng.IntN(i+1))}
			if rng.IntN(20) > 0 {
				c.Op = opRelease
			}
		case 1:
			n := 15 + rng.IntN(10)
			c = command{Op: opPatch, Event: "e", Patch: &store.Patch{Capacity: &n}}
		case 2:
			c = command{Op: opServe, Event: "e", No: 120, Issued: 120}
		}
		x, y := a.apply(c, at), b.apply(c, at)
		if x.claim != y.claim || fmt.Sprint(x.event) != fmt.Sprint(y.event) || fmt.Sprint(x.err) != fmt.Sprint(y.err) {
			t.Fatalf("diverged at %d: %v and %v", i, x, y)
		}
		r := a.rooms["e"]
		if r.free < 0 || r.free+len(r.owner) != r.event.Capacity {
			t.Fatalf("at %d: free=%d used=%d capacity=%d", i, r.free, len(r.owner), r.event.Capacity)
		}
	}
}
