package store

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dbphx/my-wr/internal/testenv"
)

// limited sets the shared limits for one test. Other tests leave open events
// behind, so those are closed first.
func limited(t *testing.T, s *Store, l Limits) {
	t.Helper()
	s.exec(t, `UPDATE events SET state='closed'`)
	s.exec(t, `UPDATE slots SET state='free', user_id=NULL, claim_id=NULL, expires_at=NULL WHERE state='held'`)
	if err := s.SetLimits(ctx, l); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.pool.Exec(ctx, `UPDATE system_limits SET max_inside=0, max_rate=0`) })
}

func sale(t *testing.T, s *Store, mode string, capacity int) string {
	t.Helper()
	id := testenv.EventID()
	if err := s.CreateEvent(ctx, NewEvent{ID: id, Mode: mode, Capacity: capacity, Rate: 100, HoldSeconds: 60}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.pool.Exec(ctx, `UPDATE events SET state='closed' WHERE id=$1`, id) })
	return id
}

func (s *Store) move(id, state string) error {
	_, err := s.UpdateEvent(ctx, id, Patch{State: &state})
	return err
}

func (s *Store) resize(id string, n int) error {
	_, err := s.UpdateEvent(ctx, id, Patch{Capacity: &n})
	return err
}

func wantLimit(t *testing.T, err error, needed int) {
	t.Helper()
	var le *LimitError
	if !errors.As(err, &le) || le.Needed != needed {
		t.Fatalf("got %v, want a limit error needing %d", err, needed)
	}
}

func TestSalesShareTheSystemLimit(t *testing.T) {
	s := open(t)
	limited(t, s, Limits{MaxInside: 100})
	a, b := sale(t, s, ModeSession, 70), sale(t, s, ModeSession, 40)
	if err := s.move(a, StateOpen); err != nil {
		t.Fatal(err)
	}
	wantLimit(t, s.move(b, StateQueueing), 110) // found before the sale opens, not at the opening
	if err := s.resize(b, 30); err != nil {
		t.Fatal(err)
	}
	if err := s.move(b, StateQueueing); err != nil {
		t.Fatal(err)
	}
	wantLimit(t, s.resize(b, 31), 101)
	wantLimit(t, s.SetLimits(ctx, Limits{MaxInside: 99}), 100)
	if err := s.resize(a, 60); err != nil {
		t.Fatal(err)
	}
	if err := s.resize(b, 40); err != nil {
		t.Fatal(err)
	}
	// Stock is not people inside.
	if err := s.move(sale(t, s, ModeInventory, 5000), StateOpen); err != nil {
		t.Fatal(err)
	}
	// Changes that need no room work even when the system is full.
	if err := s.move(a, StatePaused); err != nil {
		t.Fatal(err)
	}
}

func TestClosedSaleKeepsPlacesUntilPeopleLeave(t *testing.T) {
	s := open(t)
	limited(t, s, Limits{MaxInside: 10})
	a, b := sale(t, s, ModeSession, 10), sale(t, s, ModeSession, 10)
	if err := s.move(a, StateOpen); err != nil {
		t.Fatal(err)
	}
	s.exec(t, `UPDATE events SET serving=5, issued=5, ceiling=5 WHERE id=$1`, a)
	c, err := s.Claim(ctx, a, "u1", 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.move(a, StateClosed); err != nil {
		t.Fatal(err)
	}
	wantLimit(t, s.move(b, StateOpen), 20) // a claim may still be committing
	s.exec(t, `UPDATE events SET closed_at=now()-interval '11 seconds' WHERE id=$1`, a)
	wantLimit(t, s.move(b, StateOpen), 11)
	if _, err := s.Release(ctx, c.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.move(b, StateOpen); err != nil {
		t.Fatal(err)
	}
}

func TestSystemLimitHoldsWhenSalesOpenTogether(t *testing.T) {
	s := open(t)
	limited(t, s, Limits{MaxInside: 50})
	var opened atomic.Int64
	var wg sync.WaitGroup
	for range 20 {
		id := sale(t, s, ModeSession, 10)
		wg.Go(func() {
			if s.move(id, StateOpen) == nil {
				opened.Add(1)
			}
		})
	}
	wg.Wait()
	if opened.Load() != 5 {
		t.Fatalf("%d sales of 10 opened under a limit of 50", opened.Load())
	}
}

// turn makes a sale whose clock starts at the call, with number 1 called ago.
func turn(t *testing.T, s *Store, ago time.Duration) string {
	t.Helper()
	id := newEvent(t, s, ModeSession, 10, 0)
	yes := true
	if _, err := s.UpdateEvent(ctx, id, Patch{FixedTurn: &yes}); err != nil {
		t.Fatal(err)
	}
	s.exec(t, `UPDATE events SET ceiling=100 WHERE id=$1`, id)
	for no := int64(1); no <= 2; no++ { // 1 is called earlier than 2
		if err := s.Progress(ctx, id, 0, 10, no); err != nil {
			t.Fatal(err)
		}
	}
	s.exec(t, `UPDATE calls SET at=now()-$2::interval WHERE event_id=$1 AND to_no=1`, id, ago.String())
	return id
}

func TestFixedTurnStartsAtTheCall(t *testing.T) {
	s := open(t)
	id := turn(t, s, 40*time.Second)
	c, err := s.Claim(ctx, id, "a", 1)
	if err != nil {
		t.Fatal(err)
	}
	if left := time.Until(c.ExpiresAt); left < 15*time.Second || left > 21*time.Second {
		t.Fatalf("%v left of a 60s turn that began 40s ago", left)
	}
	if again, err := s.Claim(ctx, id, "a", 1); err != nil || !again.ExpiresAt.Equal(c.ExpiresAt) {
		t.Fatalf("repeat changed the turn: %+v %v", again, err)
	}
	if _, err := s.Heartbeat(ctx, c.ID); !errors.Is(err, ErrFixedTurn) {
		t.Fatalf("turn extended: %v", err)
	}
	if c, err = s.Claim(ctx, id, "b", 2); err != nil || time.Until(c.ExpiresAt) < 50*time.Second {
		t.Fatalf("number 2 was called just now: %+v %v", c, err)
	}
}

func TestMissedTurnIsOver(t *testing.T) {
	s := open(t)
	id := turn(t, s, 61*time.Second)
	if _, err := s.Claim(ctx, id, "a", 1); !errors.Is(err, ErrExpired) {
		t.Fatalf("got %v", err)
	}
	for no, want := range map[int64]bool{1: true, 2: false, 3: false} { // 3 is not called yet
		if spent, err := s.TicketSpent(ctx, id, no); err != nil || spent != want {
			t.Fatalf("number %d spent=%v %v", no, spent, err)
		}
	}
	// Without the setting a late person may still enter.
	no := false
	if _, err := s.UpdateEvent(ctx, id, Patch{FixedTurn: &no}); err != nil {
		t.Fatal(err)
	}
	if spent, _ := s.TicketSpent(ctx, id, 1); spent {
		t.Fatal("spent without a fixed turn")
	}
	if _, err := s.Claim(ctx, id, "a", 1); err != nil {
		t.Fatal(err)
	}
}
