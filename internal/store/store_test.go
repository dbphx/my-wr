package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dbphx/my-wr/internal/testenv"
)

var ctx = context.Background()

func open(t *testing.T) *Store {
	t.Helper()
	s, err := Open(ctx, testenv.Database(t, "wr_store"), 40)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	return s
}

func newEvent(t *testing.T, s *Store, mode string, capacity int, called int64) string {
	t.Helper()
	id := testenv.EventID()
	if err := s.CreateEvent(ctx, NewEvent{ID: id, Mode: mode, Capacity: capacity, Rate: 100, HoldSeconds: 60}); err != nil {
		t.Fatal(err)
	}
	open := StateOpen
	if _, err := s.UpdateEvent(ctx, id, Patch{State: &open}); err != nil {
		t.Fatal(err)
	}
	s.exec(t, `UPDATE events SET serving=$2, issued=$2, ceiling=$2 WHERE id=$1`, id, called)
	// Tests share a database; closing keeps ActiveEvents small for others.
	t.Cleanup(func() { s.pool.Exec(ctx, `UPDATE events SET state='closed' WHERE id=$1`, id) })
	return id
}

func (s *Store) exec(t *testing.T, q string, args ...any) {
	t.Helper()
	if _, err := s.pool.Exec(ctx, q, args...); err != nil {
		t.Fatal(err)
	}
}

func (s *Store) expire(t *testing.T, claim string, ago time.Duration) {
	t.Helper()
	s.exec(t, `UPDATE slots SET expires_at=now()-$2::interval WHERE claim_id=$1`, claim, ago.String())
}

func TestClaimNeverExceedsCapacity(t *testing.T) {
	for _, mode := range []string{ModeInventory, ModeSession} {
		t.Run(mode, func(t *testing.T) {
			s := open(t)
			ev := newEvent(t, s, mode, 100, 2000)
			var won atomic.Int64
			var wg sync.WaitGroup
			for i := 1; i <= 2000; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					_, err := s.Claim(ctx, ev, fmt.Sprint("u", i), int64(i))
					switch {
					case err == nil:
						won.Add(1)
					case !errors.Is(err, ErrNoSlot):
						t.Errorf("claim %d: %v", i, err)
					}
				}()
			}
			wg.Wait()
			// SKIP LOCKED may turn a late claimer away while slots are locked, never over-grant.
			for i := 1; i <= 2000 && won.Load() < 100; i++ {
				if _, err := s.Claim(ctx, ev, fmt.Sprint("late", i), int64(i)); err == nil {
					won.Add(1)
				}
			}
			var used int
			s.pool.QueryRow(ctx, `SELECT count(*) FROM slots WHERE event_id=$1 AND state='held'`, ev).Scan(&used)
			if won.Load() != 100 || used != 100 {
				t.Fatalf("won %d, held %d, want 100", won.Load(), used)
			}
		})
	}
}

func TestOneSlotPerUserAcrossTickets(t *testing.T) {
	s := open(t)
	ev := newEvent(t, s, ModeInventory, 50, 100)
	ids := sync.Map{}
	var wg sync.WaitGroup
	for i := 1; i <= 40; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := s.Claim(ctx, ev, "same", int64(i%2+1))
			if err != nil {
				t.Error(err)
				return
			}
			ids.Store(c.ID, true)
		}()
	}
	wg.Wait()
	n := 0
	ids.Range(func(any, any) bool { n++; return true })
	if n != 1 {
		t.Fatalf("user got %d claims", n)
	}
}

func TestClaimRejections(t *testing.T) {
	s := open(t)
	ev := newEvent(t, s, ModeInventory, 1, 5)
	if _, err := s.Claim(ctx, ev, "u", 6); !errors.Is(err, ErrNotCalled) {
		t.Fatalf("uncalled: %v", err)
	}
	if _, err := s.Claim(ctx, "missing", "u", 1); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing: %v", err)
	}
	paused := StatePaused
	s.UpdateEvent(ctx, ev, Patch{State: &paused})
	if _, err := s.Claim(ctx, ev, "u", 1); !errors.Is(err, ErrNotOpen) {
		t.Fatalf("paused: %v", err)
	}
}

func TestExpiryGraceAndReclaim(t *testing.T) {
	s := open(t)
	ev := newEvent(t, s, ModeInventory, 1, 10)
	c, err := s.Claim(ctx, ev, "a", 1)
	if err != nil {
		t.Fatal(err)
	}
	s.expire(t, c.ID, 2*time.Second)
	if _, err := s.Claim(ctx, ev, "b", 2); !errors.Is(err, ErrNoSlot) {
		t.Fatalf("slot reused inside the grace period: %v", err)
	}
	if _, err := s.Claim(ctx, ev, "a", 1); !errors.Is(err, ErrExpired) {
		t.Fatalf("expired ticket reused: %v", err)
	}
	if spent, err := s.TicketSpent(ctx, ev, 1); err != nil || !spent {
		t.Fatalf("spent=%v err=%v", spent, err)
	}
	s.expire(t, c.ID, 6*time.Second)
	if free, _, err := s.Supply(ctx, ev, 10, time.Minute); err != nil || free != 1 {
		t.Fatalf("free=%d err=%v, expired slot must count as supply", free, err)
	}
	if _, err := s.Claim(ctx, ev, "b", 2); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Confirm(ctx, c.ID); !errors.Is(err, ErrExpired) {
		t.Fatalf("confirm after slot moved on: %v", err)
	}
}

func TestConfirm(t *testing.T) {
	s := open(t)
	ev := newEvent(t, s, ModeInventory, 1, 10)
	c, _ := s.Claim(ctx, ev, "a", 1)
	s.expire(t, c.ID, time.Minute) // late but slot not reassigned: accepted
	for range 2 {
		if got, err := s.Confirm(ctx, c.ID); err != nil || got.State != "confirmed" {
			t.Fatalf("%+v %v", got, err)
		}
	}
	if _, err := s.Release(ctx, c.ID); !errors.Is(err, ErrAlreadyConfirmed) {
		t.Fatalf("release confirmed: %v", err)
	}
	if _, err := s.Claim(ctx, ev, "a", 3); !errors.Is(err, ErrAlreadyConfirmed) {
		t.Fatalf("second purchase: %v", err)
	}
	if _, err := s.Claim(ctx, ev, "b", 2); !errors.Is(err, ErrSoldOut) {
		t.Fatalf("sold out: %v", err)
	}
	if _, err := s.Heartbeat(ctx, c.ID); !errors.Is(err, ErrWrongMode) {
		t.Fatalf("heartbeat in inventory: %v", err)
	}
}

func TestConfirmRacesReclaim(t *testing.T) {
	s := open(t)
	for i := range 40 {
		ev := newEvent(t, s, ModeInventory, 1, 10)
		c, _ := s.Claim(ctx, ev, "a", 1)
		s.expire(t, c.ID, time.Minute)
		var confirmErr, claimErr error
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); _, confirmErr = s.Confirm(ctx, c.ID) }()
		go func() { defer wg.Done(); _, claimErr = s.Claim(ctx, ev, "b", 2) }()
		wg.Wait()
		if confirmErr == nil && claimErr == nil {
			t.Fatalf("round %d: both users own the slot", i)
		}
		if confirmErr != nil && claimErr != nil {
			t.Fatalf("round %d: nobody owns it: %v / %v", i, confirmErr, claimErr)
		}
	}
}

func TestSessionHeartbeatAndRelease(t *testing.T) {
	s := open(t)
	ev := newEvent(t, s, ModeSession, 1, 10)
	c, _ := s.Claim(ctx, ev, "a", 1)
	s.exec(t, `UPDATE slots SET expires_at=now()+interval '1 second' WHERE claim_id=$1`, c.ID)
	hb, err := s.Heartbeat(ctx, c.ID)
	if err != nil || time.Until(hb.ExpiresAt) < 50*time.Second {
		t.Fatalf("%+v %v", hb, err)
	}
	if _, err := s.Confirm(ctx, c.ID); !errors.Is(err, ErrWrongMode) {
		t.Fatalf("confirm in session: %v", err)
	}
	for range 2 {
		if _, err := s.Release(ctx, c.ID); err != nil {
			t.Fatal(err)
		}
	}
	b, err := s.Claim(ctx, ev, "b", 2)
	if err != nil {
		t.Fatal(err)
	}
	s.expire(t, b.ID, time.Second)
	if _, err := s.Heartbeat(ctx, b.ID); !errors.Is(err, ErrExpired) {
		t.Fatalf("heartbeat after expiry: %v", err)
	}
	// The same user coming back with a new number gets the slot straight away.
	if _, err := s.Claim(ctx, ev, "b", 3); err != nil {
		t.Fatal(err)
	}
}

func TestCapacityChange(t *testing.T) {
	s := open(t)
	ev := newEvent(t, s, ModeInventory, 5, 10)
	for i := 1; i <= 3; i++ {
		if _, err := s.Claim(ctx, ev, fmt.Sprint(i), int64(i)); err != nil {
			t.Fatal(err)
		}
	}
	two, three, ten := 2, 3, 10
	var ce *CapacityError
	if _, err := s.UpdateEvent(ctx, ev, Patch{Capacity: &two}); !errors.As(err, &ce) || ce.Min != 3 {
		t.Fatalf("got %v", err)
	}
	for _, n := range []int{three, ten} {
		if e, err := s.UpdateEvent(ctx, ev, Patch{Capacity: &n}); err != nil || e.Capacity != n {
			t.Fatalf("%+v %v", e, err)
		}
	}
	var rows int
	s.pool.QueryRow(ctx, `SELECT count(*) FROM slots WHERE event_id=$1`, ev).Scan(&rows)
	if rows != 10 {
		t.Fatalf("rows=%d", rows)
	}
}

func TestStateTransitions(t *testing.T) {
	s := open(t)
	ev := newEvent(t, s, ModeInventory, 1, 0)
	closed, open := StateClosed, StateOpen
	if _, err := s.UpdateEvent(ctx, ev, Patch{State: &closed}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.UpdateEvent(ctx, ev, Patch{State: &open}); !errors.Is(err, ErrBadTransition) {
		t.Fatalf("reopened a closed event: %v", err)
	}
}

func TestEpochRangesAreDisjoint(t *testing.T) {
	s := open(t)
	ev := newEvent(t, s, ModeInventory, 1, 0)
	var mu sync.Mutex
	var got []Epoch
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			e, err := s.BeginEpoch(ctx, ev, 0, 100)
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			got = append(got, e)
			mu.Unlock()
		}()
	}
	wg.Wait()
	bases := map[int64]bool{}
	for _, e := range got {
		if bases[e.Base] || e.Ceiling-e.Base != 100 {
			t.Fatalf("overlap: %+v", e)
		}
		bases[e.Base] = true
	}
	last, _ := s.GetEvent(ctx, ev)
	if _, err := s.ExtendCeiling(ctx, ev, last.Epoch-1, last.Ceiling, 100); err == nil {
		t.Fatal("stale epoch extended the ceiling")
	}
	c, err := s.ExtendCeiling(ctx, ev, last.Epoch, last.Ceiling, 100)
	if err != nil || c != last.Ceiling+100 {
		t.Fatalf("%d %v", c, err)
	}
}

func TestRepeatedRecoveryMergesGaps(t *testing.T) {
	s := open(t)
	ev := newEvent(t, s, ModeInventory, 1, 0)
	for range 4 {
		if _, err := s.BeginEpoch(ctx, ev, 0, 10); err != nil {
			t.Fatal(err)
		}
	}
	if e, _ := s.GetEvent(ctx, ev); len(e.Gaps) != 1 || e.Gaps[0] != (Gap{From: 0, To: 30}) {
		t.Fatalf("%+v", e.Gaps)
	}
}

func TestSnapshotReportsSoldOut(t *testing.T) {
	s := open(t)
	ev := newEvent(t, s, ModeInventory, 1, 10)
	soldOut := func() bool {
		all, err := s.Snapshot(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return all[ev].SoldOut
	}
	c, _ := s.Claim(ctx, ev, "a", 1)
	if soldOut() {
		t.Fatal("a held slot can still come back")
	}
	s.Confirm(ctx, c.ID)
	if !soldOut() {
		t.Fatal("want sold out")
	}
}

func TestEpochRecordsGapAndProgressIsMonotonic(t *testing.T) {
	s := open(t)
	ev := newEvent(t, s, ModeInventory, 1, 0)
	e1, _ := s.BeginEpoch(ctx, ev, 0, 1000)
	if err := s.Progress(ctx, ev, e1.Epoch, 40, 30); err != nil {
		t.Fatal(err)
	}
	s.Progress(ctx, ev, e1.Epoch, 10, 5)
	got, _ := s.GetEvent(ctx, ev)
	if got.Serving != 30 || got.Issued != 40 {
		t.Fatalf("went backwards: %+v", got)
	}
	e2, _ := s.BeginEpoch(ctx, ev, 45, 1000)
	got, _ = s.GetEvent(ctx, ev)
	if e2.Base != 1000 || got.Issued != 1000 || len(got.Gaps) != 1 || got.Gaps[0] != (Gap{From: 45, To: 1000}) {
		t.Fatalf("%+v %+v", e2, got)
	}
	if err := s.Progress(ctx, ev, e1.Epoch, 9999, 31); err == nil {
		t.Fatal("stale epoch progressed")
	}
}

// Release starts while a confirm is still uncommitted and must see its outcome.
func TestReleaseDuringConfirmReportsConfirmed(t *testing.T) {
	s := open(t)
	ev := newEvent(t, s, ModeInventory, 1, 10)
	c, _ := s.Claim(ctx, ev, "a", 1)
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `UPDATE slots SET state='confirmed', expires_at=NULL WHERE claim_id=$1`, c.ID); err != nil {
		t.Fatal(err)
	}
	done := make(chan error)
	go func() { _, err := s.Release(ctx, c.ID); done <- err }()
	time.Sleep(300 * time.Millisecond) // let Release block on the row
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, ErrAlreadyConfirmed) {
		t.Fatalf("release returned %v for a confirmed slot", err)
	}
	if _, err := s.Release(ctx, c.ID); !errors.Is(err, ErrAlreadyConfirmed) {
		t.Fatalf("retry returned %v", err)
	}
}

// Without keepalives a vanished leader would keep its lock for hours.
func TestServerDropsVanishedClients(t *testing.T) {
	s := open(t)
	for _, k := range []string{"tcp_keepalives_idle", "tcp_keepalives_interval", "tcp_keepalives_count", "tcp_user_timeout"} {
		var v string
		var src string
		if err := s.pool.QueryRow(ctx, `SELECT setting, source FROM pg_settings WHERE name=$1`, k).Scan(&v, &src); err != nil || src != "client" {
			t.Errorf("%s=%s from %s (%v)", k, v, src, err)
		}
	}
}

func TestCapacityReductionRemovesAbandonedHolds(t *testing.T) {
	s := open(t)
	ev := newEvent(t, s, ModeInventory, 3, 10)
	a, _ := s.Claim(ctx, ev, "a", 1)
	s.Claim(ctx, ev, "b", 2)
	s.expire(t, a.ID, time.Minute)
	one := 1
	if e, err := s.UpdateEvent(ctx, ev, Patch{Capacity: &one}); err != nil || e.Capacity != 1 {
		t.Fatalf("%+v %v", e, err)
	}
	var user string
	s.pool.QueryRow(ctx, `SELECT user_id FROM slots WHERE event_id=$1`, ev).Scan(&user)
	if user != "b" {
		t.Fatalf("kept slot of %q", user)
	}
}

// Planner statistics of a new event say every slot is free; per-claim work must
// still not grow with the number of held slots.
func TestConfirmDoesNotScanHeldSlots(t *testing.T) {
	s := open(t)
	ev := newEvent(t, s, ModeInventory, 5000, 10)
	s.exec(t, `ANALYZE slots`)
	c, err := s.Claim(ctx, ev, "a", 1)
	if err != nil {
		t.Fatal(err)
	}
	s.exec(t, `UPDATE slots SET state='held', user_id='x'||id, claim_id=gen_random_uuid(), expires_at=now()+interval '1 hour'
		WHERE event_id=$1 AND state='free'`, ev)
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	var plan string
	rows, _ := conn.Query(ctx, `EXPLAIN SELECT 1 FROM slots WHERE id=1 AND claim_id=$1::uuid AND `+isHeld, c.ID)
	for rows.Next() {
		var line string
		rows.Scan(&line)
		plan += line + "\n"
	}
	if err := rows.Err(); err != nil || !strings.Contains(plan, "slots_pkey") {
		t.Fatalf("%v\n%s", err, plan)
	}
}
