package controller

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dbphx/my-wr/internal/store"
	"github.com/dbphx/my-wr/internal/testenv"
)

func TestShare(t *testing.T) {
	for _, c := range []struct {
		want   []int
		budget int
		first  int
		out    []int
	}{
		{[]int{5, 5}, 20, 0, []int{5, 5}},
		{[]int{50, 50}, 20, 0, []int{10, 10}},
		{[]int{3, 50}, 20, 0, []int{3, 17}}, // what one does not need goes to the other
		{[]int{0, 50, 50, 2}, 20, 0, []int{0, 9, 9, 2}},
		{[]int{9, 9, 9}, 4, 0, []int{2, 1, 1}},
		{[]int{9, 9, 9}, 4, 1, []int{1, 2, 1}}, // the odd one moves on every second
		{[]int{9, 9}, 1, 1, []int{0, 1}},
		{nil, 20, 3, []int{}},
	} {
		if got := share(c.want, c.budget, c.first); !slices.Equal(got, c.out) {
			t.Errorf("share(%v, %d, %d) = %v, want %v", c.want, c.budget, c.first, got, c.out)
		}
	}
}

func TestSalesShareTheRate(t *testing.T) {
	s, q, _, first := setup(t)
	setState(t, s, first, store.StateClosed)
	evs := []string{testenv.EventID(), testenv.EventID(), testenv.EventID()}
	for _, ev := range evs {
		if err := s.CreateEvent(ctx, store.NewEvent{ID: ev, Mode: store.ModeSession, Capacity: 100, Rate: 100, HoldSeconds: 60}); err != nil {
			t.Fatal(err)
		}
		setState(t, s, ev, store.StateQueueing)
		t.Cleanup(func() { c := store.StateClosed; s.UpdateEvent(ctx, ev, store.Patch{State: &c}) })
	}
	if err := s.SetLimits(ctx, store.Limits{MaxRate: 20}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.SetLimits(ctx, store.Limits{}) })
	c := New(s, q, Config{Block: 1000, Window: 10 * time.Second})
	tick := func() (total int64, each []int64) {
		t.Helper()
		if err := c.Tick(ctx); err != nil {
			t.Fatal(err)
		}
		for _, ev := range evs {
			e, err := s.GetEvent(ctx, ev)
			if err != nil {
				t.Fatal(err)
			}
			total += e.Serving
			each = append(each, e.Serving)
		}
		return total, each
	}
	tick()
	join(t, q, evs[0], 0, 80)
	join(t, q, evs[1], 0, 80)
	join(t, q, evs[2], 0, 4) // a quiet sale does not hold back the others
	for _, ev := range evs {
		setState(t, s, ev, store.StateOpen)
	}
	for i := int64(1); i <= 3; i++ {
		if total, each := tick(); total != 20*i || each[2] != 4 {
			t.Fatalf("after %d ticks: %d called, %v", i, total, each)
		}
	}
	if err := s.SetLimits(ctx, store.Limits{}); err != nil {
		t.Fatal(err)
	}
	if total, _ := tick(); total != 164 {
		t.Fatalf("without a limit everyone fits: %d", total)
	}
}

// The shared rate holds within any second, also right after taking over.
func TestLeaderNeverCallsTwiceWithinASecond(t *testing.T) {
	s, q, _, ev := setup(t)
	n := 100
	if _, err := s.UpdateEvent(ctx, ev, store.Patch{Capacity: &n}); err != nil {
		t.Fatal(err)
	}
	if err := s.SetLimits(ctx, store.Limits{MaxRate: 5}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.SetLimits(ctx, store.Limits{}) })
	c := New(s, q, Config{Block: 1000, Window: 10 * time.Second})
	c.mustTick(t, s, ev)
	join(t, q, ev, 0, 60)
	setState(t, s, ev, store.StateOpen)
	run, stop := context.WithTimeout(ctx, 4500*time.Millisecond)
	defer stop()
	if err := c.Run(run); err != nil {
		t.Fatal(err)
	}
	conn, err := pgx.Connect(ctx, testenv.Database(t, "wr_controller"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	var calls int
	var closest time.Duration
	if err := conn.QueryRow(ctx, `SELECT count(*), min(gap) FROM (SELECT at - lag(at) OVER (ORDER BY to_no) AS gap
		FROM calls WHERE event_id=$1) x`, ev).Scan(&calls, &closest); err != nil {
		t.Fatal(err)
	}
	if calls < 3 || closest < 990*time.Millisecond {
		t.Fatalf("%d calls, closest %v apart", calls, closest)
	}
}
