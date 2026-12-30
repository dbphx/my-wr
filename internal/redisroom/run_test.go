package redisroom

import (
	"testing"

	"github.com/dbphx/my-wr/internal/store"
)

func TestOnlyOneRoomCallsNumbers(t *testing.T) {
	e := setup(t, 10)
	e.joinAll(30)
	e.redis.Del(e.ctx, leaderKey)
	want(t, e.a.Tick(e.ctx), nil)
	want(t, e.b.Tick(e.ctx), nil)
	if !e.a.leading || e.b.leading {
		t.Fatalf("a=%v b=%v", e.a.leading, e.b.leading)
	}
	for _, r := range []*Room{e.a, e.b} {
		if n, err := r.Cursor(e.ctx, e.ev); err != nil || n != 10 {
			t.Fatalf("called %d, %v", n, err)
		}
	}
}

func TestNobodyIsCalledWhilePaused(t *testing.T) {
	e := setup(t, 10)
	e.joinAll(5)
	e.patch(store.Patch{State: ptr(store.StatePaused)})
	e.redis.Del(e.ctx, leaderKey)
	want(t, e.a.Tick(e.ctx), nil)
	if n := e.event().Serving; n != 0 {
		t.Fatalf("called %d", n)
	}
}

func TestServingNeverMovesBack(t *testing.T) {
	e := setup(t, 1)
	e.joinAll(6)
	for _, step := range []struct{ call, want int64 }{{5, 5}, {3, 5}, {100, 6}} { // only issued numbers are called
		want(t, e.a.serve(e.ctx, e.ev, step.call), nil)
		if n, err := e.b.Cursor(e.ctx, e.ev); err != nil || n != step.want {
			t.Fatalf("after calling %d the cursor is %d, %v", step.call, n, err)
		}
	}
}
