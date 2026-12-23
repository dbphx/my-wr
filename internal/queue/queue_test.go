package queue

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/dbphx/my-wr/internal/testenv"
)

var ctx = context.Background()

func client(t *testing.T, key string) *redis.Client {
	t.Helper()
	c := redis.NewClient(&redis.Options{Addr: testenv.Must(t, key), MaxRetries: -1})
	t.Cleanup(func() { c.Close() })
	return c
}

func joinMany(t *testing.T, q *Queue, ev, prefix string, n int, seen map[int64]string) {
	t.Helper()
	var mu sync.Mutex
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			u := fmt.Sprint(prefix, i)
			no, err := q.Join(ctx, ev, u, 0)
			if err != nil {
				t.Errorf("join: %v", err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			if prev, dup := seen[no]; dup {
				t.Errorf("number %d given to %s and %s", no, prev, u)
			}
			seen[no] = u
		}()
	}
	wg.Wait()
}

func TestJoinIssuesUniqueNumbers(t *testing.T) {
	q := New(client(t, "TEST_REDIS_A"), 0)
	defer q.Close()
	ev := testenv.EventID()
	if _, err := q.Join(ctx, ev, "early", 0); !errors.Is(err, ErrRecovering) {
		t.Fatalf("join before install: %v", err)
	}
	if err := q.Install(ctx, ev, 1, 0, 100000); err != nil {
		t.Fatal(err)
	}
	seen := map[int64]string{}
	joinMany(t, q, ev, "u", 5000, seen)
	for i := int64(1); i <= 5000; i++ {
		if seen[i] == "" {
			t.Fatalf("number %d missing", i)
		}
	}
	for no, u := range map[int64]string{1: seen[1], 5000: seen[5000]} {
		if got, err := q.Join(ctx, ev, u, 0); err != nil || got != no {
			t.Fatalf("rejoin %s: %d %v, want %d", u, got, err, no)
		}
	}
}

func TestReplaceOnlyMatchingNumber(t *testing.T) {
	q := New(client(t, "TEST_REDIS_A"), 0)
	defer q.Close()
	ev := testenv.EventID()
	q.Install(ctx, ev, 1, 0, 100)
	q.Join(ctx, ev, "a", 0)
	for range 2 { // a retried replacement must not burn another number
		if n, err := q.Join(ctx, ev, "a", 1); err != nil || n != 2 {
			t.Fatalf("%d %v", n, err)
		}
	}
}

func TestCeiling(t *testing.T) {
	q := New(client(t, "TEST_REDIS_A"), 0)
	defer q.Close()
	ev := testenv.EventID()
	q.Install(ctx, ev, 1, 0, 2)
	q.Join(ctx, ev, "a", 0)
	q.Join(ctx, ev, "b", 0)
	if _, err := q.Join(ctx, ev, "c", 0); !errors.Is(err, ErrExhausted) {
		t.Fatalf("got %v", err)
	}
	if n, err := q.Join(ctx, ev, "a", 0); err != nil || n != 1 {
		t.Fatalf("existing user at the ceiling: %d %v", n, err)
	}
	if err := q.Extend(ctx, ev, 2, 10); err == nil {
		t.Fatal("extended with the wrong epoch")
	}
	if err := q.Extend(ctx, ev, 1, 10); err != nil {
		t.Fatal(err)
	}
	if n, err := q.Join(ctx, ev, "c", 0); err != nil || n != 3 {
		t.Fatalf("%d %v", n, err)
	}
}

func TestStaleInstallRejected(t *testing.T) {
	q := New(client(t, "TEST_REDIS_A"), 0)
	defer q.Close()
	ev := testenv.EventID()
	q.Install(ctx, ev, 6, 200, 300)
	for _, e := range []int64{5, 6} {
		if err := q.Install(ctx, ev, e, 100, 200); err == nil {
			t.Fatalf("install of epoch %d accepted", e)
		}
	}
	if n, _ := q.Join(ctx, ev, "a", 0); n != 201 {
		t.Fatalf("got %d", n)
	}
}

func promote(t *testing.T, c *redis.Client) {
	t.Helper()
	if err := c.SlaveOf(ctx, "NO", "ONE").Err(); err != nil {
		t.Fatal(err)
	}
}

func follow(t *testing.T, c *redis.Client, host string) {
	t.Helper()
	if err := c.SlaveOf(ctx, host, "6379").Err(); err != nil {
		t.Fatal(err)
	}
	for range 100 {
		role, err := c.Do(ctx, "ROLE").Slice()
		if err == nil && len(role) > 3 && role[0] == "slave" && role[3] == "connected" {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("replica never connected")
}

// A issues numbers B never receives; B is promoted, A rejoins under B with
// B's older data and is promoted again, all before any recovery has run.
func TestDoubleFailoverNeverDuplicates(t *testing.T) {
	// Database servers are shared with other tests in this package only; the
	// flows below touch just this event's keys.
	a, b := client(t, "TEST_REDIS_A"), client(t, "TEST_REDIS_B")
	t.Cleanup(func() { a.SlaveOf(ctx, "NO", "ONE"); b.SlaveOf(ctx, "NO", "ONE") })
	promote(t, a)
	follow(t, b, "redis-a")
	qa, qb := New(a, 1), New(b, 0)
	defer qa.Close()
	defer qb.Close()
	ev := testenv.EventID()
	if err := qa.Install(ctx, ev, 1, 0, 1000); err != nil {
		t.Fatal(err)
	}
	seen := map[int64]string{}
	joinMany(t, qa, ev, "first", 90, seen)
	promote(t, b)
	joinMany(t, qa, ev, "lost", 10, seen) // old master still running
	if _, err := qb.Join(ctx, ev, "x", 0); !errors.Is(err, ErrRecovering) {
		t.Fatalf("promoted replica issued: %v", err)
	}
	follow(t, a, "redis-b")
	promote(t, a)
	if _, err := qa.Join(ctx, ev, "x", 0); !errors.Is(err, ErrRecovering) {
		t.Fatalf("re-promoted master issued: %v", err)
	}
	m, err := qa.Meta(ctx, ev)
	if err != nil || m.Valid || m.Seq != 90 {
		t.Fatalf("%+v %v", m, err)
	}
	if err := qa.Install(ctx, ev, 2, 1000, 2000); err != nil {
		t.Fatal(err)
	}
	joinMany(t, qa, ev, "after", 50, seen)
}

func TestCursorNeverGoesBack(t *testing.T) {
	q := New(client(t, "TEST_REDIS_A"), 0)
	defer q.Close()
	ev := testenv.EventID()
	if n, err := q.Cursor(ctx, ev); err != nil || n != 0 {
		t.Fatalf("missing cursor: %d %v", n, err)
	}
	for _, step := range []struct{ set, want int64 }{{5, 5}, {3_000_000_123, 3_000_000_123}, {7, 3_000_000_123}} {
		if err := q.PublishCursor(ctx, ev, step.set); err != nil {
			t.Fatal(err)
		}
		if n, err := q.Cursor(ctx, ev); err != nil || n != step.want {
			t.Fatalf("after %d: %d %v, want %d", step.set, n, err, step.want)
		}
	}
}
