package queue

import (
	"context"
	"fmt"
	"sync"
	"time"
)

const (
	maxBatch     = 500
	batchDelay   = 2 * time.Millisecond
	maxPending   = 20000
	maxInFlight  = 4
	batchTimeout = 2 * time.Second
	batcherIdle  = time.Minute
)

type result struct {
	no  int64
	err error
}

type request struct {
	user    string
	replace int64
	reply   chan result // buffered, so an abandoned request never blocks a batch
}

type batcher struct {
	event string
	in    chan request
	slots chan struct{} // limits batches in flight
}

// Batcher groups joins of one event so many people cost one round trip.
type Batcher struct {
	// run gets user1, replace1, user2, replace2, ... and returns one number per
	// user, 0 when none is left.
	run func(ctx context.Context, event string, args []any) ([]int64, error)

	mu       sync.Mutex
	closed   bool
	batchers map[string]*batcher
}

func NewBatcher(run func(ctx context.Context, event string, args []any) ([]int64, error)) *Batcher {
	return &Batcher{run: run, batchers: map[string]*batcher{}}
}

// Join returns the user's number, issuing one if needed. When the user's
// current number equals replace, it is swapped for a new one.
func (q *Batcher) Join(ctx context.Context, event, user string, replace int64) (int64, error) {
	r := request{user: user, replace: replace, reply: make(chan result, 1)}
	if err := q.enqueue(event, r); err != nil {
		return 0, err
	}
	select {
	case res := <-r.reply:
		return res.no, res.err
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

func (q *Batcher) enqueue(event string, r request) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return ErrClosed
	}
	b := q.batchers[event]
	if b == nil {
		b = &batcher{event: event, in: make(chan request, maxPending), slots: make(chan struct{}, maxInFlight)}
		q.batchers[event] = b
		go q.loop(b)
	}
	select {
	case b.in <- r:
		return nil
	default:
		return ErrOverloaded
	}
}

// Close rejects new requests and lets queued ones finish.
func (q *Batcher) Close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return
	}
	q.closed = true
	for _, b := range q.batchers {
		close(b.in)
	}
}

func (q *Batcher) loop(b *batcher) {
	idle := time.NewTimer(batcherIdle)
	defer idle.Stop()
	for {
		idle.Reset(batcherIdle)
		var first request
		var ok bool
		select {
		case first, ok = <-b.in:
			if !ok {
				return
			}
		case <-idle.C:
			if q.retire(b) {
				return
			}
			continue
		}
		batch := collect(b.in, first)
		b.slots <- struct{}{}
		go func() {
			defer func() { <-b.slots }()
			q.flush(b.event, batch)
		}()
	}
}

// retire drops an idle batcher unless a request slipped in.
func (q *Batcher) retire(b *batcher) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed || len(b.in) > 0 {
		return false
	}
	delete(q.batchers, b.event)
	return true
}

func collect(in <-chan request, first request) []request {
	batch := []request{first}
	timer := time.NewTimer(batchDelay)
	defer timer.Stop()
	for len(batch) < maxBatch {
		select {
		case r, ok := <-in:
			if !ok {
				return batch
			}
			batch = append(batch, r)
		case <-timer.C:
			return batch
		}
	}
	return batch
}

func (q *Batcher) flush(event string, batch []request) {
	args := make([]any, 0, 2*len(batch))
	for _, r := range batch {
		args = append(args, r.user, r.replace)
	}
	ctx, cancel := context.WithTimeout(context.Background(), batchTimeout)
	defer cancel()
	nums, err := q.run(ctx, event, args)
	if err == nil && len(nums) != len(batch) {
		err = fmt.Errorf("got %d numbers for %d users", len(nums), len(batch))
	}
	for i, r := range batch {
		switch {
		case err != nil:
			r.reply <- result{err: err}
		case nums[i] == 0:
			r.reply <- result{err: ErrExhausted}
		default:
			r.reply <- result{no: nums[i]}
		}
	}
}
