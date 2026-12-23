package httpapi

import (
	"context"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/dbphx/my-wr/internal/store"
)

const (
	cursorTTL     = 250 * time.Millisecond
	cursorTimeout = 300 * time.Millisecond
)

// cursors reads called numbers from Redis, at most once per event and TTL
// however many requests arrive.
type cursors struct {
	read  func(context.Context, string) (int64, error)
	group singleflight.Group
	mu    sync.Mutex
	last  map[string]cursor
}

type cursor struct {
	n  int64
	at time.Time
}

// serving returns the highest number known to be called. A failing or emptied
// Redis falls back to the Postgres snapshot, so the queue never moves back.
func (c *cursors) serving(e store.Event) int64 {
	c.mu.Lock()
	got, ok := c.last[e.ID]
	c.mu.Unlock()
	if !ok || time.Since(got.at) >= cursorTTL {
		v, _, _ := c.group.Do(e.ID, func() (any, error) {
			// Shared by many requests, so it does not end with any one of them.
			ctx, cancel := context.WithTimeout(context.Background(), cursorTimeout)
			defer cancel()
			n, _ := c.read(ctx, e.ID)
			c.mu.Lock()
			defer c.mu.Unlock()
			fresh := cursor{n: max(n, c.last[e.ID].n), at: time.Now()}
			c.last[e.ID] = fresh
			return fresh, nil
		})
		got = v.(cursor)
	}
	return max(got.n, e.Serving)
}

// keep forgets events that are no longer in the snapshot.
func (c *cursors) keep(events map[string]store.Event) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for id := range c.last {
		if _, ok := events[id]; !ok {
			delete(c.last, id)
		}
	}
}
