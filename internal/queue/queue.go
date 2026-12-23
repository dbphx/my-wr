// Package queue hands out ticket numbers from Redis.
//
// A Redis server may only issue numbers from a range reserved for it in
// Postgres. Ownership is tied to run_id, which changes on restart, and
// master_replid, which changes on every promotion, so a server that may have
// lost writes refuses to issue until a new range is installed.
package queue

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

var (
	//go:embed join.lua
	joinScript string
	//go:embed install.lua
	installScript string
	//go:embed extend.lua
	extendScript string
	//go:embed meta.lua
	metaScript string
	//go:embed cursor.lua
	cursorScript string

	ErrRecovering = errors.New("queue is recovering")
	ErrExhausted  = errors.New("reserved numbers are used up")
	ErrOverloaded = errors.New("too many pending requests")
	ErrClosed     = errors.New("queue is closed")
)

const keyTTL = 7 * 24 * time.Hour

// Meta describes the queue as one Redis server sees it.
type Meta struct {
	Seq, Ceiling, Epoch int64
	Valid               bool // this server may issue numbers
}

type Queue struct {
	client   redis.UniversalClient
	replicas int

	// OnReplicationLag is called when a batch was not acknowledged by enough
	// replicas in time. Set it before the first Join.
	OnReplicationLag func()

	mu       sync.Mutex
	closed   bool
	batchers map[string]*batcher
}

// New returns a Queue. client must have retries disabled (MaxRetries: -1):
// running Install twice could reuse a range. waitReplicas is how many replicas
// should have a new number before it is returned.
func New(client redis.UniversalClient, waitReplicas int) *Queue {
	return &Queue{client: client, replicas: waitReplicas, batchers: map[string]*batcher{}, OnReplicationLag: func() {}}
}

func metaKey(event string) string   { return "wr:{" + event + "}:meta" }
func usersKey(event string) string  { return "wr:{" + event + "}:users" }
func cursorKey(event string) string { return "wr:{" + event + "}:cursor" }

func (q *Queue) Ping(ctx context.Context) error { return q.client.Ping(ctx).Err() }

// Meta reads the queue counters.
func (q *Queue) Meta(ctx context.Context, event string) (Meta, error) {
	cmd, err := q.eval(ctx, metaScript, event)
	if err != nil {
		return Meta{}, err
	}
	v, err := cmd.Int64Slice()
	if err != nil || len(v) != 4 {
		return Meta{}, fmt.Errorf("unexpected meta reply %v", v)
	}
	return Meta{Seq: v[0], Ceiling: v[1], Epoch: v[2], Valid: v[3] == 1}, nil
}

// Install makes the current server issue (base, ceiling]. Never repeat it with
// the same epoch: after an error, reserve a new one.
func (q *Queue) Install(ctx context.Context, event string, epoch, base, ceiling int64) error {
	_, err := q.eval(ctx, installScript, event, epoch, base, ceiling)
	return err
}

// Extend raises the ceiling of the current epoch. It is safe to repeat.
func (q *Queue) Extend(ctx context.Context, event string, epoch, ceiling int64) error {
	_, err := q.eval(ctx, extendScript, event, epoch, ceiling)
	return err
}

// Touch keeps an active event's keys from expiring; abandoned ones go after a week.
func (q *Queue) Touch(ctx context.Context, event string) error {
	node, err := q.node(ctx, metaKey(event))
	if err != nil {
		return err
	}
	pipe := node.Pipeline()
	pipe.Expire(ctx, metaKey(event), keyTTL)
	pipe.Expire(ctx, usersKey(event), keyTTL)
	_, err = pipe.Exec(ctx)
	return err
}

// PublishCursor copies the highest called number for cheap reads. The original
// is in Postgres, so a copy that is lost or behind is harmless.
func (q *Queue) PublishCursor(ctx context.Context, event string, serving int64) error {
	return q.client.Eval(ctx, cursorScript, []string{cursorKey(event)}, serving, int(keyTTL.Seconds())).Err()
}

// Cursor returns the published number, or 0 when there is none.
func (q *Queue) Cursor(ctx context.Context, event string) (int64, error) {
	n, err := q.client.Get(ctx, cursorKey(event)).Int64()
	if errors.Is(err, redis.Nil) {
		return 0, nil
	}
	return n, err
}

// eval runs a script exactly once, on the node owning the event. It bypasses
// ClusterClient, which would repeat a command after a network error.
func (q *Queue) eval(ctx context.Context, script, event string, args ...any) (*redis.Cmd, error) {
	node, err := q.node(ctx, metaKey(event))
	if err != nil {
		return nil, err
	}
	cmd := node.Eval(ctx, script, []string{metaKey(event)}, args...)
	if cmd.Err() != nil {
		q.reload(ctx)
	}
	return cmd, cmd.Err()
}

func (q *Queue) reload(ctx context.Context) {
	if c, ok := q.client.(*redis.ClusterClient); ok {
		c.ReloadState(ctx)
	}
}

// run executes one batch and waits for replication on the same connection.
func (q *Queue) run(ctx context.Context, event string, args []any) ([]int64, error) {
	node, err := q.node(ctx, metaKey(event))
	if err != nil {
		return nil, err
	}
	pipe := node.Pipeline()
	join := pipe.Eval(ctx, joinScript, []string{metaKey(event), usersKey(event)}, args...)
	var wait *redis.Cmd
	if q.replicas > 0 {
		wait = pipe.Do(ctx, "WAIT", q.replicas, 100) // milliseconds
	}
	pipe.Exec(ctx) // errors are read from each command
	nums, err := join.Int64Slice()
	if err != nil {
		q.reload(ctx)
		// A demoted master rejects writes until clients move to the new one.
		for _, s := range []string{"RECOVERING", "READONLY", "MASTERDOWN", "LOADING", "MOVED"} {
			if strings.Contains(err.Error(), s) {
				return nil, ErrRecovering
			}
		}
		return nil, err
	}
	if wait != nil {
		if acked, err := wait.Int(); err != nil || acked < q.replicas {
			q.OnReplicationLag()
		}
	}
	return nums, nil
}

func (q *Queue) node(ctx context.Context, key string) (redis.Cmdable, error) {
	if c, ok := q.client.(*redis.ClusterClient); ok {
		return c.MasterForKey(ctx, key)
	}
	return q.client, nil
}
