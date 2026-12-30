// Package redisroom is the waiting room on Redis alone, without Postgres.
//
// Every change is one Lua script. Its result is only reported once the master
// has it on disk (appendfsync always) and a replica has received it (WAIT), so
// what was reported survives the loss of any one server.
package redisroom

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/dbphx/my-wr/internal/controller"
	"github.com/dbphx/my-wr/internal/metrics"
	"github.com/dbphx/my-wr/internal/queue"
	"github.com/dbphx/my-wr/internal/store"
)

var (
	//go:embed common.lua
	common string
	//go:embed event.lua
	eventScript string
	//go:embed join.lua
	joinScript string
	//go:embed claim.lua
	claimScript string
	//go:embed change.lua
	changeScript string
	//go:embed spent.lua
	spentScript string
	//go:embed supply.lua
	supplyScript string
	//go:embed serve.lua
	serveScript string
)

const (
	waitMillis = 500 // for the replicas; must stay below the client's read timeout
	eventsKey  = "wr:r:events"
	listClosed = 24 * time.Hour // how long a closed event can still be asked about
)

type Config struct {
	Replicas int // that must have a change before it is reported
	Window   time.Duration
}

type Room struct {
	*queue.Batcher
	redis redis.UniversalClient
	cfg   Config
	id    string

	leading bool // used by Run only
	pacers  map[string]*controller.Pacer
}

// New returns a Room. rdb must have retries disabled and must not be a cluster.
func New(rdb redis.UniversalClient, cfg Config) *Room {
	r := &Room{redis: rdb, cfg: cfg, id: uuid.NewString(), pacers: map[string]*controller.Pacer{}}
	r.Batcher = queue.NewBatcher(r.issue)
	return r
}

func key(event, name string) string { return "wr:{" + event + "}:r:" + name }

// outcomes maps the errors scripts return.
var outcomes = []struct {
	code string
	err  error
}{
	{"NOT_FOUND", store.ErrNotFound},
	{"EXISTS", store.ErrExists},
	{"BAD_TRANSITION", store.ErrBadTransition},
	{"NOT_OPEN", store.ErrNotOpen},
	{"NOT_CALLED", store.ErrNotCalled},
	{"NO_SLOT", store.ErrNoSlot},
	{"SOLD_OUT", store.ErrSoldOut},
	{"EXPIRED", store.ErrExpired},
	{"CONFIRMED", store.ErrAlreadyConfirmed},
	{"WRONG_MODE", store.ErrWrongMode},
}

// run executes a script and waits for the replicas on the same connection.
// After ErrRecovering the change may still take effect, so callers repeat it.
func (r *Room) run(ctx context.Context, script, event string, args ...any) (*redis.Cmd, error) {
	pipe := r.redis.Pipeline()
	cmd := pipe.Eval(ctx, common+script, []string{key(event, ""), eventsKey}, args...)
	wait := pipe.Do(ctx, "WAIT", r.cfg.Replicas, waitMillis)
	pipe.Exec(ctx) // errors are read from each command

	err := outcome(cmd.Err())
	if err != nil && errors.Is(err, cmd.Err()) {
		return nil, err // the script did not run to its end
	}
	if acked, werr := wait.Int(); werr != nil || acked < r.cfg.Replicas {
		metrics.ReplicationLag.Inc()
		return nil, queue.ErrRecovering
	}
	return cmd, err
}

// outcome translates what a script or a server that cannot write says.
func outcome(err error) error {
	if err == nil {
		return nil
	}
	for _, o := range outcomes {
		if strings.Contains(err.Error(), o.code) {
			return o.err
		}
	}
	if _, min, ok := strings.Cut(err.Error(), "CAPACITY "); ok {
		if n, bad := strconv.Atoi(min); bad == nil {
			return &store.CapacityError{Min: n}
		}
	}
	for _, s := range []string{"READONLY", "MASTERDOWN", "LOADING"} {
		if strings.Contains(err.Error(), s) {
			return queue.ErrRecovering
		}
	}
	return err
}

func (r *Room) issue(ctx context.Context, event string, args []any) ([]int64, error) {
	cmd, err := r.run(ctx, joinScript, event, slices.Insert(args, 0, any("join"))...)
	if err != nil {
		return nil, err
	}
	return cmd.Int64Slice()
}

// This core exists to be compared and has neither call times nor a draw.
var errNotHere = fmt.Errorf("%w: fixed_turn and draw need the Postgres core", store.ErrWrongMode)

func (r *Room) CreateEvent(ctx context.Context, e store.NewEvent) error {
	if e.FixedTurn || e.Draw {
		return errNotHere
	}
	_, err := r.run(ctx, eventScript, e.ID, "create", e.Mode, e.Capacity, e.Rate, e.HoldSeconds, e.ID)
	return err
}

func (r *Room) UpdateEvent(ctx context.Context, id string, p store.Patch) (store.Event, error) {
	if p.FixedTurn != nil && *p.FixedTurn || p.Draw != nil && *p.Draw {
		return store.Event{}, errNotHere
	}
	state, from := "", ","
	if p.State != nil {
		state = *p.State
		for _, s := range []string{store.StateScheduled, store.StateQueueing, store.StateOpen, store.StatePaused, store.StateClosed} {
			if store.CanMove(s, state) {
				from += s + ","
			}
		}
	}
	if _, err := r.run(ctx, eventScript, id, "patch", state, from, optional(p.Capacity), optional(p.Rate), optional(p.HoldSeconds)); err != nil {
		return store.Event{}, err
	}
	events, err := r.read(ctx, []string{id})
	return events[id], err
}

func optional(n *int) string {
	if n == nil {
		return ""
	}
	return strconv.Itoa(*n)
}

// Snapshot returns every event a client may still ask about, keyed by id.
func (r *Room) Snapshot(ctx context.Context) (map[string]store.Event, error) {
	ids, err := r.redis.SMembers(ctx, eventsKey).Result()
	if err != nil {
		return nil, err
	}
	return r.read(ctx, ids)
}

func (r *Room) read(ctx context.Context, ids []string) (map[string]store.Event, error) {
	out := make(map[string]store.Event, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	fields, held := make([]*redis.MapStringStringCmd, len(ids)), make([]*redis.IntCmd, len(ids))
	// Read both at one moment: a slot moving from held to free must not look sold out.
	if _, err := r.redis.TxPipelined(ctx, func(p redis.Pipeliner) error {
		for i, id := range ids {
			fields[i] = p.HGetAll(ctx, key(id, "event"))
			held[i] = p.ZCard(ctx, key(id, "held"))
		}
		return nil
	}); err != nil {
		return nil, err
	}
	for i, id := range ids {
		f := fields[i].Val()
		num := func(name string) int64 { n, _ := strconv.ParseInt(f[name], 10, 64); return n }
		if len(f) == 0 || f["state"] == store.StateClosed && time.Since(time.UnixMilli(num("closed_at"))) > listClosed {
			continue
		}
		out[id] = store.Event{ID: id, Mode: f["mode"], State: f["state"], Capacity: int(num("capacity")), Rate: int(num("rate")),
			HoldSeconds: int(num("hold")), Serving: num("serving"), Issued: num("seq"), Gaps: []store.Gap{},
			SoldOut: f["mode"] == store.ModeInventory && num("free") == 0 && held[i].Val() == 0}
	}
	return out, nil
}

// Cursor is the last number called.
func (r *Room) Cursor(ctx context.Context, event string) (int64, error) {
	n, err := r.redis.HGet(ctx, key(event, "event"), "serving").Int64()
	if errors.Is(err, redis.Nil) {
		return 0, nil
	}
	return n, err
}
