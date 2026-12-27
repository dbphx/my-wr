// Package kafkaroom is the waiting room on Kafka and Redis, without Postgres.
//
// A ticket number is the offset of the join in the event's own single-partition
// topic, so Kafka itself guarantees that numbers are unique and ordered. Slots
// are decided by a second log of commands that every API applies in order (see
// machine). Redis remembers which number a user has and who calls numbers; both
// can be lost, because the joins are replayed into an empty Redis.
package kafkaroom

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/dbphx/my-wr/internal/controller"
	"github.com/dbphx/my-wr/internal/metrics"
	"github.com/dbphx/my-wr/internal/queue"
	"github.com/dbphx/my-wr/internal/store"
)

var (
	//go:embed lookup.lua
	lookupScript string
	//go:embed record.lua
	recordScript string
	//go:embed owner.lua
	ownerScript string

	errNotReady = errors.New("still replaying the command log")
)

const (
	linger        = 2 * time.Millisecond // as long as the join batcher waits
	keyTTL        = 7 * 24 * time.Hour
	tickEvery     = time.Second
	tickTimeout   = 3 * time.Second
	leaderKey     = "wr:kafka:leader"
	leaderTTL     = 5 * time.Second
	replayBatch   = 1000
	replayTimeout = 2 * time.Minute
)

type Config struct {
	Brokers  []string
	Replicas int
	Window   time.Duration
	Prefix   string // of topic names; defaults to "wr"
}

type Room struct {
	*queue.Batcher
	cfg     Config
	log     *kgo.Client // produces everything and consumes commands
	admin   *kadm.Client
	redis   redis.UniversalClient
	machine *machine
	id      string
	stop    context.CancelFunc
	done    chan struct{}

	applied atomic.Int64 // next command offset to apply
	target  int64        // log end when this instance started

	mu      sync.Mutex
	waiting map[string]chan outcome
	filling map[string]bool // events whose joins are being replayed

	leading bool // used by Run only
	pacers  map[string]*controller.Pacer
}

// Open creates the command topic if needed and starts applying it.
func Open(ctx context.Context, rdb redis.UniversalClient, cfg Config) (*Room, error) {
	if cfg.Prefix == "" {
		cfg.Prefix = "wr"
	}
	r := &Room{cfg: cfg, redis: rdb, machine: newMachine(), id: uuid.NewString(), done: make(chan struct{}),
		waiting: map[string]chan outcome{}, filling: map[string]bool{}, pacers: map[string]*controller.Pacer{}}
	r.Batcher = queue.NewBatcher(r.issue)
	var err error
	if r.log, err = r.client(r.commands(), kgo.ProducerLinger(linger), kgo.MaxBufferedRecords(100_000)); err != nil {
		return nil, err
	}
	r.admin = kadm.NewClient(r.log)
	sctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err = r.createTopic(sctx, r.commands()); err == nil {
		r.target, err = r.end(sctx, r.commands())
	}
	if err != nil {
		r.log.Close()
		return nil, err
	}
	cctx, stop := context.WithCancel(context.Background())
	r.stop = stop
	go r.consume(cctx)
	return r, nil
}

// client reads topic from the start. Records are acknowledged by all in-sync
// replicas, and the idempotent producer never writes one twice.
func (r *Room) client(topic string, extra ...kgo.Opt) (*kgo.Client, error) {
	return kgo.NewClient(append([]kgo.Opt{
		kgo.SeedBrokers(r.cfg.Brokers...),
		kgo.DialTimeout(time.Second),
		kgo.MetadataMinAge(250 * time.Millisecond),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().AtStart()}}),
	}, extra...)...)
}

func (r *Room) Close() {
	r.Batcher.Close()
	r.stop()
	<-r.done
	r.log.Close()
}

func (r *Room) commands() string          { return r.cfg.Prefix + "-commands" }
func (r *Room) joins(event string) string { return r.cfg.Prefix + "-joins-" + event }

func (r *Room) createTopic(ctx context.Context, topic string) error {
	configs := map[string]*string{
		"min.insync.replicas": kadm.StringPtr(strconv.Itoa(min(2, r.cfg.Replicas))),
		// Slot expiry must not depend on the clock of whichever API sent the command.
		"message.timestamp.type": kadm.StringPtr("LogAppendTime"),
		// Offsets are ticket numbers and the log is the only copy, so nothing may expire.
		"retention.ms": kadm.StringPtr("-1"), "retention.bytes": kadm.StringPtr("-1"),
		"unclean.leader.election.enable": kadm.StringPtr("false"),
	}
	res, err := r.admin.CreateTopics(ctx, 1, int16(r.cfg.Replicas), configs, topic)
	if err != nil {
		return err
	}
	if err := res[topic].Err; err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
		return fmt.Errorf("create topic %s: %w", topic, err)
	}
	return nil
}

// end returns the offset the next record will get.
func (r *Room) end(ctx context.Context, topic string) (int64, error) {
	for {
		offsets, err := r.admin.ListEndOffsets(ctx, topic)
		if err == nil {
			o, ok := offsets.Lookup(topic, 0)
			if ok && o.Err == nil {
				return o.Offset, nil
			}
			err = o.Err
		}
		// A topic just created, or a partition changing leaders.
		select {
		case <-ctx.Done():
			return 0, fmt.Errorf("end of %s: %w", topic, errors.Join(ctx.Err(), err))
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (r *Room) consume(ctx context.Context) {
	defer close(r.done)
	for {
		fetches := r.log.PollFetches(ctx)
		if ctx.Err() != nil {
			return
		}
		fetches.EachError(func(topic string, _ int32, err error) { slog.Warn("fetch", "topic", topic, "err", err) })
		fetches.EachRecord(func(rec *kgo.Record) {
			var c command
			if err := json.Unmarshal(rec.Value, &c); err != nil {
				slog.Error("bad command", "offset", rec.Offset, "err", err)
			} else {
				out := r.machine.apply(c, rec.Timestamp)
				r.mu.Lock()
				ch := r.waiting[c.ID]
				delete(r.waiting, c.ID)
				r.mu.Unlock()
				if ch != nil {
					ch <- out
				}
			}
			r.applied.Store(rec.Offset + 1)
		})
	}
}

func (r *Room) ready() error {
	if r.applied.Load() < r.target {
		return errNotReady
	}
	return nil
}

// submit appends a command and waits until this instance has applied it. After
// an error the command may still take effect, so callers repeat it.
func (r *Room) submit(ctx context.Context, c command) (outcome, error) {
	if err := r.ready(); err != nil {
		return outcome{}, err
	}
	c.ID = uuid.NewString()
	value, err := json.Marshal(c)
	if err != nil {
		return outcome{}, err
	}
	ch := make(chan outcome, 1)
	r.mu.Lock()
	r.waiting[c.ID] = ch
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		delete(r.waiting, c.ID)
		r.mu.Unlock()
	}()
	failed := make(chan error, 1)
	r.log.Produce(ctx, &kgo.Record{Topic: r.commands(), Value: value}, func(_ *kgo.Record, err error) {
		if err != nil {
			failed <- err
		}
	})
	select {
	case out := <-ch:
		return out, out.err
	case err := <-failed:
		return outcome{}, err
	case <-ctx.Done():
		return outcome{}, ctx.Err()
	}
}

func (r *Room) Snapshot(context.Context) (map[string]store.Event, error) {
	if err := r.ready(); err != nil {
		return nil, err
	}
	return r.machine.snapshot(time.Now()), nil
}

// This core exists to be compared and has neither call times nor a draw.
var errNotHere = fmt.Errorf("%w: fixed_turn and draw need the Postgres core", store.ErrWrongMode)

func (r *Room) CreateEvent(ctx context.Context, e store.NewEvent) error {
	if e.FixedTurn || e.Draw {
		return errNotHere
	}
	if err := r.createTopic(ctx, r.joins(e.ID)); err != nil {
		return err
	}
	_, err := r.submit(ctx, command{Op: opCreate, New: &e})
	return err
}

func (r *Room) UpdateEvent(ctx context.Context, id string, p store.Patch) (store.Event, error) {
	if p.FixedTurn != nil && *p.FixedTurn || p.Draw != nil && *p.Draw {
		return store.Event{}, errNotHere
	}
	out, err := r.submit(ctx, command{Op: opPatch, Event: id, Patch: &p})
	return out.event, err
}

func (r *Room) Claim(ctx context.Context, event, user string, no int64) (store.Claim, error) {
	out, err := r.submit(ctx, command{Op: opClaim, Event: event, User: user, No: no, Claim: uuid.NewString()})
	return out.claim, err
}

func (r *Room) TicketSpent(_ context.Context, event string, no int64) (bool, error) {
	return r.machine.ticketSpent(event, no, time.Now()), nil
}

func (r *Room) Confirm(ctx context.Context, id string) (store.Claim, error) {
	return r.change(ctx, opConfirm, id)
}
func (r *Room) Heartbeat(ctx context.Context, id string) (store.Claim, error) {
	return r.change(ctx, opHeartbeat, id)
}
func (r *Room) Release(ctx context.Context, id string) (store.Claim, error) {
	return r.change(ctx, opRelease, id)
}

func (r *Room) change(ctx context.Context, op, id string) (store.Claim, error) {
	out, err := r.submit(ctx, command{Op: op, Claim: id})
	return out.claim, err
}

// Cursor is the last number called, as far as this instance has read.
func (r *Room) Cursor(_ context.Context, event string) (int64, error) {
	return r.machine.serving(event), nil
}

func keys(event string) []string {
	return []string{"wr:{" + event + "}:kusers", "wr:{" + event + "}:kowner"}
}

func (r *Room) numbers(ctx context.Context, script, event string, args []any) ([]int64, error) {
	nums, err := r.redis.Eval(ctx, script, keys(event), args...).Int64Slice()
	if err != nil {
		for _, s := range []string{"RECOVERING", "READONLY", "MASTERDOWN", "LOADING"} {
			if strings.Contains(err.Error(), s) {
				return nil, queue.ErrRecovering
			}
		}
	}
	return nums, err
}

// issue gives each user the number they have, or appends a join and uses its
// offset. A join whose number is not returned to anyone, because the user asked
// twice at once or Redis failed, is a no-show: its number is never reused.
func (r *Room) issue(ctx context.Context, event string, args []any) ([]int64, error) {
	nums, err := r.numbers(ctx, lookupScript, event, args)
	if err != nil {
		return nil, err
	}
	type written struct {
		i   int
		no  int64
		err error
	}
	results := make(chan written, len(nums))
	missing := 0
	for i, no := range nums {
		if no != 0 {
			continue
		}
		missing++
		rec := &kgo.Record{Topic: r.joins(event), Key: []byte(args[2*i].(string)),
			Value: strconv.AppendInt(nil, args[2*i+1].(int64), 10)}
		r.log.Produce(ctx, rec, func(rec *kgo.Record, err error) { results <- written{i, rec.Offset + 1, err} })
	}
	if missing == 0 {
		return nums, nil
	}
	order := make([]int, 0, missing)
	record := make([]any, 1, 1+3*missing)
	record[0] = ""
	for range missing {
		select {
		case w := <-results:
			if w.err != nil {
				return nil, w.err
			}
			order = append(order, w.i)
			record = append(record, args[2*w.i], args[2*w.i+1], w.no)
		case <-ctx.Done(): // records already sent cannot be called back
			return nil, ctx.Err()
		}
	}
	stored, err := r.numbers(ctx, recordScript, event, record)
	if err != nil {
		return nil, err
	}
	for k, i := range order {
		nums[i] = stored[k]
	}
	return nums, nil
}

// Run competes to call numbers until ctx ends. Two instances calling at once is
// safe: the called number only moves forward and slots are limited by the log.
func (r *Room) Run(ctx context.Context) {
	t := time.NewTicker(tickEvery)
	defer t.Stop()
	for {
		tctx, cancel := context.WithTimeout(ctx, tickTimeout)
		if err := r.Tick(tctx); err != nil && ctx.Err() == nil {
			slog.Warn("tick", "err", err)
		}
		cancel()
		select {
		case <-ctx.Done():
			if r.leading {
				rctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				r.redis.Eval(rctx, `if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end`,
					[]string{leaderKey}, r.id)
			}
			return
		case <-t.C:
		}
	}
}

// Tick calls numbers once if this instance leads.
func (r *Room) Tick(ctx context.Context) error {
	if err := r.ready(); err != nil {
		return err
	}
	lctx, cancel := context.WithTimeout(ctx, tickTimeout/3)
	defer cancel()
	n, err := r.redis.Eval(lctx, `local v = redis.call('GET', KEYS[1])
		if v and v ~= ARGV[1] then return 0 end
		redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
		return 1`, []string{leaderKey}, r.id, leaderTTL.Milliseconds()).Int()
	if err == nil && (n == 1) != r.leading {
		r.leading = n == 1
		slog.Info("leader", "leading", r.leading)
		metrics.Leader.Set(float64(n))
	}
	// While Redis is down the last leader keeps calling numbers.
	if !r.leading {
		return err
	}
	errs := []error{err}
	for id, e := range r.machine.snapshot(time.Now()) {
		if e.State == store.StateScheduled || e.State == store.StateClosed {
			delete(r.pacers, id)
			continue
		}
		errs = append(errs, r.advance(ctx, e), r.ensureUsers(ctx, id))
	}
	return errors.Join(errs...)
}

func (r *Room) advance(ctx context.Context, e store.Event) error {
	issued, err := r.end(ctx, r.joins(e.ID))
	if err != nil {
		return err
	}
	serving := e.Serving
	if e.State == store.StateOpen {
		p := r.pacers[e.ID]
		if p == nil {
			p = controller.NewPacer(r.cfg.Window)
			r.pacers[e.ID] = p
		}
		now := time.Now()
		free, claims := r.machine.supply(e.ID, now, r.cfg.Window)
		var used int
		serving, used = controller.Advance(serving, p.Next(now, free, claims, e.Rate), issued, nil)
		p.Called(now, used)
	}
	metrics.Serving.WithLabelValues(e.ID).Set(float64(serving))
	metrics.Waiting.WithLabelValues(e.ID).Set(float64(max(0, issued-serving)))
	if serving == e.Serving {
		return nil
	}
	_, err = r.submit(ctx, command{Op: opServe, Event: e.ID, No: serving, Issued: issued})
	return err
}

// ensureUsers replays the joins in the background when this Redis is new or may
// have lost writes. Until that is done nobody gets a number.
func (r *Room) ensureUsers(ctx context.Context, event string) error {
	octx, cancel := context.WithTimeout(ctx, tickTimeout/3)
	defer cancel()
	server, complete, err := r.owner(octx, event, "")
	if err != nil || complete {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.filling[event] {
		return nil
	}
	r.filling[event] = true
	go func() {
		start := time.Now()
		fctx, cancel := context.WithTimeout(context.Background(), replayTimeout)
		defer cancel()
		n, err := r.fill(fctx, event, server)
		slog.Info("replayed joins", "event", event, "joins", n, "took", time.Since(start).String(), "err", err)
		if err == nil {
			metrics.Recoveries.WithLabelValues(event).Inc()
		}
		r.mu.Lock()
		delete(r.filling, event)
		r.mu.Unlock()
	}()
	return nil
}

func (r *Room) owner(ctx context.Context, event, filled string) (server string, complete bool, err error) {
	v, err := r.redis.Eval(ctx, ownerScript, keys(event), int(keyTTL.Seconds()), filled).Slice()
	if err != nil {
		return "", false, err
	}
	server, _ = v[0].(string)
	return server, v[1] == int64(1), nil
}

// fill copies every join into the given Redis server and then marks it complete.
// Joins appended meanwhile are stored, or reported as failed, by their sender.
func (r *Room) fill(ctx context.Context, event, server string) (int64, error) {
	topic := r.joins(event)
	end, err := r.end(ctx, topic)
	if err != nil {
		return 0, err
	}
	if end > 0 {
		c, err := r.client(topic)
		if err != nil {
			return 0, err
		}
		defer c.Close()
		for next := int64(0); next < end; {
			fetches := c.PollRecords(ctx, replayBatch)
			if err := fetches.Err0(); err != nil {
				return next, err
			}
			args := []any{server}
			fetches.EachRecord(func(rec *kgo.Record) {
				args = append(args, string(rec.Key), string(rec.Value), rec.Offset+1)
				next = rec.Offset + 1
			})
			if len(args) == 1 {
				continue
			}
			if _, err := r.numbers(ctx, recordScript, event, args); err != nil {
				return next, err
			}
		}
	}
	_, complete, err := r.owner(ctx, event, server)
	if err == nil && !complete {
		err = queue.ErrRecovering // Redis changed again
	}
	return end, err
}
