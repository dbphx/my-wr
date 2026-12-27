package store

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
)

type NewEvent struct {
	ID          string `json:"id"`
	Mode        string `json:"mode"`
	Capacity    int    `json:"capacity"`
	Rate        int    `json:"rate"`
	HoldSeconds int    `json:"hold_seconds"`
	FixedTurn   bool   `json:"fixed_turn"`
	Draw        bool   `json:"draw"`
}

const (
	maxCapacity = 1_000_000
	maxRate     = 10_000
	maxHold     = 86_400
)

var eventID = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,63}$`)

// Validate explains what is wrong with a new event, if anything.
func (e NewEvent) Validate() error {
	if !eventID.MatchString(e.ID) {
		return errors.New("id must match " + eventID.String())
	}
	if e.Mode != ModeInventory && e.Mode != ModeSession {
		return errors.New("mode must be inventory or session")
	}
	return Patch{Capacity: &e.Capacity, Rate: &e.Rate, HoldSeconds: &e.HoldSeconds}.Validate()
}

// Validate checks the fields that are set.
func (p Patch) Validate() error {
	if p.State != nil {
		switch *p.State {
		case StateScheduled, StateQueueing, StateOpen, StatePaused, StateClosed:
		default:
			return errors.New("unknown state")
		}
	}
	switch {
	case p.Capacity != nil && (*p.Capacity < 0 || *p.Capacity > maxCapacity):
		return fmt.Errorf("capacity must be 0 to %d", maxCapacity)
	case p.Rate != nil && (*p.Rate < 1 || *p.Rate > maxRate):
		return fmt.Errorf("rate must be 1 to %d", maxRate)
	case p.HoldSeconds != nil && (*p.HoldSeconds < 1 || *p.HoldSeconds > maxHold):
		return fmt.Errorf("hold_seconds must be 1 to %d", maxHold)
	}
	return nil
}

// Gap is a range (From, To] of numbers that may never have been issued.
type Gap struct {
	From int64 `json:"from"`
	To   int64 `json:"to"`
}

type Event struct {
	ID          string `json:"id"`
	Mode        string `json:"mode"`
	State       string `json:"state"`
	Capacity    int    `json:"capacity"`
	Rate        int    `json:"rate"`
	HoldSeconds int    `json:"hold_seconds"`
	// FixedTurn makes hold_seconds run from the call and never be extended.
	FixedTurn bool `json:"fixed_turn"`
	// Draw puts everyone who joins before the opening in random order.
	Draw     bool   `json:"draw"`
	DrawSeed string `json:"draw_seed"` // empty until drawn
	DrawTo   int64  `json:"draw_to"`
	Serving  int64  `json:"serving"`
	Issued   int64  `json:"issued"`
	Ceiling  int64  `json:"ceiling"`
	Epoch    int64  `json:"epoch"`
	Gaps     []Gap  `json:"gaps"`
	SoldOut  bool   `json:"sold_out"`
}

// Patch changes the fields that are set.
type Patch struct {
	State       *string `json:"state"`
	Capacity    *int    `json:"capacity"`
	Rate        *int    `json:"rate"`
	HoldSeconds *int    `json:"hold_seconds"`
	FixedTurn   *bool   `json:"fixed_turn"`
	Draw        *bool   `json:"draw"`
}

// Epoch is a range (Base, Ceiling] of numbers owned by one Redis installation.
type Epoch struct{ Epoch, Base, Ceiling int64 }

var transitions = map[string][]string{
	StateScheduled: {StateQueueing, StateOpen, StateClosed},
	StateQueueing:  {StateOpen, StatePaused, StateClosed},
	StateOpen:      {StatePaused, StateClosed},
	StatePaused:    {StateOpen, StateClosed},
}

// CanMove reports whether an event may go from one state to another.
func CanMove(from, to string) bool { return from == to || slices.Contains(transitions[from], to) }

func (s *Store) CreateEvent(ctx context.Context, e NewEvent) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error { return createEvent(ctx, tx, e) })
}

func createEvent(ctx context.Context, tx pgx.Tx, e NewEvent) error {
	tag, err := tx.Exec(ctx, `INSERT INTO events (id, mode, capacity, rate, hold_seconds, fixed_turn, draw)
		VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT (id) DO NOTHING`,
		e.ID, e.Mode, e.Capacity, e.Rate, e.HoldSeconds, e.FixedTurn, e.Draw)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrExists
	}
	return addSlots(ctx, tx, e.ID, e.Capacity)
}

func addSlots(ctx context.Context, tx pgx.Tx, id string, n int) error {
	_, err := tx.Exec(ctx, `INSERT INTO slots (event_id) SELECT $1 FROM generate_series(1, $2::int)`, id, n)
	return err
}

const eventSelect = `
SELECT e.id, e.mode, e.state, e.capacity, e.rate, e.hold_seconds, e.fixed_turn, e.draw, e.draw_seed, e.draw_to, e.serving, e.issued, e.ceiling, e.epoch,
       ARRAY(SELECT from_no FROM event_gaps g WHERE g.event_id = e.id ORDER BY from_no),
       ARRAY(SELECT to_no FROM event_gaps g WHERE g.event_id = e.id ORDER BY from_no),
       e.mode = 'inventory'
         AND NOT EXISTS (SELECT 1 FROM slots WHERE event_id = e.id AND state = 'free')
         AND NOT EXISTS (SELECT 1 FROM slots WHERE event_id = e.id AND state = 'held')
FROM events e `

func scanEvent(row pgx.CollectableRow) (Event, error) {
	var e Event
	var from, to []int64
	err := row.Scan(&e.ID, &e.Mode, &e.State, &e.Capacity, &e.Rate, &e.HoldSeconds, &e.FixedTurn, &e.Draw, &e.DrawSeed, &e.DrawTo,
		&e.Serving, &e.Issued, &e.Ceiling, &e.Epoch, &from, &to, &e.SoldOut)
	e.Gaps = make([]Gap, len(from))
	for i := range from {
		e.Gaps[i] = Gap{From: from[i], To: to[i]}
	}
	return e, err
}

func (s *Store) GetEvent(ctx context.Context, id string) (Event, error) {
	rows, _ := s.pool.Query(ctx, eventSelect+`WHERE e.id = $1`, id)
	e, err := pgx.CollectExactlyOneRow(rows, scanEvent)
	if errors.Is(err, pgx.ErrNoRows) {
		return e, ErrNotFound
	}
	return e, err
}

// ActiveEvents lists events that need a controller.
func (s *Store) ActiveEvents(ctx context.Context) ([]Event, error) {
	rows, _ := s.pool.Query(ctx, eventSelect+`WHERE e.state IN ('queueing','open','paused') ORDER BY e.id`)
	return pgx.CollectRows(rows, scanEvent)
}

// Snapshot returns every event a client may still ask about, keyed by id.
func (s *Store) Snapshot(ctx context.Context) (map[string]Event, error) {
	rows, _ := s.pool.Query(ctx, eventSelect+`WHERE e.state <> 'closed' OR e.closed_at > now() - interval '1 day'`)
	list, err := pgx.CollectRows(rows, scanEvent)
	if err != nil {
		return nil, err
	}
	out := make(map[string]Event, len(list))
	for _, e := range list {
		out[e.ID] = e
	}
	return out, nil
}

// SlotCounts returns the number of slots per state.
func (s *Store) SlotCounts(ctx context.Context, id string) (map[string]int64, error) {
	out := map[string]int64{"free": 0, SlotHeld: 0, SlotConfirmed: 0}
	rows, err := s.pool.Query(ctx, `SELECT state, count(*) FROM slots WHERE event_id=$1 GROUP BY state`, id)
	if err != nil {
		return nil, err
	}
	var state string
	var n int64
	_, err = pgx.ForEachRow(rows, []any{&state, &n}, func() error { out[state] = n; return nil })
	return out, err
}

func (s *Store) UpdateEvent(ctx context.Context, id string, p Patch) (Event, error) {
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if p.State == nil && p.Capacity == nil { // needs no room
			return updateEvent(ctx, tx, id, "", p)
		}
		if err := lockLimits(ctx, tx); err != nil {
			return err
		}
		if err := updateEvent(ctx, tx, id, "", p); err != nil {
			return err
		}
		return checkLimits(ctx, tx)
	})
	if err != nil {
		return Event{}, err
	}
	return s.GetEvent(ctx, id)
}

// updateEvent leaves checking the shared limits to the caller. A mode other
// than "" must match the event's.
func updateEvent(ctx context.Context, tx pgx.Tx, id, mode string, p Patch) error {
	var state, has string
	var capacity int
	var draw bool
	err := tx.QueryRow(ctx, `SELECT state, mode, capacity, draw FROM events WHERE id=$1 FOR UPDATE`, id).Scan(&state, &has, &capacity, &draw)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return ErrNotFound
	case err != nil:
		return err
	case mode != "" && mode != has:
		return fmt.Errorf("mode is %s and cannot change; use a new id", has)
	case p.State != nil && !CanMove(state, *p.State):
		return ErrBadTransition
	case p.Draw != nil && *p.Draw != draw && state != StateScheduled:
		return ErrDrawFixed
	}
	if p.Capacity != nil && *p.Capacity > capacity {
		if err := addSlots(ctx, tx, id, *p.Capacity-capacity); err != nil {
			return err
		}
	} else if p.Capacity != nil && *p.Capacity < capacity {
		if err := removeSlots(ctx, tx, id, capacity, *p.Capacity); err != nil {
			return err
		}
	}
	_, err = tx.Exec(ctx, `UPDATE events SET state=COALESCE($2::text,state), capacity=COALESCE($3,capacity),
		rate=COALESCE($4,rate), hold_seconds=COALESCE($5,hold_seconds), fixed_turn=COALESCE($6,fixed_turn), draw=COALESCE($7,draw),
		closed_at=CASE WHEN $2::text='closed' THEN COALESCE(closed_at, now()) ELSE closed_at END WHERE id=$1`,
		id, p.State, p.Capacity, p.Rate, p.HoldSeconds, p.FixedTurn, p.Draw)
	return err
}

func removeSlots(ctx context.Context, tx pgx.Tx, id string, from, to int) error {
	// Free slots go first, then abandoned holds. MATERIALIZED evaluates the limit once.
	tag, err := tx.Exec(ctx, `WITH d AS MATERIALIZED (
		SELECT id FROM slots WHERE event_id=$1
			AND (state='free' OR (state='held' AND expires_at < now() - `+graceSQL+`))
		ORDER BY state='free' DESC LIMIT $2 FOR UPDATE SKIP LOCKED)
		DELETE FROM slots WHERE id IN (SELECT id FROM d)`, id, from-to)
	if err != nil {
		return err
	}
	if removed := int(tag.RowsAffected()); removed < from-to {
		return &CapacityError{Min: from - removed}
	}
	return nil
}

// BeginEpoch reserves a fresh range above everything ever reserved and records
// the numbers that may be missing below it. redisSeq is the last number the
// surviving Redis knows about, or 0.
func (s *Store) BeginEpoch(ctx context.Context, id string, redisSeq, block int64) (Epoch, error) {
	var out Epoch
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var issued, ceiling, epoch int64
		err := tx.QueryRow(ctx, `SELECT issued, ceiling, epoch FROM events WHERE id=$1 FOR UPDATE`, id).
			Scan(&issued, &ceiling, &epoch)
		if err != nil {
			return err
		}
		if from := max(issued, redisSeq); from < ceiling {
			tag, err := tx.Exec(ctx, `UPDATE event_gaps SET to_no=$3 WHERE event_id=$1 AND to_no=$2`, id, from, ceiling)
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 0 {
				if _, err := tx.Exec(ctx, `INSERT INTO event_gaps VALUES ($1,$2,$3)`, id, from, ceiling); err != nil {
					return err
				}
			}
		}
		out = Epoch{Epoch: epoch + 1, Base: ceiling, Ceiling: ceiling + block}
		_, err = tx.Exec(ctx, `UPDATE events SET epoch=$2, issued=$3, ceiling=$4 WHERE id=$1`,
			id, out.Epoch, out.Base, out.Ceiling)
		return err
	})
	return out, err
}

// ExtendCeiling raises the ceiling if nobody changed it since it was read.
func (s *Store) ExtendCeiling(ctx context.Context, id string, epoch, old, block int64) (int64, error) {
	tag, err := s.pool.Exec(ctx,
		`UPDATE events SET ceiling=ceiling+$4 WHERE id=$1 AND epoch=$2 AND ceiling=$3`, id, epoch, old, block)
	if err != nil {
		return 0, err
	}
	if tag.RowsAffected() == 0 {
		return 0, ErrStaleEpoch
	}
	return old + block, nil
}

// Progress stores the issued and serving numbers; neither ever goes back. It
// also records when the newly called numbers were called.
func (s *Store) Progress(ctx context.Context, id string, epoch, issued, serving int64) error {
	var found bool
	err := s.pool.QueryRow(ctx, `WITH old AS (SELECT serving FROM events WHERE id=$1 AND epoch=$2 FOR UPDATE),
		u AS (UPDATE events e SET issued=GREATEST(e.issued,$3), serving=GREATEST(e.serving,$4)
			FROM old WHERE e.id=$1 RETURNING e.serving AS now_at, old.serving AS was_at),
		c AS (INSERT INTO calls (event_id, to_no) SELECT $1, now_at FROM u WHERE now_at > was_at ON CONFLICT DO NOTHING)
		SELECT EXISTS (SELECT 1 FROM u)`, id, epoch, issued, serving).Scan(&found)
	if err == nil && !found {
		return ErrStaleEpoch
	}
	return err
}

// Supply counts reusable slots, up to limit, and claims made within window.
func (s *Store) Supply(ctx context.Context, id string, limit int, window time.Duration) (free, claims int, err error) {
	err = s.pool.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM (SELECT 1 FROM slots WHERE event_id=$1 AND state='free' LIMIT $2) f) +
		(SELECT count(*) FROM (SELECT 1 FROM slots WHERE event_id=$1 AND state='held'
			AND expires_at < now() - `+graceSQL+` LIMIT $2) x),
		(SELECT count(*) FROM claims WHERE event_id=$1 AND created_at > now() - $3::interval)`,
		id, limit, window.String()).Scan(&free, &claims)
	return min(free, limit), claims, err
}
