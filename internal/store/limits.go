package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// Limits are shared by all events; 0 means no limit.
type Limits struct {
	// MaxInside bounds the people inside all session events together. Capacity is
	// shared out in advance, so the bound holds without a counter on every claim.
	// Inventory events are not included: their capacity is stock.
	MaxInside int `json:"max_inside" yaml:"max_inside"`
	// MaxRate bounds the numbers called per second for all events together.
	MaxRate int `json:"max_rate" yaml:"max_rate"`
}

func (l Limits) Validate() error {
	if l.MaxInside < 0 || l.MaxInside > maxCapacity || l.MaxRate < 0 || l.MaxRate > maxRate {
		return fmt.Errorf("max_inside must be 0 to %d and max_rate 0 to %d", maxCapacity, maxRate)
	}
	return nil
}

// LimitError reports that the events do not fit under MaxInside.
type LimitError struct{ Needed, Max int }

func (e *LimitError) Error() string {
	return fmt.Sprintf("events need %d places together, max_inside is %d", e.Needed, e.Max)
}

func (s *Store) Limits(ctx context.Context) (l Limits, err error) {
	err = s.pool.QueryRow(ctx, `SELECT max_inside, max_rate FROM system_limits`).Scan(&l.MaxInside, &l.MaxRate)
	return l, err
}

func (s *Store) SetLimits(ctx context.Context, l Limits) error {
	return s.Apply(ctx, &l, nil)
}

// Wanted describes an event that should exist with these settings.
type Wanted struct {
	New   NewEvent
	Patch Patch
}

// Apply creates or updates events and sets the limits, all or nothing. Only the
// result has to fit, so room can move from one event to another.
func (s *Store) Apply(ctx context.Context, l *Limits, events []Wanted) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := lockLimits(ctx, tx); err != nil {
			return err
		}
		if l != nil {
			if _, err := tx.Exec(ctx, `UPDATE system_limits SET max_inside=$1, max_rate=$2`, l.MaxInside, l.MaxRate); err != nil {
				return err
			}
		}
		for _, w := range events {
			err := createEvent(ctx, tx, w.New)
			if err == nil || errors.Is(err, ErrExists) {
				err = updateEvent(ctx, tx, w.New.ID, w.New.Mode, w.Patch)
			}
			if err != nil {
				return fmt.Errorf("event %q: %w", w.New.ID, err)
			}
		}
		return checkLimits(ctx, tx)
	})
}

// lockLimits makes changes that need room run one at a time. It is taken before
// any event row, so that two changes cannot wait for each other.
func lockLimits(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, `SELECT 1 FROM system_limits FOR UPDATE`)
	return err
}

// checkLimits fails when session events may hold more people than allowed. An
// event counts in full from queueing on, so a lack of room shows before the
// opening. A closed one counts the people still inside; for its first seconds it
// counts in full, as claims that saw it open may still be committing.
func checkLimits(ctx context.Context, tx pgx.Tx) error {
	var e LimitError
	err := tx.QueryRow(ctx, `SELECT max_inside, (SELECT COALESCE(sum(CASE
			WHEN state <> 'closed' OR closed_at > now() - interval '10 seconds' THEN capacity
			ELSE (SELECT count(*) FROM slots WHERE event_id=e.id AND state='held' AND expires_at >= now() - `+graceSQL+`)
		END), 0) FROM events e WHERE mode='session' AND state <> 'scheduled')
		FROM system_limits`).Scan(&e.Max, &e.Needed)
	if err != nil {
		return err
	}
	if e.Max > 0 && e.Needed > e.Max {
		return &e
	}
	return nil
}
