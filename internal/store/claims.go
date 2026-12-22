package store

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Claim is a ticket exchanged for a slot.
type Claim struct {
	ID        string
	Event     string
	User      string
	State     string // held, confirmed or released
	ExpiresAt time.Time
}

// Claim exchanges a called ticket for a slot. Repeating it returns the same claim.
func (s *Store) Claim(ctx context.Context, event, user string, no int64) (Claim, error) {
	out := Claim{Event: event, User: user, State: SlotHeld}
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		// All claims of one user run one at a time.
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1 || '/' || $2, 0))`, event, user); err != nil {
			return err
		}
		var mode, state string
		var serving int64
		var hold int
		err := tx.QueryRow(ctx, `SELECT mode, state, serving, hold_seconds FROM events WHERE id=$1`, event).
			Scan(&mode, &state, &serving, &hold)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			return ErrNotFound
		case err != nil:
			return err
		case state != StateOpen:
			return ErrNotOpen
		case no > serving:
			return ErrNotCalled
		}

		// Everything this user already has, locked so it cannot move under us.
		var slotID int64
		var owned string
		var expires *time.Time
		var live bool
		err = tx.QueryRow(ctx, `SELECT id, state, claim_id::text, expires_at, state='confirmed' OR expires_at > now()
			FROM slots WHERE event_id=$1 AND user_id=$2 AND state<>'free' FOR UPDATE`, event, user).
			Scan(&slotID, &state, &owned, &expires, &live)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		hasSlot := err == nil

		var prior string
		err = tx.QueryRow(ctx, `SELECT id::text FROM claims WHERE event_id=$1 AND ticket_no=$2`, event, no).Scan(&prior)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if hasSlot && live {
			if state == SlotConfirmed {
				return ErrAlreadyConfirmed
			}
			out.ID, out.ExpiresAt = owned, *expires
			return nil
		}
		if prior != "" {
			return ErrExpired
		}
		if !hasSlot {
			if slotID, err = pickSlot(ctx, tx, event, mode); err != nil {
				return err
			}
		}

		out.ID = uuid.NewString()
		if err := tx.QueryRow(ctx, `UPDATE slots SET state='held', user_id=$2, claim_id=$3,
			expires_at=now()+make_interval(secs=>$4) WHERE id=$1 RETURNING expires_at`,
			slotID, user, out.ID, hold).Scan(&out.ExpiresAt); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO claims (event_id, ticket_no, id, user_id, slot_id) VALUES ($1,$2,$3,$4,$5)`,
			event, no, out.ID, user, slotID)
		return err
	})
	if err != nil {
		return Claim{}, err
	}
	return out, nil
}

func pickSlot(ctx context.Context, tx pgx.Tx, event, mode string) (int64, error) {
	var id int64
	for _, q := range []string{
		`SELECT id FROM slots WHERE event_id=$1 AND state='free' LIMIT 1 FOR UPDATE SKIP LOCKED`,
		`SELECT id FROM slots WHERE event_id=$1 AND state='held' AND expires_at < now() - ` + graceSQL + `
			ORDER BY expires_at LIMIT 1 FOR UPDATE SKIP LOCKED`,
	} {
		err := tx.QueryRow(ctx, q, event).Scan(&id)
		if err == nil || !errors.Is(err, pgx.ErrNoRows) {
			return id, err
		}
	}
	if mode == ModeInventory {
		var left bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM slots WHERE event_id=$1 AND state='free')
			OR EXISTS (SELECT 1 FROM slots WHERE event_id=$1 AND state='held')`, event).Scan(&left); err != nil {
			return 0, err
		}
		if !left {
			return 0, ErrSoldOut
		}
	}
	return 0, ErrNoSlot
}

// TicketSpent reports whether a ticket was exchanged and its slot is gone.
func (s *Store) TicketSpent(ctx context.Context, event string, no int64) (bool, error) {
	var spent bool
	err := s.pool.QueryRow(ctx, `SELECT NOT EXISTS (SELECT 1 FROM slots s WHERE s.id=c.slot_id AND s.claim_id=c.id
			AND (s.state='confirmed' OR s.expires_at > now()))
		FROM claims c WHERE c.event_id=$1 AND c.ticket_no=$2`, event, no).Scan(&spent)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	return spent, err
}

// Confirm consumes the slot for good. It is accepted after expiry as long as
// nobody else has taken the slot.
func (s *Store) Confirm(ctx context.Context, claimID string) (Claim, error) {
	return s.change(ctx, claimID, ModeInventory,
		`UPDATE slots SET state='confirmed', expires_at=NULL WHERE id=$1 AND claim_id=$2 AND state='held'
		 RETURNING expires_at`, SlotConfirmed)
}

// Heartbeat extends an unexpired session slot.
func (s *Store) Heartbeat(ctx context.Context, claimID string) (Claim, error) {
	return s.change(ctx, claimID, ModeSession,
		`UPDATE slots s SET expires_at=now()+make_interval(secs=>e.hold_seconds) FROM events e
		 WHERE s.id=$1 AND s.claim_id=$2 AND s.state='held' AND s.expires_at > now() AND e.id=s.event_id
		 RETURNING s.expires_at`, SlotHeld)
}

// Release returns the slot early.
func (s *Store) Release(ctx context.Context, claimID string) (Claim, error) {
	return s.change(ctx, claimID, "",
		`WITH c AS (UPDATE claims SET released=true WHERE id=$2 AND EXISTS
			(SELECT 1 FROM slots WHERE id=$1 AND claim_id=$2 AND state='held'))
		 UPDATE slots SET state='free', user_id=NULL, claim_id=NULL, expires_at=NULL
		 WHERE id=$1 AND claim_id=$2 AND state='held' RETURNING expires_at`, SlotReleased)
}

// change runs one conditional slot update and explains why it did not apply.
func (s *Store) change(ctx context.Context, claimID, mode, update, result string) (Claim, error) {
	id, err := uuid.Parse(claimID)
	if err != nil {
		return Claim{}, ErrNotFound
	}
	c := Claim{ID: id.String(), State: result}
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var slotID int64
		var eventMode string
		err := tx.QueryRow(ctx, `SELECT c.event_id, c.user_id, c.slot_id, e.mode
			FROM claims c JOIN events e ON e.id=c.event_id WHERE c.id=$1`, id).Scan(&c.Event, &c.User, &slotID, &eventMode)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		} else if err != nil {
			return err
		}
		if mode != "" && mode != eventMode {
			return ErrWrongMode
		}
		var expires *time.Time
		err = tx.QueryRow(ctx, update, slotID, id).Scan(&expires)
		if err == nil {
			if expires != nil {
				c.ExpiresAt = *expires
			}
			return nil
		} else if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		var confirmed, released bool
		if err := tx.QueryRow(ctx, `SELECT released, EXISTS (SELECT 1 FROM slots s WHERE s.id=c.slot_id
			AND s.claim_id=c.id AND s.state='confirmed') FROM claims c WHERE c.id=$1`, id).Scan(&released, &confirmed); err != nil {
			return err
		}
		switch {
		case confirmed && result == SlotConfirmed, released && result == SlotReleased:
			return nil
		case confirmed:
			return ErrAlreadyConfirmed
		}
		return ErrExpired
	})
	return c, err
}
