// Package store keeps the durable truth in Postgres: events, slots and claims.
package store

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var schema string

const (
	ModeInventory = "inventory"
	ModeSession   = "session"

	StateScheduled = "scheduled"
	StateQueueing  = "queueing"
	StateOpen      = "open"
	StatePaused    = "paused"
	StateClosed    = "closed"

	SlotHeld      = "held"
	SlotConfirmed = "confirmed"
	SlotReleased  = "released"

	// An expired slot waits this long before another user may take it, to
	// absorb clock skew with the system honouring the pass.
	graceSQL = `interval '5 seconds'`
)

var (
	ErrNotFound         = errors.New("not found")
	ErrExists           = errors.New("already exists")
	ErrNotCalled        = errors.New("ticket not called yet")
	ErrNotOpen          = errors.New("event is not open")
	ErrNoSlot           = errors.New("no slot available right now")
	ErrSoldOut          = errors.New("sold out")
	ErrExpired          = errors.New("claim expired or released")
	ErrAlreadyConfirmed = errors.New("already confirmed")
	ErrWrongMode        = errors.New("operation not supported by the event mode")
	ErrBadTransition    = errors.New("state transition not allowed")
	ErrStaleEpoch       = errors.New("stale epoch")
	ErrFixedTurn        = errors.New("a fixed turn cannot be extended")
)

// CapacityError reports the lowest capacity currently possible.
type CapacityError struct{ Min int }

func (e *CapacityError) Error() string {
	return fmt.Sprintf("capacity cannot go below %d slots in use", e.Min)
}

type Store struct{ pool *pgxpool.Pool }

func Open(ctx context.Context, url string, maxConns int32) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = maxConns
	cfg.ConnConfig.ConnectTimeout = 3 * time.Second
	// Drop clients whose host vanished within seconds, so a lost leader's lock
	// and unfinished transactions do not block everyone else.
	for k, v := range map[string]string{
		"tcp_keepalives_idle": "5", "tcp_keepalives_interval": "2", "tcp_keepalives_count": "3",
		"tcp_user_timeout": "10000", "idle_in_transaction_session_timeout": "10000",
	} {
		cfg.ConnConfig.RuntimeParams[k] = v
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &Store{pool: pool}, nil
}

func (s *Store) Close()                         { s.pool.Close() }
func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

// Migrate applies the idempotent schema; concurrent callers are serialised.
func (s *Store) Migrate(ctx context.Context) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(7201001)`); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, schema)
		return err
	})
}

// Leader holds a session-level advisory lock on a dedicated connection.
type Leader struct{ conn *pgxpool.Conn }

// TryLead returns nil without error when another process leads.
func (s *Store) TryLead(ctx context.Context, key int64) (*Leader, error) {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	var ok bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, key).Scan(&ok); err != nil || !ok {
		conn.Release()
		return nil, err
	}
	return &Leader{conn: conn}, nil
}

// Check fails once the session, and with it the lock, is gone.
func (l *Leader) Check(ctx context.Context) error { return l.conn.Ping(ctx) }

// Resign closes the session, which releases the lock.
func (l *Leader) Resign(ctx context.Context) { l.conn.Hijack().Close(ctx) }
