// Package httpapi exposes the waiting room over HTTP.
package httpapi

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/dbphx/my-wr/internal/metrics"
	"github.com/dbphx/my-wr/internal/queue"
	"github.com/dbphx/my-wr/internal/store"
	"github.com/dbphx/my-wr/internal/token"
)

const (
	maxBody        = 8 << 10
	refreshEvery   = time.Second
	requestTimeout = 3 * time.Second
	claimWait      = time.Second
	lookupTimeout  = 500 * time.Millisecond
	adminTimeout   = time.Minute // creating a large event inserts a row per slot
)

type Config struct {
	PartnerKey string // authenticates the main system
	AdminKey   string
	MaxClaims  int // claims processed at once; protects Postgres
}

// Store keeps events and slots.
type Store interface {
	Snapshot(ctx context.Context) (map[string]store.Event, error)
	CreateEvent(ctx context.Context, e store.NewEvent) error
	UpdateEvent(ctx context.Context, id string, p store.Patch) (store.Event, error)
	Claim(ctx context.Context, event, user string, no int64) (store.Claim, error)
	TicketSpent(ctx context.Context, event string, no int64) (bool, error)
	Confirm(ctx context.Context, claimID string) (store.Claim, error)
	Heartbeat(ctx context.Context, claimID string) (store.Claim, error)
	Release(ctx context.Context, claimID string) (store.Claim, error)
}

// limiter is a Store with limits shared by all events.
type limiter interface {
	Limits(ctx context.Context) (store.Limits, error)
	SetLimits(ctx context.Context, l store.Limits) error
}

// Queue hands out numbers and knows the last one called.
type Queue interface {
	Join(ctx context.Context, event, user string, replace int64) (int64, error)
	Cursor(ctx context.Context, event string) (int64, error)
}

type Server struct {
	store  Store
	queue  Queue
	tokens *token.Service
	cfg    Config
	mux    *http.ServeMux
	claims chan struct{}
	lookup chan struct{}
	// events is refreshed in the background, so clients polling never reach Postgres.
	events  atomic.Pointer[map[string]store.Event]
	cursors cursors
}

func New(s Store, q Queue, t *token.Service, cfg Config) *Server {
	h := &Server{store: s, queue: q, tokens: t, cfg: cfg, mux: http.NewServeMux(), claims: make(chan struct{}, cfg.MaxClaims), lookup: make(chan struct{}, max(1, cfg.MaxClaims/4))}
	h.cursors = cursors{read: q.Cursor, last: map[string]cursor{}}
	h.handle("POST /events/{id}/tickets", h.join)
	h.handle("GET /events/{id}/status", h.status)
	h.handle("POST /events/{id}/claims", h.claim)
	h.handle("POST /claims/{id}/confirm", h.partner(func(ctx context.Context, id string) (store.Claim, error) {
		c, err := s.Confirm(ctx, id)
		if errors.Is(err, store.ErrExpired) {
			// The slot has moved on; the main system has to refund.
			err = &apiError{code: 409, name: "slot_lost"}
		}
		return c, err
	}))
	h.handle("POST /claims/{id}/heartbeat", h.partner(s.Heartbeat))
	h.handle("POST /claims/{id}/release", h.partner(s.Release))
	h.handle("POST /admin/events", h.createEvent)
	h.handle("PATCH /admin/events/{id}", h.updateEvent)
	if l, ok := s.(limiter); ok {
		h.handle("GET /admin/system", h.systemLimits(l))
		h.handle("PUT /admin/system", h.setSystemLimits(l))
	}
	h.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	h.mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		// Stale data is still useful; only an instance that never loaded any is not ready.
		if h.events.Load() == nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	h.mux.Handle("GET /metrics", promhttp.Handler())
	return h
}

func (h *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) { h.mux.ServeHTTP(w, r) }

// Refresh reloads the event snapshot. On error the previous one stays.
func (h *Server) Refresh(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	events, err := h.store.Snapshot(ctx)
	if err != nil {
		metrics.SnapshotErrors.Inc()
		return err
	}
	h.events.Store(&events)
	h.cursors.keep(events)
	return nil
}

// Run keeps the snapshot fresh until ctx ends.
func (h *Server) Run(ctx context.Context) {
	t := time.NewTicker(refreshEvery)
	defer t.Stop()
	for {
		if err := h.Refresh(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("snapshot", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// apiError is a response the client can act on.
type apiError struct {
	code  int
	name  string
	retry int // seconds, sent as Retry-After when set
	extra map[string]any
}

func (e *apiError) Error() string { return e.name }

var (
	errUnauthorized = &apiError{code: 401, name: "unauthorized"}
	errBusy         = &apiError{code: 503, name: "busy", retry: 2}
)

func badRequest(why string) error { return &apiError{code: 400, name: "bad_request: " + why} }

var known = []struct {
	err  error
	resp *apiError
}{
	{store.ErrNotFound, &apiError{code: 404, name: "not_found"}},
	{store.ErrExists, &apiError{code: 409, name: "already_exists"}},
	{store.ErrNotCalled, &apiError{code: 409, name: "not_called", retry: 2}},
	{store.ErrNotOpen, &apiError{code: 409, name: "not_open"}},
	{store.ErrNoSlot, &apiError{code: 409, name: "no_slot", retry: 2}},
	{store.ErrSoldOut, &apiError{code: 410, name: "sold_out"}},
	{store.ErrExpired, &apiError{code: 410, name: "claim_expired"}},
	{store.ErrAlreadyConfirmed, &apiError{code: 409, name: "already_confirmed"}},
	{store.ErrWrongMode, &apiError{code: 409, name: "wrong_mode"}},
	{store.ErrFixedTurn, &apiError{code: 409, name: "fixed_turn"}},
	{store.ErrDrawFixed, &apiError{code: 409, name: "draw_fixed"}},
	{store.ErrBadTransition, &apiError{code: 409, name: "bad_transition"}},
	{queue.ErrRecovering, &apiError{code: 503, name: "recovering", retry: 2}},
	{queue.ErrExhausted, &apiError{code: 503, name: "recovering", retry: 2}},
	{queue.ErrOverloaded, errBusy},
	{queue.ErrClosed, errBusy},
}

func toAPIError(err error) *apiError {
	var ae *apiError
	if errors.As(err, &ae) {
		return ae
	}
	var ce *store.CapacityError
	if errors.As(err, &ce) {
		return &apiError{code: 409, name: "capacity_in_use", extra: map[string]any{"min_capacity": ce.Min}}
	}
	var le *store.LimitError
	if errors.As(err, &le) {
		return &apiError{code: 409, name: "system_limit", extra: map[string]any{"needed": le.Needed, "max_inside": le.Max}}
	}
	for _, k := range known {
		if errors.Is(err, k.err) {
			return k.resp
		}
	}
	return nil
}

type handler func(r *http.Request) (code int, body any, err error)

func (h *Server) handle(pattern string, fn handler) {
	h.mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		limit := requestTimeout
		if strings.Contains(pattern, " /admin/") && allowed(r, h.cfg.AdminKey) {
			limit = adminTimeout
			http.NewResponseController(w).SetWriteDeadline(start.Add(limit + 5*time.Second))
		}
		ctx, cancel := context.WithTimeout(r.Context(), limit)
		defer cancel()
		r = r.WithContext(ctx)
		r.Body = http.MaxBytesReader(w, r.Body, maxBody)
		code, body, err := fn(r)
		w.Header().Set("Cache-Control", "no-store")
		if err != nil {
			ae := toAPIError(err)
			if ae == nil {
				// Dependencies fail here; tell clients to come back rather than give up.
				if r.Context().Err() == nil {
					slog.Error("request", "route", pattern, "err", err)
				}
				ae = &apiError{code: 503, name: "unavailable", retry: 2}
			}
			if ae.retry > 0 {
				w.Header().Set("Retry-After", strconv.Itoa(ae.retry))
			}
			out := map[string]any{"error": ae.name}
			for k, v := range ae.extra {
				out[k] = v
			}
			code, body = ae.code, out
		}
		if r.Method == http.MethodGet && !strings.Contains(pattern, " /admin/") && (code == http.StatusOK || code == http.StatusNotFound) {
			w.Header().Set("Cache-Control", "public, max-age=1")
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		json.NewEncoder(w).Encode(body)
		metrics.Requests.WithLabelValues(pattern, strconv.Itoa(code)).Observe(time.Since(start).Seconds())
	})
}

func (h *Server) event(r *http.Request) (store.Event, error) {
	events := h.events.Load()
	if events == nil {
		return store.Event{}, errBusy
	}
	e, ok := (*events)[r.PathValue("id")]
	if !ok {
		return e, store.ErrNotFound
	}
	return e, nil
}

func decode(r *http.Request, into any) error {
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	if err := d.Decode(into); err != nil {
		return badRequest("invalid JSON body")
	}
	if _, err := d.Token(); err != io.EOF {
		return badRequest("unexpected data after JSON body")
	}
	return nil
}

func allowed(r *http.Request, key string) bool {
	return key != "" && subtle.ConstantTimeCompare([]byte(r.Header.Get("X-API-Key")), []byte(key)) == 1
}

func (h *Server) join(r *http.Request) (int, any, error) {
	raw, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return 0, nil, errUnauthorized
	}
	user, err := h.tokens.VerifyUser(raw)
	if err != nil {
		return 0, nil, errUnauthorized
	}
	e, err := h.event(r)
	if err != nil {
		return 0, nil, err
	}
	if e.State == store.StateScheduled || e.State == store.StateClosed {
		return 0, nil, store.ErrNotOpen
	}
	no, err := h.queue.Join(r.Context(), e.ID, user, 0)
	if err != nil {
		return 0, nil, err
	}
	pos, drawn := e.Position(no)
	if drawn && pos <= e.Serving && !e.SoldOut && h.ticketSpent(r.Context(), e.ID, pos) {
		// Someone whose slot ran out starts again at the back of the queue.
		if no, err = h.queue.Join(r.Context(), e.ID, user, no); err != nil {
			return 0, nil, err
		}
		pos, _ = e.Position(no)
	}
	ticket, err := h.tokens.SignTicket(e.ID, user, no)
	if !drawn {
		return http.StatusOK, map[string]any{"ticket": ticket, "drawing": true}, err
	}
	return http.StatusOK, map[string]any{"ticket": ticket, "number": pos}, err
}

// ticketSpent is best effort: when Postgres is busy or down the user keeps the
// ticket they have, and a spent one is reported when they try to claim.
func (h *Server) ticketSpent(ctx context.Context, event string, no int64) bool {
	ctx, cancel := context.WithTimeout(ctx, lookupTimeout)
	defer cancel()
	select {
	case h.lookup <- struct{}{}:
		defer func() { <-h.lookup }()
	case <-ctx.Done():
		return false
	}
	spent, err := h.store.TicketSpent(ctx, event, no)
	return err == nil && spent
}

func (h *Server) status(r *http.Request) (int, any, error) {
	e, err := h.event(r)
	if err != nil {
		return 0, nil, err
	}
	out := map[string]any{
		"state": e.State, "serving": h.cursors.serving(e), "rate": e.Rate, "gaps": e.Gaps, "sold_out": e.SoldOut,
		"poll_after": map[string]int{"min_seconds": 2, "max_seconds": 30},
	}
	if e.Draw { // enough for everyone to work out their own position
		out["draw"] = map[string]any{"done": e.DrawSeed != "", "seed": e.DrawSeed, "to": e.DrawTo}
	}
	return http.StatusOK, out, nil
}

func (h *Server) claim(r *http.Request) (int, any, error) {
	var body struct {
		Ticket string `json:"ticket"`
	}
	if err := decode(r, &body); err != nil {
		return 0, nil, err
	}
	e, err := h.event(r)
	if err != nil {
		return 0, nil, err
	}
	t, err := h.tokens.ParseTicket(body.Ticket)
	if err != nil || t.Event != e.ID {
		return 0, nil, errUnauthorized
	}
	// From here on the position is the person's number: Postgres knows no other.
	// A snapshot from before joining may not have the final draw setting.
	pos, drawn := e.Position(t.No)
	if !drawn || e.State == store.StateScheduled || pos > h.cursors.serving(e) {
		return 0, nil, store.ErrNotCalled
	}
	wait := time.NewTimer(claimWait)
	defer wait.Stop()
	select {
	case h.claims <- struct{}{}:
		defer func() { <-h.claims }()
	case <-wait.C:
		return 0, nil, errBusy
	case <-r.Context().Done():
		return 0, nil, r.Context().Err()
	}
	c, err := h.store.Claim(r.Context(), e.ID, t.User, pos)
	if err != nil {
		return 0, nil, err
	}
	return h.claimBody(c)
}

func (h *Server) claimBody(c store.Claim) (int, any, error) {
	out := map[string]any{"claim_id": c.ID, "state": c.State}
	if c.State == store.SlotHeld {
		pass, err := h.tokens.SignPass(c.Event, c.User, c.ID, c.ExpiresAt)
		if err != nil {
			return 0, nil, err
		}
		out["pass"], out["expires_at"] = pass, c.ExpiresAt
	}
	return http.StatusOK, out, nil
}

func (h *Server) partner(op func(context.Context, string) (store.Claim, error)) handler {
	return func(r *http.Request) (int, any, error) {
		if !allowed(r, h.cfg.PartnerKey) {
			return 0, nil, errUnauthorized
		}
		c, err := op(r.Context(), r.PathValue("id"))
		if err != nil {
			return 0, nil, err
		}
		return h.claimBody(c)
	}
}

func (h *Server) createEvent(r *http.Request) (int, any, error) {
	if !allowed(r, h.cfg.AdminKey) {
		return 0, nil, errUnauthorized
	}
	var e store.NewEvent
	if err := decode(r, &e); err != nil {
		return 0, nil, err
	}
	if err := e.Validate(); err != nil {
		return 0, nil, badRequest(err.Error())
	}
	if err := h.store.CreateEvent(r.Context(), e); err != nil {
		return 0, nil, err
	}
	h.Refresh(r.Context())
	return http.StatusCreated, map[string]any{"id": e.ID, "state": store.StateScheduled}, nil
}

func (h *Server) updateEvent(r *http.Request) (int, any, error) {
	if !allowed(r, h.cfg.AdminKey) {
		return 0, nil, errUnauthorized
	}
	var p store.Patch
	if err := decode(r, &p); err != nil {
		return 0, nil, err
	}
	if err := p.Validate(); err != nil {
		return 0, nil, badRequest(err.Error())
	}
	e, err := h.store.UpdateEvent(r.Context(), r.PathValue("id"), p)
	if err != nil {
		return 0, nil, err
	}
	h.Refresh(r.Context())
	return http.StatusOK, e, nil
}

func (h *Server) systemLimits(s limiter) handler {
	return func(r *http.Request) (int, any, error) {
		if !allowed(r, h.cfg.AdminKey) {
			return 0, nil, errUnauthorized
		}
		l, err := s.Limits(r.Context())
		return http.StatusOK, l, err
	}
}

func (h *Server) setSystemLimits(s limiter) handler {
	return func(r *http.Request) (int, any, error) {
		if !allowed(r, h.cfg.AdminKey) {
			return 0, nil, errUnauthorized
		}
		var in struct { // both are required: a forgotten one must not lift a limit
			MaxInside *int `json:"max_inside"`
			MaxRate   *int `json:"max_rate"`
		}
		if err := decode(r, &in); err != nil {
			return 0, nil, err
		}
		if in.MaxInside == nil || in.MaxRate == nil {
			return 0, nil, badRequest("max_inside and max_rate are required")
		}
		l := store.Limits{MaxInside: *in.MaxInside, MaxRate: *in.MaxRate}
		if err := l.Validate(); err != nil {
			return 0, nil, badRequest(err.Error())
		}
		return http.StatusOK, l, s.SetLimits(r.Context(), l)
	}
}
