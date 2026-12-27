package kafkaroom

import (
	"container/heap"
	"sync"
	"time"

	"github.com/dbphx/my-wr/internal/store"
)

// grace matches the Postgres store: how long an expired slot rests before
// someone else may take it.
const grace = 5 * time.Second

const (
	opCreate    = "create"
	opPatch     = "patch"
	opServe     = "serve"
	opClaim     = "claim"
	opConfirm   = "confirm"
	opHeartbeat = "heartbeat"
	opRelease   = "release"
)

// command is one record of the command log.
type command struct {
	ID     string          `json:"id"` // finds the caller waiting for the outcome
	Op     string          `json:"op"`
	Event  string          `json:"event,omitempty"`
	Claim  string          `json:"claim,omitempty"`
	User   string          `json:"user,omitempty"`
	No     int64           `json:"no,omitempty"` // ticket number, or the number called
	Issued int64           `json:"issued,omitempty"`
	New    *store.NewEvent `json:"new,omitempty"`
	Patch  *store.Patch    `json:"patch,omitempty"`
}

type outcome struct {
	claim store.Claim
	event store.Event
	err   error
}

const stateLost = "lost" // the slot expired and went to someone else

type claim struct {
	id, user string
	state    string
	expires  time.Time
	room     *room
	index    int // position in room.held
}

type room struct {
	event    store.Event
	closedAt time.Time
	free     int
	held     expiries
	owner    map[string]*claim // slots in use, by user
	tickets  map[int64]*claim  // tickets already exchanged
	recent   []time.Time       // when claims were made, for pacing
}

// machine is the state of all events. Every API applies the same log in the
// same order, so all of them reach the same decisions without coordinating.
// It must depend on nothing but the log: time comes from the broker.
type machine struct {
	mu     sync.Mutex
	now    time.Time
	rooms  map[string]*room
	claims map[string]*claim
}

func newMachine() *machine {
	return &machine{rooms: map[string]*room{}, claims: map[string]*claim{}}
}

func (m *machine) apply(c command, at time.Time) outcome {
	m.mu.Lock()
	defer m.mu.Unlock()
	if at.After(m.now) { // a new partition leader's clock may be behind
		m.now = at
	}
	switch c.Op {
	case opCreate:
		return m.create(*c.New)
	case opConfirm, opHeartbeat, opRelease:
		cl := m.claims[c.Claim]
		if cl == nil {
			return outcome{err: store.ErrNotFound}
		}
		return m.change(cl, c.Op)
	}
	r := m.rooms[c.Event]
	if r == nil {
		return outcome{err: store.ErrNotFound}
	}
	switch c.Op {
	case opPatch:
		err := m.patch(r, *c.Patch)
		return outcome{event: r.view(), err: err}
	case opServe:
		r.event.Issued = max(r.event.Issued, c.Issued)
		r.event.Serving = max(r.event.Serving, min(c.No, r.event.Issued))
		return outcome{}
	case opClaim:
		return m.claim(r, c)
	}
	return outcome{err: store.ErrNotFound}
}

func (m *machine) create(n store.NewEvent) outcome {
	if m.rooms[n.ID] != nil {
		return outcome{err: store.ErrExists}
	}
	m.rooms[n.ID] = &room{free: n.Capacity, owner: map[string]*claim{}, tickets: map[int64]*claim{},
		event: store.Event{ID: n.ID, Mode: n.Mode, State: store.StateScheduled, Capacity: n.Capacity,
			Rate: n.Rate, HoldSeconds: n.HoldSeconds, Gaps: []store.Gap{}}}
	return outcome{}
}

func (m *machine) patch(r *room, p store.Patch) error {
	if p.State != nil && !store.CanMove(r.event.State, *p.State) {
		return store.ErrBadTransition
	}
	if p.Capacity != nil {
		less := r.event.Capacity - *p.Capacity
		if spare := r.free + r.abandoned(m.now); less > spare {
			return &store.CapacityError{Min: r.event.Capacity - spare}
		}
		for r.free < less {
			r.drop(r.held[0], stateLost)
		}
		r.free -= less
		r.event.Capacity = *p.Capacity
	}
	if p.State != nil {
		if *p.State == store.StateClosed && r.event.State != store.StateClosed {
			r.closedAt = m.now
		}
		r.event.State = *p.State
	}
	if p.Rate != nil {
		r.event.Rate = *p.Rate
	}
	if p.HoldSeconds != nil {
		r.event.HoldSeconds = *p.HoldSeconds
	}
	return nil
}

func (m *machine) claim(r *room, c command) outcome {
	switch {
	case r.event.State != store.StateOpen:
		return outcome{err: store.ErrNotOpen}
	case c.No > r.event.Serving:
		return outcome{err: store.ErrNotCalled}
	}
	mine := r.owner[c.User]
	if mine != nil && mine.live(m.now) {
		if mine.state == store.SlotConfirmed {
			return outcome{err: store.ErrAlreadyConfirmed}
		}
		return outcome{claim: mine.view()}
	}
	if r.tickets[c.No] != nil {
		return outcome{err: store.ErrExpired}
	}
	if mine != nil {
		r.drop(mine, stateLost)
	}
	if r.free == 0 && len(r.held) > 0 && r.held[0].abandoned(m.now) {
		r.drop(r.held[0], stateLost)
	}
	if r.free == 0 {
		if r.soldOut() {
			return outcome{err: store.ErrSoldOut}
		}
		return outcome{err: store.ErrNoSlot}
	}
	cl := &claim{id: c.Claim, user: c.User, state: store.SlotHeld, room: r, expires: m.now.Add(r.hold())}
	r.free--
	heap.Push(&r.held, cl)
	r.owner[c.User], r.tickets[c.No], m.claims[cl.id] = cl, cl, cl
	r.recent = append(r.recent, m.now)
	return outcome{claim: cl.view()}
}

func (m *machine) change(cl *claim, op string) outcome {
	r, held := cl.room, cl.state == store.SlotHeld
	switch op {
	case opConfirm:
		if r.event.Mode != store.ModeInventory {
			return outcome{err: store.ErrWrongMode}
		}
		if held { // accepted after expiry while nobody else has the slot
			heap.Remove(&r.held, cl.index)
			cl.state = store.SlotConfirmed
		}
		if cl.state == store.SlotConfirmed {
			return outcome{claim: cl.view()}
		}
	case opHeartbeat:
		if r.event.Mode != store.ModeSession {
			return outcome{err: store.ErrWrongMode}
		}
		if held && cl.live(m.now) {
			cl.expires = m.now.Add(r.hold())
			heap.Fix(&r.held, cl.index)
			return outcome{claim: cl.view()}
		}
	case opRelease:
		if held {
			r.drop(cl, store.SlotReleased)
		}
		switch cl.state {
		case store.SlotReleased:
			return outcome{claim: cl.view()}
		case store.SlotConfirmed:
			return outcome{err: store.ErrAlreadyConfirmed}
		}
	}
	return outcome{err: store.ErrExpired}
}

func (cl *claim) live(now time.Time) bool {
	return cl.state == store.SlotConfirmed || cl.state == store.SlotHeld && cl.expires.After(now)
}

func (cl *claim) abandoned(now time.Time) bool { return cl.expires.Add(grace).Before(now) }

func (cl *claim) view() store.Claim {
	return store.Claim{ID: cl.id, Event: cl.room.event.ID, User: cl.user, State: cl.state, ExpiresAt: cl.expires}
}

func (r *room) hold() time.Duration { return time.Duration(r.event.HoldSeconds) * time.Second }

// drop takes a held slot back.
func (r *room) drop(cl *claim, state string) {
	heap.Remove(&r.held, cl.index)
	delete(r.owner, cl.user)
	cl.state = state
	r.free++
}

func (r *room) abandoned(now time.Time) int {
	n := 0
	for _, cl := range r.held {
		if cl.abandoned(now) {
			n++
		}
	}
	return n
}

func (r *room) soldOut() bool {
	return r.event.Mode == store.ModeInventory && r.free == 0 && len(r.held) == 0
}

func (r *room) view() store.Event {
	e := r.event
	e.SoldOut = r.soldOut()
	return e
}

func (m *machine) snapshot(now time.Time) map[string]store.Event {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]store.Event, len(m.rooms))
	for id, r := range m.rooms {
		if r.event.State != store.StateClosed || now.Sub(r.closedAt) < 24*time.Hour {
			out[id] = r.view()
		}
	}
	return out
}

func (m *machine) serving(event string) int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if r := m.rooms[event]; r != nil {
		return r.event.Serving
	}
	return 0
}

// ticketSpent reports whether a ticket was exchanged and its slot is gone.
func (m *machine) ticketSpent(event string, no int64, now time.Time) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	r := m.rooms[event]
	return r != nil && r.tickets[no] != nil && !r.tickets[no].live(now)
}

// supply counts reusable slots and the claims made within window.
func (m *machine) supply(event string, now time.Time, window time.Duration) (free, claims int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r := m.rooms[event]
	if r == nil {
		return 0, 0
	}
	for len(r.recent) > 0 && now.Sub(r.recent[0]) >= window {
		r.recent = r.recent[1:]
	}
	return r.free + r.abandoned(now), len(r.recent)
}

// expiries is a heap with the earliest expiry first.
type expiries []*claim

func (h expiries) Len() int           { return len(h) }
func (h expiries) Less(i, j int) bool { return h[i].expires.Before(h[j].expires) }
func (h expiries) Swap(i, j int)      { h[i], h[j] = h[j], h[i]; h[i].index, h[j].index = i, j }
func (h *expiries) Push(x any)        { c := x.(*claim); c.index = len(*h); *h = append(*h, c) }
func (h *expiries) Pop() any {
	old := *h
	c := old[len(old)-1]
	old[len(old)-1] = nil
	*h = old[:len(old)-1]
	return c
}
