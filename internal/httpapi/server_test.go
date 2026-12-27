package httpapi

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"

	"github.com/dbphx/my-wr/internal/controller"
	"github.com/dbphx/my-wr/internal/queue"
	"github.com/dbphx/my-wr/internal/store"
	"github.com/dbphx/my-wr/internal/testenv"
	"github.com/dbphx/my-wr/internal/token"
)

var ctx = context.Background()

type env struct {
	t     *testing.T
	h     *Server
	ctl   *controller.Controller
	store *store.Store
	queue *queue.Queue
	key   ed25519.PrivateKey
	ev    string
}

func setup(t *testing.T, mode string, capacity int) *env {
	t.Helper()
	s, err := store.Open(ctx, testenv.Database(t, "wr_httpapi"), 10)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	r := redis.NewClient(&redis.Options{Addr: testenv.Must(t, "TEST_REDIS_C"), MaxRetries: -1})
	q := queue.New(r, 0)
	t.Cleanup(func() { q.Close(); r.Close() })
	_, sign, _ := ed25519.GenerateKey(nil)
	pub, user, _ := ed25519.GenerateKey(nil)
	e := &env{t: t, store: s, queue: q, key: user, ev: testenv.EventID(),
		h:   New(s, q, token.New(sign, pub), Config{PartnerKey: "partner", AdminKey: "admin", MaxClaims: 8}),
		ctl: controller.New(s, q, controller.Config{Block: 1000, Window: 10 * time.Second})}
	e.want(201, "POST", "/admin/events", "", "admin", map[string]any{
		"id": e.ev, "mode": mode, "capacity": capacity, "rate": 100, "hold_seconds": 60})
	e.want(200, "PATCH", "/admin/events/"+e.ev, "", "admin", map[string]any{"state": "open"})
	t.Cleanup(func() { c := store.StateClosed; s.UpdateEvent(ctx, e.ev, store.Patch{State: &c}) })
	// A busy machine can push the first installation to a later tick.
	for range 10 {
		e.tick()
		if m, err := q.Meta(ctx, e.ev); err == nil && m.Valid {
			return e
		}
	}
	t.Fatal("queue never became ready")
	return nil
}

func (e *env) tick() {
	e.t.Helper()
	if err := e.ctl.Tick(ctx); err != nil {
		e.t.Fatal(err)
	}
	if err := e.h.Refresh(ctx); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) user(id string) string {
	s, _ := jwt.NewWithClaims(jwt.SigningMethodEdDSA, jwt.MapClaims{
		"sub": id, "exp": time.Now().Add(time.Hour).Unix()}).SignedString(e.key)
	return s
}

func (e *env) do(method, path, bearer, apiKey string, body any) (int, map[string]any, http.Header) {
	e.t.Helper()
	b, _ := json.Marshal(body)
	r := httptest.NewRequest(method, path, bytes.NewReader(b))
	if bearer != "" {
		r.Header.Set("Authorization", "Bearer "+bearer)
	}
	if apiKey != "" {
		r.Header.Set("X-API-Key", apiKey)
	}
	w := httptest.NewRecorder()
	e.h.ServeHTTP(w, r)
	out := map[string]any{}
	json.Unmarshal(w.Body.Bytes(), &out)
	return w.Code, out, w.Header()
}

func (e *env) want(code int, method, path, bearer, apiKey string, body any) map[string]any {
	e.t.Helper()
	got, out, _ := e.do(method, path, bearer, apiKey, body)
	if got != code {
		e.t.Fatalf("%s %s: %d %v, want %d", method, path, got, out, code)
	}
	return out
}

func (e *env) join(user string) (string, float64) {
	e.t.Helper()
	out := e.want(200, "POST", "/events/"+e.ev+"/tickets", e.user(user), "", nil)
	return out["ticket"].(string), out["number"].(float64)
}

func (e *env) claim(code int, ticket string) map[string]any {
	e.t.Helper()
	return e.want(code, "POST", "/events/"+e.ev+"/claims", "", "", map[string]any{"ticket": ticket})
}

func (e *env) sql(q string, args ...any) {
	e.t.Helper()
	c, err := pgx.Connect(ctx, testenv.Database(e.t, "wr_httpapi"))
	if err != nil {
		e.t.Fatal(err)
	}
	defer c.Close(ctx)
	if _, err := c.Exec(ctx, q, args...); err != nil {
		e.t.Fatal(err)
	}
}

func TestInventoryFlow(t *testing.T) {
	e := setup(t, "inventory", 1)
	a, n := e.join("a")
	if _, again := e.join("a"); n != 1 || again != 1 {
		t.Fatalf("numbers %v %v", n, again)
	}
	b, _ := e.join("b")
	if out := e.claim(409, a); out["error"] != "not_called" {
		t.Fatal(out)
	}
	e.tick()
	c := e.claim(200, a)
	if again := e.claim(200, a); again["claim_id"] != c["claim_id"] || c["pass"] == "" {
		t.Fatal(c, again)
	}
	path := "/claims/" + c["claim_id"].(string)
	e.want(401, "POST", path+"/confirm", "", "", nil)
	e.want(401, "POST", path+"/confirm", "", "admin", nil)
	e.want(200, "POST", path+"/confirm", "", "partner", nil)
	e.want(200, "POST", path+"/confirm", "", "partner", nil)
	e.sql(`UPDATE events SET serving=issued WHERE id=$1`, e.ev)
	e.tick()
	e.claim(410, b)
	if st := e.want(200, "GET", "/events/"+e.ev+"/status", "", "", nil); st["sold_out"] != true || st["serving"] != 2.0 {
		t.Fatal(st)
	}
}

func TestSessionFlow(t *testing.T) {
	e := setup(t, "session", 1)
	a, _ := e.join("a")
	b, _ := e.join("b")
	e.tick()
	c := e.claim(200, a)
	path := "/claims/" + c["claim_id"].(string)
	if hb := e.want(200, "POST", path+"/heartbeat", "", "partner", nil); hb["pass"] == nil {
		t.Fatal(hb)
	}
	e.want(200, "POST", path+"/release", "", "partner", nil)
	e.want(410, "POST", path+"/heartbeat", "", "partner", nil)
	e.tick()
	e.claim(200, b)
}

func TestExpiredUserGoesToTheBack(t *testing.T) {
	e := setup(t, "inventory", 2)
	a, _ := e.join("a")
	e.join("b")
	e.tick()
	c := e.claim(200, a)
	if _, n := e.join("a"); n != 1 {
		t.Fatalf("user with a live slot got number %v", n)
	}
	e.sql(`UPDATE slots SET expires_at=now()-interval '1 minute' WHERE claim_id=$1`, c["claim_id"])
	if out := e.claim(410, a); out["error"] != "claim_expired" {
		t.Fatal(out)
	}
	if _, n := e.join("a"); n != 3 {
		t.Fatalf("got number %v, want 3", n)
	}
}

func TestAuthAndValidation(t *testing.T) {
	e := setup(t, "inventory", 1)
	tickets := "/events/" + e.ev + "/tickets"
	e.want(401, "POST", tickets, "", "", nil)
	e.want(401, "POST", tickets, "garbage", "", nil)
	e.want(401, "POST", "/admin/events", "", "partner", nil)
	e.want(401, "POST", "/events/"+e.ev+"/claims", "", "", map[string]any{"ticket": "x"})
	e.want(404, "POST", "/claims/not-a-uuid/confirm", "", "partner", nil)
	e.want(409, "POST", "/admin/events", "", "admin", map[string]any{
		"id": e.ev, "mode": "inventory", "capacity": 1, "rate": 1, "hold_seconds": 1})
	for _, bad := range []map[string]any{
		{"id": "Bad Id", "mode": "inventory", "capacity": 1, "rate": 1, "hold_seconds": 1},
		{"id": "ok", "mode": "other", "capacity": 1, "rate": 1, "hold_seconds": 1},
		{"id": "ok", "mode": "session", "capacity": -1, "rate": 1, "hold_seconds": 1},
		{"id": "ok", "mode": "session", "capacity": 1, "rate": 0, "hold_seconds": 1},
		{"id": "ok", "mode": "session", "capacity": 1, "rate": 1, "hold_seconds": 0},
		{"id": "ok", "mode": "session", "capacity": 1, "rate": 1, "hold_seconds": 1, "typo": 1},
	} {
		e.want(400, "POST", "/admin/events", "", "admin", bad)
	}
	e.want(400, "PATCH", "/admin/events/"+e.ev, "", "admin", map[string]any{"rate": 0})
	e.want(400, "PATCH", "/admin/events/"+e.ev, "", "admin", map[string]any{"state": "nope"})

	other := setup(t, "inventory", 1)
	tk, _ := e.join("a")
	other.want(401, "POST", "/events/"+other.ev+"/claims", "", "", map[string]any{"ticket": tk})
}

// Everything a waiting crowd calls keeps working from memory without Postgres.
func TestServesFromSnapshotWithoutPostgres(t *testing.T) {
	e := setup(t, "inventory", 1)
	e.store.Close()
	if err := e.h.Refresh(ctx); err == nil {
		t.Fatal("refresh should fail")
	}
	code, st, h := e.do("GET", "/events/"+e.ev+"/status", "", "", nil)
	if code != 200 || st["state"] != "open" || h.Get("Cache-Control") != "public, max-age=1" {
		t.Fatal(code, st, h)
	}
	e.join("a")
	for i := range 100 {
		e.want(404, "GET", fmt.Sprintf("/events/x%d/status", i), "", "", nil)
	}
}

func TestCalledUserRejoinsWithoutPostgres(t *testing.T) {
	e := setup(t, "inventory", 1)
	e.join("a")
	e.tick()
	e.store.Close()
	if _, n := e.join("a"); n != 1 {
		t.Fatalf("number %v", n)
	}
}

func TestLateConfirmTellsPartnerToRefund(t *testing.T) {
	e := setup(t, "inventory", 1)
	a, _ := e.join("a")
	b, _ := e.join("b")
	e.tick()
	c := e.claim(200, a)
	e.sql(`UPDATE slots SET expires_at=now()-interval '1 minute' WHERE event_id=$1`, e.ev)
	e.sql(`UPDATE events SET serving=issued WHERE id=$1`, e.ev)
	e.tick()
	e.claim(200, b)
	if out := e.want(409, "POST", "/claims/"+c["claim_id"].(string)+"/confirm", "", "partner", nil); out["error"] != "slot_lost" {
		t.Fatal(out)
	}
}

func TestLargestEventCanBeCreated(t *testing.T) {
	e := setup(t, "session", 1)
	e.want(201, "POST", "/admin/events", "", "admin", map[string]any{
		"id": e.ev + "x", "mode": "session", "capacity": 1_000_000, "rate": 1, "hold_seconds": 1})
}

func TestStatusReadsCursorFromRedis(t *testing.T) {
	e := setup(t, "inventory", 1)
	serving := func() any { return e.want(200, "GET", "/events/"+e.ev+"/status", "", "", nil)["serving"] }
	if err := e.queue.PublishCursor(ctx, e.ev, 9); err != nil {
		t.Fatal(err)
	}
	if got := serving(); got != 9.0 { // the Postgres snapshot still says 0
		t.Fatalf("serving %v", got)
	}
	// A Redis that lost its data must not send the queue backwards.
	e.sql(`UPDATE events SET ceiling=50, issued=50, serving=20 WHERE id=$1`, e.ev)
	if err := e.h.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	if got := serving(); got != 20.0 {
		t.Fatalf("serving %v", got)
	}
}

func TestSystemLimits(t *testing.T) {
	e := setup(t, store.ModeSession, 5)
	t.Cleanup(func() { e.store.SetLimits(ctx, store.Limits{}) })
	e.want(401, "GET", "/admin/system", "", "partner", nil)
	e.want(401, "PUT", "/admin/system", "", "", map[string]any{"max_inside": 1, "max_rate": 1})
	e.want(400, "PUT", "/admin/system", "", "admin", map[string]any{"max_rate": 1})
	e.want(400, "PUT", "/admin/system", "", "admin", map[string]any{"max_inside": -1, "max_rate": 1})
	if out := e.want(409, "PUT", "/admin/system", "", "admin", map[string]any{"max_inside": 1, "max_rate": 1}); out["error"] != "system_limit" {
		t.Fatal(out)
	}
	e.want(200, "PUT", "/admin/system", "", "admin", map[string]any{"max_inside": 100000, "max_rate": 7})
	code, out, h := e.do("GET", "/admin/system", "", "admin", nil)
	if code != 200 || out["max_rate"] != 7.0 || h.Get("Cache-Control") != "no-store" {
		t.Fatal(code, out, h)
	}
}

func TestMissedFixedTurnGoesToTheBack(t *testing.T) {
	e := setup(t, store.ModeSession, 5)
	e.want(200, "PATCH", "/admin/events/"+e.ev, "", "admin", map[string]any{"fixed_turn": true})
	ticket, first := e.join("late")
	e.tick()
	e.sql(`UPDATE calls SET at=now()-interval '61 seconds' WHERE event_id=$1`, e.ev)
	if out := e.claim(410, ticket); out["error"] != "claim_expired" {
		t.Fatal(out)
	}
	ticket, second := e.join("late")
	if second <= first {
		t.Fatalf("number %v after %v", second, first)
	}
	e.tick()
	id := e.claim(200, ticket)["claim_id"].(string)
	if out := e.want(409, "POST", "/claims/"+id+"/heartbeat", "", "partner", nil); out["error"] != "fixed_turn" {
		t.Fatal(out)
	}
}

func TestDraw(t *testing.T) {
	e := setup(t, store.ModeInventory, 1)
	e.want(409, "PATCH", "/admin/events/"+e.ev, "", "admin", map[string]any{"draw": true}) // already open
	e.ev += "-d"
	e.want(201, "POST", "/admin/events", "", "admin", map[string]any{
		"id": e.ev, "mode": "inventory", "capacity": 20, "rate": 20, "hold_seconds": 60, "draw": true})
	e.want(200, "PATCH", "/admin/events/"+e.ev, "", "admin", map[string]any{"state": "queueing"})
	t.Cleanup(func() { c := store.StateClosed; e.store.UpdateEvent(ctx, e.ev, store.Patch{State: &c}) })
	e.tick()

	raw := func(user string) map[string]any {
		return e.want(200, "POST", "/events/"+e.ev+"/tickets", e.user(user), "", nil)
	}
	const people = 100
	for i := range people {
		if out := raw(fmt.Sprint("p", i)); out["drawing"] != true || out["number"] != nil {
			t.Fatal(out)
		}
	}
	e.want(200, "PATCH", "/admin/events/"+e.ev, "", "admin", map[string]any{"state": "open"})
	early := raw("p0")
	if out := e.claim(409, early["ticket"].(string)); out["error"] != "not_called" {
		t.Fatal(out)
	}
	if d := e.want(200, "GET", "/events/"+e.ev+"/status", "", "", nil)["draw"].(map[string]any); d["done"] != false || d["seed"] != "" {
		t.Fatal(d)
	}
	e.tick()
	time.Sleep(cursorTTL)

	seen, won, moved := map[float64]bool{}, 0, 0
	for i := range people {
		out := raw(fmt.Sprint("p", i))
		n := out["number"].(float64)
		if n < 1 || n > people || seen[n] {
			t.Fatalf("position %v", n)
		}
		seen[n] = true
		if n != float64(i+1) {
			moved++
		}
		want := 409
		if n <= 20 {
			want = 200
			won++
		}
		e.claim(want, out["ticket"].(string)) // tickets from before the draw stay valid
	}
	if won != 20 || moved < 80 {
		t.Fatal(won, moved)
	}
	if late := raw("late")["number"]; late != float64(people+1) {
		t.Fatal(late)
	}
	d := e.want(200, "GET", "/events/"+e.ev+"/status", "", "", nil)["draw"].(map[string]any)
	if d["done"] != true || len(d["seed"].(string)) != 32 || d["to"] != float64(people) {
		t.Fatal(d)
	}
}
