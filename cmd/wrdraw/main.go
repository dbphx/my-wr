// Command wrdraw shows what a draw changes. A few fast clients join first, then
// everyone else, then some come after the opening. It reports who got the tickets
// and checks positions: unique, as computed from the public status, latecomers last.
package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/dbphx/my-wr/internal/store"
)

var (
	base    = flag.String("url", "http://127.0.0.1:8088", "base URL")
	fast    = flag.Int("fast", 200, "clients that join first, such as bots")
	people  = flag.Int("people", 1800, "people who join a little later")
	late    = flag.Int("late", 50, "people who join after the opening")
	tickets = flag.Int("tickets", 200, "tickets on sale")
	draw    = flag.Bool("draw", true, "draw the order at the opening")
	hook    = flag.String("before-open", "", "shell command to run right before the opening")
	timeout = flag.Duration("timeout", 80*time.Second, "give up after")

	client  = &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 100, MaxConnsPerHost: 100}}
	admin   = os.Getenv("WR_ADMIN_KEY")
	partner = os.Getenv("WR_PARTNER_KEY")
)

type reply struct {
	Ticket  string      `json:"ticket"`
	Number  int64       `json:"number"`
	Drawing bool        `json:"drawing"`
	Serving int64       `json:"serving"`
	SoldOut bool        `json:"sold_out"`
	Gaps    []store.Gap `json:"gaps"`
	Draw    *struct {
		Done bool   `json:"done"`
		Seed string `json:"seed"`
		To   int64  `json:"to"`
	} `json:"draw"`
	ClaimID string `json:"claim_id"`
	Error   string `json:"error"`
}

func (r reply) event() store.Event {
	e := store.Event{Gaps: r.Gaps}
	if r.Draw != nil {
		e.Draw, e.DrawSeed, e.DrawTo = true, r.Draw.Seed, r.Draw.To
	}
	return e
}

// call repeats a request through outages.
func call(ctx context.Context, method, path, header, value string, body any) (int, reply, error) {
	b, _ := json.Marshal(body)
	for {
		var out reply
		req, err := http.NewRequestWithContext(ctx, method, *base+path, bytes.NewReader(b))
		if err != nil {
			return 0, out, err
		}
		if header != "" {
			req.Header.Set(header, value)
		}
		code := 0
		res, err := client.Do(req)
		if err == nil {
			code = res.StatusCode
			err = json.NewDecoder(res.Body).Decode(&out)
			if strings.HasPrefix(path, "/admin/") {
				err = nil // describes the event in other terms; only the code matters
			}
			res.Body.Close()
		}
		if (err == nil && code < 500) || ctx.Err() != nil {
			return code, out, err
		}
		time.Sleep(200*time.Millisecond + rand.N(300*time.Millisecond))
	}
}

func main() {
	flag.Parse()
	if err := run(); err != nil {
		fmt.Println("FAIL:", err)
		os.Exit(1)
	}
	fmt.Println("PASS")
}

type person struct {
	group  string
	jwt    string
	ticket string
	no     int64 // the number inside the ticket
	won    bool
}

func run() error {
	seed, err := base64.StdEncoding.DecodeString(os.Getenv("WR_DEV_USER_SEED"))
	if err != nil || len(seed) != ed25519.SeedSize || admin == "" || partner == "" {
		return fmt.Errorf("load .env first: set -a; . ./.env; set +a")
	}
	key := ed25519.NewKeyFromSeed(seed)
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	id := fmt.Sprintf("draw-%d", time.Now().UnixNano())
	if code, out, err := call(ctx, "POST", "/admin/events", "X-API-Key", admin, map[string]any{
		"id": id, "mode": "inventory", "capacity": *tickets, "rate": 100, "hold_seconds": 60, "draw": *draw}); code != 201 {
		return fmt.Errorf("create: %d %s %v", code, out.Error, err)
	}
	move := func(ctx context.Context, state string) error {
		code, out, err := call(ctx, "PATCH", "/admin/events/"+id, "X-API-Key", admin, map[string]any{"state": state})
		if code != 200 {
			return fmt.Errorf("%s: %d %s %v", state, code, out.Error, err)
		}
		return nil
	}
	defer func() {
		cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		move(cctx, "closed")
	}()
	if err := move(ctx, "queueing"); err != nil {
		return err
	}
	time.Sleep(3 * time.Second) // the first range is installed

	var mu sync.Mutex
	var problem error
	fail := func(err error) {
		mu.Lock()
		if problem == nil {
			problem = err
		}
		mu.Unlock()
	}
	// each runs f for all with a bounded number of clients.
	each := func(all []*person, f func(*person)) {
		var wg sync.WaitGroup
		todo := make(chan *person)
		for range 50 {
			wg.Go(func() {
				for p := range todo {
					f(p)
				}
			})
		}
		for _, p := range all {
			todo <- p
		}
		close(todo)
		wg.Wait()
	}
	join := func(p *person) reply {
		code, out, err := call(ctx, "POST", "/events/"+id+"/tickets", "Authorization", "Bearer "+p.jwt, nil)
		if code != 200 {
			fail(fmt.Errorf("join: %d %s %v", code, out.Error, err))
		}
		return out
	}
	arrive := func(group string, n int) []*person {
		list := make([]*person, n)
		for i := range list {
			s, _ := jwt.NewWithClaims(jwt.SigningMethodEdDSA, jwt.MapClaims{
				"sub": fmt.Sprintf("%s-%d", group, i), "exp": time.Now().Add(time.Hour).Unix()}).SignedString(key)
			list[i] = &person{group: group, jwt: s}
		}
		each(list, func(p *person) {
			p.ticket = join(p).Ticket
			var c struct {
				No int64 `json:"no"`
			}
			if parts := strings.Split(p.ticket, "."); len(parts) == 3 {
				b, _ := base64.RawURLEncoding.DecodeString(parts[1])
				json.Unmarshal(b, &c)
			}
			if p.no = c.No; p.no == 0 {
				fail(fmt.Errorf("a ticket without a number"))
			}
		})
		return list
	}
	all := arrive("fast", *fast)
	all = append(all, arrive("people", *people)...)
	if problem != nil {
		return problem
	}
	if *hook != "" {
		if out, err := exec.CommandContext(ctx, "sh", "-c", *hook).CombinedOutput(); err != nil {
			return fmt.Errorf("before-open: %w: %s", err, out)
		}
	}
	if err := move(ctx, "open"); err != nil {
		return err
	}
	opened := time.Now()
	status := func() reply {
		_, out, _ := call(ctx, "GET", "/events/"+id+"/status", "", "", nil)
		return out
	}
	now := status()
	for *draw && (now.Draw == nil || !now.Draw.Done) {
		if ctx.Err() != nil {
			return fmt.Errorf("never drawn")
		}
		if now.Serving > 0 {
			return fmt.Errorf("numbers were called before the draw")
		}
		time.Sleep(200 * time.Millisecond)
		now = status()
	}
	if *draw {
		fmt.Printf("drawn:   %.1fs after the opening, up to number %d\n", time.Since(opened).Seconds(), now.Draw.To)
	}
	all = append(all, arrive("late", *late)...)

	e := now.event()
	last, taken := int64(0), map[int64]bool{}
	for _, p := range all {
		pos, ok := e.Position(p.no)
		if !ok || taken[pos] {
			return fmt.Errorf("position %d of number %d is taken or missing", pos, p.no)
		}
		taken[pos] = true
		if p.group == "late" && pos <= last {
			return fmt.Errorf("a latecomer got position %d, before %d", pos, last)
		} else if p.group != "late" {
			last = max(last, pos)
		}
	}
	// The API must tell a returning person the same position.
	var sample []*person
	for i := 0; i < len(all); i += 20 {
		sample = append(sample, all[i])
	}
	each(sample, func(p *person) {
		out := join(p)
		// The other API instance may learn of the draw up to a second later.
		for until := time.Now().Add(3 * time.Second); out.Drawing && time.Now().Before(until); out = join(p) {
			time.Sleep(200 * time.Millisecond)
		}
		if pos, _ := e.Position(p.no); out.Drawing || out.Number != pos {
			fail(fmt.Errorf("the API says %d, the public draw %d", out.Number, pos))
		}
	})

	granted := 0
	for tried := map[*person]bool{}; granted < *tickets && problem == nil; time.Sleep(200 * time.Millisecond) {
		if ctx.Err() != nil {
			return fmt.Errorf("%d of %d tickets sold in time", granted, *tickets)
		}
		now = status()
		var called []*person
		for _, p := range all {
			if pos, _ := e.Position(p.no); pos <= now.Serving && !tried[p] {
				tried[p] = true
				called = append(called, p)
			}
		}
		each(called, func(p *person) {
			for ctx.Err() == nil {
				code, out, err := call(ctx, "POST", "/events/"+id+"/claims", "", "", map[string]any{"ticket": p.ticket})
				if code == 200 {
					if code, out, err = call(ctx, "POST", "/claims/"+out.ClaimID+"/confirm", "X-API-Key", partner, nil); code != 200 {
						fail(fmt.Errorf("confirm: %d %s %v", code, out.Error, err))
						return
					}
					mu.Lock()
					p.won = true
					granted++
					mu.Unlock()
					return
				}
				switch out.Error {
				case "sold_out":
					return
				case "not_called", "no_slot":
					time.Sleep(300 * time.Millisecond)
				default:
					fail(fmt.Errorf("claim: %d %s %v", code, out.Error, err))
					return
				}
			}
		})
	}
	if problem != nil {
		return problem
	}
	size, won := map[string]int{}, map[string]int{}
	for _, p := range all {
		size[p.group]++
		if p.won {
			won[p.group]++
		}
	}
	fmt.Printf("tickets: %d of %d sold\n", granted, *tickets)
	for _, g := range []string{"fast", "people", "late"} {
		fmt.Printf("  %-7s %4d joined, %3d got a ticket (%.0f%%)\n", g, size[g], won[g], 100*float64(won[g])/float64(max(1, size[g])))
	}
	switch {
	case granted > *tickets:
		return fmt.Errorf("oversold")
	case won["late"] > 0 && *tickets <= *fast+*people:
		return fmt.Errorf("latecomers got tickets before others")
	}
	return nil
}
