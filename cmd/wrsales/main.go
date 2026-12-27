// Command wrsales opens several sales at the same moment and checks the limits
// they share: people inside, and numbers called per second. Some people never
// come, some leave without telling anyone. It resets the shared limits at the end.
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
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

var (
	base    = flag.String("url", "http://127.0.0.1:8088", "base URL")
	sales   = flag.Int("sales", 3, "sales opening together")
	people  = flag.Int("people", 250, "people per sale")
	places  = flag.Int("places", 20, "capacity of each sale")
	rate    = flag.Int("rate", 20, "numbers per second, for each sale and for all together")
	hold    = flag.Int("turn", 10, "seconds of a turn, from the call")
	noLimit = flag.Bool("no-limits", false, "leave the shared limits off, to see the difference")
	timeout = flag.Duration("timeout", 100*time.Second, "give up after")

	client   = &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 200, MaxConnsPerHost: 200}}
	admin    = os.Getenv("WR_ADMIN_KEY")
	partner  = os.Getenv("WR_PARTNER_KEY")
	start    time.Time
	mu       sync.Mutex
	inside   int
	peak     int
	entries  []time.Time
	waits    []time.Duration // from first knocking to getting in
	missed   int             // came in time, but the turn ended before a place was free
	noShow   int
	left     int
	problems []error
)

type reply struct {
	Ticket    string    `json:"ticket"`
	Number    int64     `json:"number"`
	Serving   int64     `json:"serving"`
	ClaimID   string    `json:"claim_id"`
	ExpiresAt time.Time `json:"expires_at"`
	Error     string    `json:"error"`
	Needed    int       `json:"needed"`
}

func call(ctx context.Context, method, path, header, value string, body any) (int, reply, error) {
	var out reply
	b, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, method, *base+path, bytes.NewReader(b))
	if err != nil {
		return 0, out, err
	}
	if header != "" {
		req.Header.Set(header, value)
	}
	res, err := client.Do(req)
	if err != nil {
		return 0, out, err
	}
	defer res.Body.Close()
	json.NewDecoder(res.Body).Decode(&out)
	return res.StatusCode, out, nil
}

// retry repeats a call through outages.
func retry(ctx context.Context, method, path, header, value string, body any) (int, reply, error) {
	for {
		code, out, err := call(ctx, method, path, header, value, body)
		if (err == nil && code < 500) || ctx.Err() != nil {
			return code, out, err
		}
		time.Sleep(200*time.Millisecond + rand.N(300*time.Millisecond))
	}
}

func problem(err error) { mu.Lock(); problems = append(problems, err); mu.Unlock() }

func move(n int) {
	mu.Lock()
	inside += n
	peak = max(peak, inside)
	if n > 0 {
		entries = append(entries, time.Now())
	}
	mu.Unlock()
}

func main() {
	flag.Parse()
	if err := run(); err != nil {
		fmt.Println("FAIL:", err)
		os.Exit(1)
	}
	fmt.Println("PASS")
}

func run() error {
	seed, err := base64.StdEncoding.DecodeString(os.Getenv("WR_DEV_USER_SEED"))
	if err != nil || len(seed) != ed25519.SeedSize || admin == "" || partner == "" {
		return fmt.Errorf("load .env first: set -a; . ./.env; set +a")
	}
	key := ed25519.NewKeyFromSeed(seed)
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	maxInside := *sales * *places
	// Events that are already open need room as well; asking for too little tells how much.
	code, out, err := retry(ctx, "PUT", "/admin/system", "X-API-Key", admin, map[string]int{"max_inside": 1, "max_rate": 0})
	if code != 200 && out.Error != "system_limit" {
		return fmt.Errorf("read limits: %d %s %v", code, out.Error, err)
	}
	total := maxInside + out.Needed
	limits := map[string]int{"max_inside": total, "max_rate": *rate}
	if *noLimit {
		limits = map[string]int{"max_inside": 0, "max_rate": 0}
	}
	if code, out, err := retry(ctx, "PUT", "/admin/system", "X-API-Key", admin, limits); code != 200 {
		return fmt.Errorf("set limits: %d %s %v", code, out.Error, err)
	}
	ids := make([]string, *sales)
	create := func(id string, places int) error {
		code, out, err := retry(ctx, "POST", "/admin/events", "X-API-Key", admin, map[string]any{
			"id": id, "mode": "session", "capacity": places, "rate": *rate, "hold_seconds": *hold, "fixed_turn": true})
		if code != 201 {
			return fmt.Errorf("create: %d %s %v", code, out.Error, err)
		}
		return nil
	}
	state := func(id, to string) (int, reply, error) {
		return retry(ctx, "PATCH", "/admin/events/"+id, "X-API-Key", admin, map[string]any{"state": to})
	}
	run := time.Now().UnixNano()
	defer func() {
		cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for _, id := range ids {
			call(cctx, "PATCH", "/admin/events/"+id, "X-API-Key", admin, map[string]any{"state": "closed"})
		}
		call(cctx, "PUT", "/admin/system", "X-API-Key", admin, map[string]int{"max_inside": 0, "max_rate": 0})
	}()
	for i := range ids {
		ids[i] = fmt.Sprintf("sale-%d-%d", run, i+1)
		if err := create(ids[i], *places); err != nil {
			return err
		}
		if code, out, err := state(ids[i], "queueing"); code != 200 {
			return fmt.Errorf("queueing: %d %s %v", code, out.Error, err)
		}
	}
	if !*noLimit {
		extra := fmt.Sprintf("sale-%d-extra", run)
		if err := create(extra, total); err != nil {
			return err
		}
		if code, out, _ := state(extra, "open"); code != 409 || out.Error != "system_limit" {
			return fmt.Errorf("a sale without room opened: %d %s", code, out.Error)
		}
		state(extra, "closed")
		fmt.Println("a sale beyond max_inside is refused")
	}
	time.Sleep(3 * time.Second) // the first ranges are installed

	type ticket struct {
		sale int
		reply
	}
	tickets := make([]ticket, 0, *sales**people)
	var wg sync.WaitGroup
	for i, id := range ids {
		for p := range *people {
			wg.Go(func() {
				jw, _ := jwt.NewWithClaims(jwt.SigningMethodEdDSA, jwt.MapClaims{
					"sub": fmt.Sprintf("p-%d-%d", i, p), "exp": time.Now().Add(time.Hour).Unix()}).SignedString(key)
				code, out, err := retry(ctx, "POST", "/events/"+id+"/tickets", "Authorization", "Bearer "+jw, nil)
				if code != 200 {
					problem(fmt.Errorf("join: %d %s %v", code, out.Error, err))
					return
				}
				mu.Lock()
				tickets = append(tickets, ticket{i, out})
				mu.Unlock()
			})
		}
	}
	wg.Wait()
	if len(problems) > 0 {
		return problems[0]
	}
	fmt.Printf("%d people wait in %d sales\n", len(tickets), *sales)

	// One poller per sale stands in for the shared, cached status.
	serving := make([]int64, *sales)
	type sample struct {
		at    time.Time
		total int64
	}
	var samples []sample
	watch, stop := context.WithCancel(ctx)
	var watcher sync.WaitGroup
	watcher.Go(func() {
		for watch.Err() == nil {
			var each []int64
			for _, id := range ids {
				_, out, _ := call(watch, "GET", "/events/"+id+"/status", "X-WR-Edge", "1", nil)
				each = append(each, out.Serving)
			}
			mu.Lock()
			var total int64
			for i, n := range each {
				serving[i] = max(serving[i], n)
				total += serving[i]
			}
			samples = append(samples, sample{time.Now(), total})
			mu.Unlock()
			time.Sleep(100 * time.Millisecond)
		}
	})
	for _, id := range ids {
		wg.Go(func() {
			if code, out, err := state(id, "open"); code != 200 {
				problem(fmt.Errorf("open: %d %s %v", code, out.Error, err))
			}
		})
	}
	wg.Wait()
	start = time.Now()

	for _, t := range tickets {
		wg.Go(func() {
			for {
				mu.Lock()
				n := serving[t.sale]
				mu.Unlock()
				if n >= t.Number {
					break
				}
				if ctx.Err() != nil {
					problem(fmt.Errorf("number %d was never called", t.Number))
					return
				}
				time.Sleep(100 * time.Millisecond)
			}
			if rand.IntN(10) < 2 { // never comes
				mu.Lock()
				noShow++
				mu.Unlock()
				return
			}
			time.Sleep(rand.N(2 * time.Second)) // until the next poll shows it
			knocked := time.Now()
			var c reply
			for {
				code, out, err := retry(ctx, "POST", "/events/"+ids[t.sale]+"/claims", "", "", map[string]any{"ticket": t.Ticket})
				if code == 200 {
					c = out
					break
				}
				if out.Error == "claim_expired" {
					mu.Lock()
					missed++
					mu.Unlock()
					return
				}
				if out.Error != "no_slot" && out.Error != "not_called" {
					problem(fmt.Errorf("claim: %d %s %v", code, out.Error, err))
					return
				}
				time.Sleep(500*time.Millisecond + rand.N(500*time.Millisecond))
			}
			move(+1)
			mu.Lock()
			waits = append(waits, time.Since(knocked))
			mu.Unlock()
			if rand.IntN(20) == 0 { // closes the browser; the place is lost until the turn ends
				time.Sleep(time.Until(c.ExpiresAt))
				move(-1)
				mu.Lock()
				left++
				mu.Unlock()
				return
			}
			time.Sleep(min(time.Second+rand.N(2*time.Second), max(0, time.Until(c.ExpiresAt)-300*time.Millisecond)))
			move(-1) // before the call, as the place may be given away at once
			// 410: the turn ended on the way, which frees the place just as well.
			if code, out, err := retry(ctx, "POST", "/claims/"+c.ClaimID+"/release", "X-API-Key", partner, nil); code != 200 && code != 410 {
				problem(fmt.Errorf("release: %d %s %v", code, out.Error, err))
			}
		})
	}
	wg.Wait()
	took := time.Since(start)
	stop()
	watcher.Wait()

	// The most numbers called within any five seconds, seen from outside.
	const window = 5 * time.Second
	var calls int64
	for i, j := 0, 0; j < len(samples); j++ {
		for samples[j].at.Sub(samples[i].at) > window {
			i++
		}
		calls = max(calls, samples[j].total-samples[i].total)
	}
	enter := 0
	for i, j := 0, 0; j < len(entries); j++ {
		for entries[j].Sub(entries[i]) > time.Second {
			i++
		}
		enter = max(enter, j-i+1)
	}
	var wait, longest time.Duration
	for _, w := range waits {
		wait += w
		longest = max(longest, w)
	}
	fmt.Printf("took:    %v, %d entered, %d never came, %d left without a word\n", took.Round(time.Second), len(entries), noShow, left)
	fmt.Printf("inside:  at most %d of %d places\n", peak, maxInside)
	fmt.Printf("called:  at most %d in 5 s = %.0f/s (shared rate %d/s)\n", calls, float64(calls)/window.Seconds(), *rate)
	fmt.Printf("entered: at most %d within 1 s\n", enter)
	fmt.Printf("turns:   %d ended before a place was free; waited %v on average, at most %v\n",
		missed, (wait / time.Duration(max(1, len(waits)))).Round(time.Millisecond), longest.Round(time.Millisecond))
	switch {
	case len(problems) > 0:
		return fmt.Errorf("%d problems, first: %w", len(problems), problems[0])
	case peak > maxInside:
		return fmt.Errorf("too many people inside")
	// Six ticks can fall into five seconds, and samples are up to a second apart from the calls.
	case !*noLimit && calls > int64(*rate)*7:
		return fmt.Errorf("called faster than the shared rate")
	}
	return nil
}
