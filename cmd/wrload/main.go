// Command wrload drives a waiting room and checks its guarantees: no number is
// issued twice and no more slots are granted than exist.
package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

var (
	base     = flag.String("url", "http://127.0.0.1:8088", "base URL, or several separated by commas")
	adminURL = flag.String("admin-url", "", "base URL for admin and main-system calls; defaults to -url")
	users    = flag.Int("users", 20000, "people joining")
	capacity = flag.Int("capacity", 1000, "slots")
	rate     = flag.Int("rate", 1000, "numbers called per second")
	arrive   = flag.Duration("arrive", 0, "spread arrivals over this time; 0 means as fast as -workers allow")
	workers  = flag.Int("workers", 500, "concurrent connections")
	statusT  = flag.Duration("status", 0, "also measure status polling for this long")
	early    = flag.Bool("impatient", false, "everyone also tries to claim once before being called")
	lag      = flag.Bool("lag", false, "measure how far the shown cursor trails the API; needs -admin-url")
	joinOnly = flag.Bool("join-only", false, "stop after everyone has a number")
	timeout  = flag.Duration("timeout", 90*time.Second, "give up after")

	client   *http.Client
	targets  []string
	next     atomic.Uint64
	retries  atomic.Int64
	adminKey = os.Getenv("WR_ADMIN_KEY")
	partner  = os.Getenv("WR_PARTNER_KEY")
)

func main() {
	flag.Parse()
	targets = strings.Split(*base, ",")
	client = &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{
		MaxIdleConnsPerHost: *workers, MaxConnsPerHost: *workers, IdleConnTimeout: time.Minute}}
	if err := run(); err != nil {
		fmt.Println("FAIL:", err)
		os.Exit(1)
	}
}

type reply struct {
	Ticket  string `json:"ticket"`
	Number  int64  `json:"number"`
	Serving int64  `json:"serving"`
	SoldOut bool   `json:"sold_out"`
	ClaimID string `json:"claim_id"`
	Error   string `json:"error"`
}

func call(ctx context.Context, method, path, header, value string, body any) (int, reply, error) {
	var out reply
	b, _ := json.Marshal(body)
	url := targets[next.Add(1)%uint64(len(targets))] + path
	if *adminURL != "" && !strings.HasPrefix(path, "/events/") {
		url = *adminURL + path
	}
	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(b))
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
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		return 0, out, err
	}
	json.Unmarshal(raw, &out)
	return res.StatusCode, out, nil
}

// retry repeats a call through outages, as a real client does.
func retry(ctx context.Context, method, path, header, value string, body any) (int, reply, error) {
	for {
		code, out, err := call(ctx, method, path, header, value, body)
		if err == nil && code < 500 {
			return code, out, nil
		}
		if ctx.Err() != nil {
			return 0, out, ctx.Err()
		}
		retries.Add(1)
		time.Sleep(200*time.Millisecond + rand.N(300*time.Millisecond))
	}
}

// watchLag compares when the API and the public URL first show each cursor.
// The returned function stops watching and reports the delay.
func watchLag(ctx context.Context, ev string) func() *latencies {
	ctx, cancel := context.WithCancel(ctx)
	type seen struct {
		n  int64
		at time.Time
	}
	watch := func(base, header string, out *[]seen) {
		for ctx.Err() == nil {
			req, _ := http.NewRequestWithContext(ctx, "GET", base+"/events/"+ev+"/status", nil)
			if header != "" {
				req.Header.Set(header, "1") // skips the nginx cache
			}
			if res, err := client.Do(req); err == nil {
				var r reply
				json.NewDecoder(res.Body).Decode(&r)
				res.Body.Close()
				if k := len(*out); r.Serving > 0 && (k == 0 || r.Serving > (*out)[k-1].n) {
					*out = append(*out, seen{r.Serving, time.Now()})
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	var origin, edge []seen
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); watch(*adminURL, "X-WR-Edge", &origin) }()
	go func() { defer wg.Done(); watch(targets[0], "", &edge) }()
	return func() *latencies {
		cancel()
		wg.Wait()
		var l latencies
		for _, o := range origin {
			for _, e := range edge {
				if e.n >= o.n {
					l.add(max(0, e.at.Sub(o.at)))
					break
				}
			}
		}
		return &l
	}
}

type latencies struct {
	sync.Mutex
	d []time.Duration
}

func (l *latencies) add(d time.Duration) { l.Lock(); l.d = append(l.d, d); l.Unlock() }
func (l *latencies) String() string {
	if len(l.d) == 0 {
		return "none"
	}
	slices.Sort(l.d)
	at := func(p float64) time.Duration { return l.d[int(p*float64(len(l.d)-1))].Round(100 * time.Microsecond) }
	return fmt.Sprintf("p50=%v p95=%v p99=%v max=%v", at(.5), at(.95), at(.99), at(1))
}

// each runs fn for 0..n-1 on the worker pool.
func each(n int, fn func(i int)) time.Duration {
	start := time.Now()
	var i atomic.Int64
	var wg sync.WaitGroup
	for range *workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				k := int(i.Add(1)) - 1
				if k >= n {
					return
				}
				fn(k)
			}
		}()
	}
	wg.Wait()
	return time.Since(start)
}

func run() error {
	seed, err := base64.StdEncoding.DecodeString(os.Getenv("WR_DEV_USER_SEED"))
	if err != nil || len(seed) != ed25519.SeedSize || adminKey == "" || partner == "" {
		return fmt.Errorf("load .env first: set -a; . ./.env; set +a")
	}
	key := ed25519.NewKeyFromSeed(seed)
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	ev := fmt.Sprintf("load-%d", time.Now().UnixNano())
	if code, out, err := retry(ctx, "POST", "/admin/events", "X-API-Key", adminKey, map[string]any{
		"id": ev, "mode": "inventory", "capacity": *capacity, "rate": *rate, "hold_seconds": 120}); err != nil || code != 201 {
		return fmt.Errorf("create event: %d %s %v", code, out.Error, err)
	}
	setState := func(s string) error {
		code, out, err := retry(ctx, "PATCH", "/admin/events/"+ev, "X-API-Key", adminKey, map[string]any{"state": s})
		if err != nil || code != 200 {
			return fmt.Errorf("state %s: %d %s %v", s, code, out.Error, err)
		}
		return nil
	}
	first := "queueing"
	if *arrive > 0 {
		first = "open" // people arrive while others are served
	}
	if err := setState(first); err != nil {
		return err
	}
	defer func() {
		cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		call(cctx, "PATCH", "/admin/events/"+ev, "X-API-Key", adminKey, map[string]any{"state": "closed"})
	}()

	// Signing identities is the main system's work, so it is not measured.
	auth := make([]string, *users)
	exp := time.Now().Add(time.Hour).Unix()
	each(*users, func(i int) {
		s, _ := jwt.NewWithClaims(jwt.SigningMethodEdDSA, jwt.MapClaims{"sub": fmt.Sprint("user-", i), "exp": exp}).SignedString(key)
		auth[i] = "Bearer " + s
	})
	time.Sleep(3 * time.Second) // snapshots and the first range settle

	var mu sync.Mutex
	owners := map[int64]int{}
	granted := map[string]bool{}
	var dups, joined, confirmed, failed atomic.Int64
	var joinLat, claimLat latencies
	tickets := make([]reply, *users)
	join := func(i int) bool {
		start := time.Now()
		code, out, err := retry(ctx, "POST", "/events/"+ev+"/tickets", "Authorization", auth[i], nil)
		if err != nil || code != 200 {
			failed.Add(1)
			return false
		}
		joinLat.add(time.Since(start))
		mu.Lock()
		if prev, taken := owners[out.Number]; taken && prev != i {
			dups.Add(1)
		}
		owners[out.Number] = i
		mu.Unlock()
		tickets[i] = out
		joined.Add(1)
		return true
	}

	var serving atomic.Int64
	var soldOut atomic.Bool
	go func() { // one poller stands in for the shared, cached status
		for ctx.Err() == nil {
			if code, out, err := call(ctx, "GET", "/events/"+ev+"/status", "", "", nil); err == nil && code == 200 {
				serving.Store(max(serving.Load(), out.Serving))
				if out.SoldOut {
					soldOut.Store(true)
				}
			}
			time.Sleep(500 * time.Millisecond)
		}
	}()
	buy := func(i int) {
		for ctx.Err() == nil && !soldOut.Load() {
			if tickets[i].Number > serving.Load() {
				time.Sleep(200*time.Millisecond + rand.N(200*time.Millisecond))
				continue
			}
			start := time.Now()
			code, out, err := retry(ctx, "POST", "/events/"+ev+"/claims", "", "", map[string]any{"ticket": tickets[i].Ticket})
			if err != nil {
				return
			}
			if code == 200 {
				claimLat.add(time.Since(start))
				mu.Lock()
				granted[out.ClaimID] = true
				mu.Unlock()
				if code, _, err := retry(ctx, "POST", "/claims/"+out.ClaimID+"/confirm", "X-API-Key", partner, nil); err == nil && code == 200 {
					confirmed.Add(1)
				} else {
					failed.Add(1)
				}
				return
			}
			if out.Error != "no_slot" && out.Error != "not_called" {
				return
			}
			time.Sleep(time.Second + rand.N(time.Second))
		}
	}

	var wg sync.WaitGroup
	start := time.Now()
	if *arrive > 0 {
		for i := range *users {
			wg.Add(1)
			go func() {
				defer wg.Done()
				time.Sleep(rand.N(*arrive))
				if join(i) {
					buy(i)
				}
			}()
		}
		wg.Wait()
	} else {
		took := each(*users, func(i int) { join(i) })
		fmt.Printf("join:   %d in %v = %.0f/s, %v\n", joined.Load(), took.Round(time.Millisecond), float64(joined.Load())/took.Seconds(), &joinLat)
		if *early {
			var lat latencies
			var blocked atomic.Int64
			took := each(*users, func(i int) {
				s := time.Now()
				if code, out, err := call(ctx, "POST", "/events/"+ev+"/claims", "", "", map[string]any{"ticket": tickets[i].Ticket}); err == nil && code == 409 && out.Error == "not_called" {
					blocked.Add(1)
					lat.add(time.Since(s))
				}
			})
			fmt.Printf("early:  %d turned away in %v = %.0f/s, %v\n", blocked.Load(), took.Round(time.Millisecond), float64(blocked.Load())/took.Seconds(), &lat)
		}
		if *lag {
			stop := watchLag(ctx, ev)
			defer func() { fmt.Printf("lag:    %v\n", stop()) }()
		}
		if !*joinOnly {
			if err := setState("open"); err != nil {
				return err
			}
			start = time.Now()
			for i := range *users {
				wg.Add(1)
				go func() { defer wg.Done(); buy(i) }()
			}
			wg.Wait()
		}
	}
	if !*joinOnly {
		took := time.Since(start)
		fmt.Printf("claim:  %d confirmed in %v = %.0f/s, %v\n", confirmed.Load(), took.Round(time.Millisecond), float64(confirmed.Load())/took.Seconds(), &claimLat)
	}
	if *statusT > 0 {
		var ok atomic.Int64
		var lat latencies
		end := time.Now().Add(*statusT)
		var swg sync.WaitGroup
		for range *workers {
			swg.Add(1)
			go func() {
				defer swg.Done()
				for time.Now().Before(end) {
					s := time.Now()
					if code, _, err := call(ctx, "GET", "/events/"+ev+"/status", "", "", nil); err == nil && code == 200 {
						ok.Add(1)
						lat.add(time.Since(s))
					}
				}
			}()
		}
		swg.Wait()
		fmt.Printf("status: %.0f/s, %v\n", float64(ok.Load())/statusT.Seconds(), &lat)
	}
	fmt.Printf("check:  joined=%d duplicates=%d granted=%d confirmed=%d capacity=%d failed=%d retries=%d\n",
		joined.Load(), dups.Load(), len(granted), confirmed.Load(), *capacity, failed.Load(), retries.Load())
	switch {
	case dups.Load() > 0:
		return fmt.Errorf("duplicate numbers")
	case len(granted) > *capacity:
		return fmt.Errorf("granted more than capacity")
	case failed.Load() > 0 || joined.Load() != int64(*users):
		return fmt.Errorf("some people were not served")
	case !*joinOnly && confirmed.Load() != int64(min(*capacity, *users)):
		return fmt.Errorf("slots left unsold")
	}
	fmt.Println("PASS")
	return nil
}
