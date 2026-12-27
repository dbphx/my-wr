package store

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"testing"
)

var update = flag.Bool("update", false, "rewrite testdata/draw.json")

func drawn(seed string, to int64, gaps ...Gap) Event {
	return Event{Draw: true, DrawSeed: seed, DrawTo: to, Gaps: gaps}
}

func seedOf(i int) string { return fmt.Sprintf("%032x", i) }

func TestPositionIsAPermutation(t *testing.T) {
	for _, e := range []Event{
		drawn(seedOf(1), 1), drawn(seedOf(1), 2), drawn(seedOf(2), 257), drawn(seedOf(3), 70_000),
		drawn(seedOf(4), 1000, Gap{0, 10}, Gap{300, 900}, Gap{950, 1000}),
		drawn(seedOf(5), 1000, Gap{0, 1000}),
		drawn(seedOf(6), 1000, Gap{990, 5000}, Gap{7000, 8000}), // failures after the draw
	} {
		seen := map[int64]bool{}
		for no := int64(1); no <= e.DrawTo+5; no++ {
			p, ok := e.Position(no)
			if !ok || p < 1 || seen[p] {
				t.Fatalf("to %d: %d -> %d (%v)", e.DrawTo, no, p, seen[p])
			}
			seen[p] = true
			inGap := func(n int64) bool {
				for _, g := range e.Gaps {
					if g.From < n && n <= min(g.To, e.DrawTo) {
						return true
					}
				}
				return false
			}
			if (no > e.DrawTo || inGap(no)) && p != no {
				t.Fatalf("to %d: %d moved to %d", e.DrawTo, no, p)
			}
			if no <= e.DrawTo && (p > e.DrawTo || inGap(p) != inGap(no)) {
				t.Fatalf("to %d: %d drawn to %d", e.DrawTo, no, p)
			}
		}
	}
	if _, ok := (Event{Draw: true}).Position(1); ok {
		t.Fatal("a position before the draw")
	}
	if p, ok := (Event{}).Position(7); !ok || p != 7 {
		t.Fatal(p, ok)
	}
}

// Every number must be equally likely to get every position.
func TestDrawIsFair(t *testing.T) {
	const people, draws = 10, 20_000
	var hits [people][people]float64
	for i := range draws {
		e := drawn(fmt.Sprintf("%08x%08x%08x%08x", mix(uint32(i)), mix(uint32(i)+1<<20), i, 7), people)
		for no := range int64(people) {
			p, _ := e.Position(no + 1)
			hits[no][p-1]++
		}
	}
	const want = float64(draws) / people
	for no, row := range hits {
		chi := 0.0
		for _, n := range row {
			chi += (n - want) * (n - want) / want
		}
		if chi > 33.7 { // 9 degrees of freedom, p = 0.0001; the seeds are fixed
			t.Errorf("number %d: chi-square %.1f, %v", no+1, chi, row)
		}
	}
	// A large draw: the first tenth to join must hold about a tenth of the front.
	e, front := drawn(seedOf(99), 100_000), 0
	for no := int64(1); no <= 10_000; no++ {
		if p, _ := e.Position(no); p <= 10_000 {
			front++
		}
	}
	if front < 880 || front > 1120 {
		t.Errorf("%d of the first 10000 stayed in front, want about 1000", front)
	}
}

// The Worker's tests read the same file.
func TestDrawMatchesTheWorker(t *testing.T) {
	type vector struct {
		Seed string  `json:"seed"`
		To   int64   `json:"to"`
		Gaps []Gap   `json:"gaps"`
		No   []int64 `json:"no"`
		Pos  []int64 `json:"pos"`
	}
	const file = "testdata/draw.json"
	vectors := []vector{
		{Seed: "00000000000000000000000000000000", To: 5, Gaps: []Gap{}, No: []int64{1, 2, 3, 4, 5, 6}},
		{Seed: "ffffffffffffffffffffffffffffffff", To: 1000, Gaps: []Gap{{0, 10}, {300, 900}}, No: []int64{5, 11, 300, 301, 900, 901, 1000, 1001}},
		{Seed: "8badf00ddeadbeefcafebabe12345678", To: 3_000_000, Gaps: []Gap{{1_500, 1_000_000}, {2_999_000, 4_000_000}}, No: []int64{1, 1500, 1501, 1_000_001, 2_999_000, 2_999_001, 3_000_000, 4_000_001}},
		{Seed: "0123456789abcdeffedcba9876543210", To: 40_000_000_000, Gaps: []Gap{}, No: []int64{1, 2, 4_294_967_296, 4_294_967_297, 39_999_999_999}},
	}
	for i := range vectors {
		v := &vectors[i]
		for _, no := range v.No {
			p, _ := drawn(v.Seed, v.To, v.Gaps...).Position(no)
			v.Pos = append(v.Pos, p)
		}
	}
	got, _ := json.MarshalIndent(vectors, "", " ")
	if *update {
		if err := os.WriteFile(file, append(got, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(file)
	if err != nil || string(want) != string(got)+"\n" {
		t.Fatalf("%s differs (%v): people holding tickets would change places", file, err)
	}
}

func TestDrawHappensOnce(t *testing.T) {
	s := open(t)
	id := sale(t, s, ModeInventory, 5)
	yes, no := true, false
	if _, err := s.UpdateEvent(ctx, id, Patch{Draw: &yes}); err != nil {
		t.Fatal(err)
	}
	if err := s.move(id, StateQueueing); err != nil {
		t.Fatal(err)
	}
	if _, err := s.UpdateEvent(ctx, id, Patch{Draw: &no}); !errors.Is(err, ErrDrawFixed) {
		t.Fatal(err)
	}
	if _, err := s.UpdateEvent(ctx, id, Patch{Draw: &yes}); err != nil { // no change
		t.Fatal(err)
	}
	ep, err := s.BeginEpoch(ctx, id, 0, 1000)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.DrawNow(ctx, id, ep.Epoch, 100); !errors.Is(err, ErrStaleEpoch) {
		t.Fatalf("drawn before the opening: %v", err)
	}
	if err := s.move(id, StateOpen); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DrawNow(ctx, id, ep.Epoch-1, 100); !errors.Is(err, ErrStaleEpoch) {
		t.Fatal(err)
	}
	first, err := s.DrawNow(ctx, id, ep.Epoch, 100)
	if err != nil || len(first.DrawSeed) != 32 || first.DrawTo != 100 || first.Issued != 100 {
		t.Fatal(first, err)
	}
	again, err := s.DrawNow(ctx, id, ep.Epoch, 200)
	if err != nil || again.DrawSeed != first.DrawSeed || again.DrawTo != 100 {
		t.Fatal(again, err)
	}
	// Redis fails later: nobody who took part may change places.
	before := make([]int64, 101)
	for n := range before {
		before[n], _ = first.Position(int64(n))
	}
	if _, err := s.BeginEpoch(ctx, id, 0, 1000); err != nil {
		t.Fatal(err)
	}
	after, _ := s.GetEvent(ctx, id)
	for n := range before {
		if p, _ := after.Position(int64(n)); p != before[n] {
			t.Fatalf("%d moved from %d to %d", n, before[n], p)
		}
	}
}
