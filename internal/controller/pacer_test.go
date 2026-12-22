package controller

import (
	"testing"
	"time"

	"github.com/dbphx/my-wr/internal/store"
)

func TestPacerGetsPastNoShows(t *testing.T) {
	p := NewPacer(10 * time.Second)
	now := time.Unix(0, 0)
	called := 0
	for sec := range 120 {
		n := p.Next(now, 1, 0, 100)
		if n > 100 {
			t.Fatalf("rate exceeded: %d", n)
		}
		p.Called(now, n)
		if called += n; called > 1000 {
			t.Logf("reached number 1001 after %ds", sec)
			return
		}
		now = now.Add(time.Second)
	}
	t.Fatalf("only %d called in 120s", called)
}

func TestPacerWithPromptClaims(t *testing.T) {
	p := NewPacer(10 * time.Second)
	now := time.Unix(0, 0)
	if n := p.Next(now, 0, 0, 100); n != 0 {
		t.Fatalf("called %d without supply", n)
	}
	n := p.Next(now, 30, 0, 100)
	if n != 30 {
		t.Fatalf("called %d for 30 slots", n)
	}
	p.Called(now, n)
	now = now.Add(time.Second)
	if n := p.Next(now, 30, 0, 100); n != 0 {
		t.Fatalf("called %d while 30 are still expected", n)
	}
	if n := p.Next(now, 5, 25, 100); n != 0 {
		t.Fatalf("called %d while 5 are still expected", n)
	}
}

func TestAdvance(t *testing.T) {
	gaps := []store.Gap{{From: 10, To: 1000}}
	for _, c := range []struct {
		serving int64
		n       int
		issued  int64
		want    int64
		used    int
	}{
		{0, 5, 1100, 5, 5},
		{0, 5, 3, 3, 3},
		{8, 5, 1100, 1003, 5}, // 9, 10, jump, 1001..1003
		{10, 0, 1100, 10, 0},
		{10, 1, 1000, 1000, 0}, // holders inside the gap are called even with nobody behind
		{0, 20, 10, 10, 10},
		{1100, 5, 1100, 1100, 0},
	} {
		got, used := Advance(c.serving, c.n, c.issued, gaps)
		if got != c.want || used != c.used {
			t.Errorf("Advance(%d,%d,%d)=%d,%d want %d,%d", c.serving, c.n, c.issued, got, used, c.want, c.used)
		}
	}
}
