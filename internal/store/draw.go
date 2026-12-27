package store

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
)

// ErrDrawFixed is returned when draw is changed after people could join.
var ErrDrawFixed = errors.New("draw can only change while the event is scheduled")

// Everyone who joins before the opening of an event with a draw gets a random
// position among them. Tickets keep the number they were issued with; the
// position is computed from it, so nothing has to be handed out again. The seed
// is made at the opening: nobody, operators included, can know it earlier.
// worker/src/draw.js does the same calculation; testdata/draw.json binds both.

// Position returns the place in the queue of an issued number. It reports false
// while the draw is still to come. Different numbers have different positions.
func (e Event) Position(no int64) (int64, bool) {
	if !e.Draw {
		return no, true
	}
	seed, err := hex.DecodeString(e.DrawSeed)
	if err != nil || len(seed) != 16 {
		return 0, false
	}
	if no < 1 || no > e.DrawTo {
		return no, true // joined after the draw
	}
	// Only numbers that were handed out take part, so that missing ones stay
	// together in the gaps, where the controller skips them.
	rank, count := no, e.DrawTo
	for _, g := range e.Gaps {
		to := min(g.To, e.DrawTo) // a later failure can lengthen the last gap
		if g.From >= to {
			continue
		}
		if g.From < no && no <= to {
			return no, true
		}
		if to < no {
			rank -= to - g.From
		}
		count -= to - g.From
	}
	var key [4]uint32
	for i := range key {
		key[i] = binary.BigEndian.Uint32(seed[4*i:])
	}
	out := shuffle(rank-1, count, key) + 1
	for _, g := range e.Gaps { // in ascending order
		if to := min(g.To, e.DrawTo); g.From < to && out > g.From {
			out += to - g.From
		}
	}
	return out, true
}

// shuffle is a permutation of 0..n-1: a Feistel network over the next power of
// four, repeated until the result is in range.
func shuffle(x, n int64, key [4]uint32) int64 {
	bits := 4
	for int64(1)<<(2*bits) < n {
		bits++
	}
	mask := uint32(1)<<bits - 1
	for {
		l, r := uint32(x>>bits), uint32(x)&mask
		for i := range uint32(8) {
			f := mix(mix(r^key[i%4]) + i*0x9e3779b9 + key[(i+1)%4])
			l, r = r, l^(f&mask)
		}
		if x = int64(l)<<bits | int64(r); x < n {
			return x
		}
	}
}

func mix(x uint32) uint32 {
	x = (x ^ x>>16) * 0x85ebca6b
	x = (x ^ x>>13) * 0xc2b2ae35
	return x ^ x>>16
}

// DrawNow fixes the order of everyone holding a number up to issued. Only the
// first call has an effect. It returns the event as it is afterwards.
func (s *Store) DrawNow(ctx context.Context, id string, epoch, issued int64) (Event, error) {
	seed := make([]byte, 16)
	rand.Read(seed) // never fails
	// issued is stored along with it, so that gaps found later start above draw_to.
	tag, err := s.pool.Exec(ctx, `UPDATE events SET issued=GREATEST(issued,$3), draw_to=GREATEST(issued,$3), draw_seed=$4
		WHERE id=$1 AND epoch=$2 AND draw AND draw_seed='' AND state='open'`, id, epoch, issued, hex.EncodeToString(seed))
	if err != nil {
		return Event{}, err
	}
	e, err := s.GetEvent(ctx, id)
	if err == nil && tag.RowsAffected() == 0 && e.DrawSeed == "" {
		return e, ErrStaleEpoch
	}
	return e, err
}
