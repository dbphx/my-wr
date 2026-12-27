package eventfile

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dbphx/my-wr/internal/store"
	"github.com/dbphx/my-wr/internal/testenv"
)

const valid = `events: [{id: ID, mode: session, capacity: 10, rate: 5, hold_seconds: 60, state: open}]`

func load(t *testing.T, text string) (File, error) {
	t.Helper()
	p := filepath.Join(t.TempDir(), "events.yml")
	if err := os.WriteFile(p, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	return Load(p)
}

func TestRepositoryFileIsValid(t *testing.T) {
	if _, err := Load("../../events.yml"); err != nil {
		t.Fatal(err)
	}
}

func TestLoadRejectsMistakes(t *testing.T) {
	ok := strings.Replace(valid, "ID", "a", 1)
	for name, text := range map[string]string{
		"empty":         "",
		"no events":     "events: []",
		"misspelt":      strings.Replace(ok, "capacity", "capcity", 1),
		"capacity":      strings.Replace(ok, "10", "-1", 1),
		"mode":          strings.Replace(ok, "session", "other", 1),
		"does not fit":  "system: {max_inside: 9}\n" + ok,
		"limit":         "system: {max_rate: -1}\n" + ok,
		"missing state": strings.Replace(ok, ", state: open", "", 1),
		"twice":         "events:\n" + strings.Repeat("  - {id: a, mode: session, capacity: 1, rate: 1, hold_seconds: 1, state: open}\n", 2),
	} {
		if _, err := load(t, text); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestApply(t *testing.T) {
	ctx := context.Background()
	s, err := store.Open(ctx, testenv.Database(t, "wr_eventfile"), 4)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	id := testenv.EventID()
	text := strings.Replace(valid, "ID", id, 1)
	for _, step := range []struct {
		text     string
		capacity int
	}{{text, 10}, {text, 10}, {strings.Replace(text, "capacity: 10", "capacity: 13", 1), 13}, {strings.Replace(text, "capacity: 10", "capacity: 4", 1), 4}} {
		f, err := load(t, step.text)
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Apply(ctx, s); err != nil {
			t.Fatal(err)
		}
		e, err := s.GetEvent(ctx, id)
		if err != nil || e.Capacity != step.capacity || e.State != store.StateOpen {
			t.Fatalf("%+v %v", e, err)
		}
		if n, _ := s.SlotCounts(ctx, id); n["free"] != int64(step.capacity) {
			t.Fatalf("slots %v, want %d", n, step.capacity)
		}
	}
	f, _ := load(t, strings.Replace(text, "session", "inventory", 1))
	if err := f.Apply(ctx, s); err == nil {
		t.Fatal("mode change accepted")
	}
}

// Room moves between sales in one go, whatever their order in the file.
func TestApplyMovesRoomBetweenSales(t *testing.T) {
	ctx := context.Background()
	s, err := store.Open(ctx, testenv.Database(t, "wr_eventfile_room"), 4)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	a, b := testenv.EventID(), testenv.EventID()
	apply := func(limit, capA, capB int) error {
		f, err := load(t, fmt.Sprintf(`
system: {max_inside: %d, max_rate: 20}
events:
  - {id: %s, mode: session, capacity: %d, rate: 5, hold_seconds: 60, state: open, fixed_turn: true}
  - {id: %s, mode: session, capacity: %d, rate: 5, hold_seconds: 60, state: open}`, limit, a, capA, b, capB))
		if err != nil {
			return err
		}
		return f.Apply(ctx, s)
	}
	defer s.SetLimits(ctx, store.Limits{})
	for _, c := range [][3]int{{100, 70, 30}, {100, 30, 70}, {100, 70, 30}, {200, 150, 50}, {60, 20, 40}} {
		if err := apply(c[0], c[1], c[2]); err != nil {
			t.Fatalf("%v: %v", c, err)
		}
		l, err := s.Limits(ctx)
		if err != nil || l != (store.Limits{MaxInside: c[0], MaxRate: 20}) {
			t.Fatalf("%+v %v", l, err)
		}
	}
	if e, _ := s.GetEvent(ctx, a); !e.FixedTurn || e.Capacity != 20 {
		t.Fatalf("%+v", e)
	}
	if err := apply(50, 30, 30); err == nil {
		t.Fatal("a file that does not fit was accepted")
	}
	if e, _ := s.GetEvent(ctx, a); e.Capacity != 20 {
		t.Fatalf("a rejected file changed the capacity to %d", e.Capacity)
	}
}
