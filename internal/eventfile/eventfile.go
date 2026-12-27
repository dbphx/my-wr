// Package eventfile keeps events in step with a YAML file.
package eventfile

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"

	"go.yaml.in/yaml/v3"

	"github.com/dbphx/my-wr/internal/store"
)

type File struct {
	System *store.Limits `yaml:"system"` // left as it is when missing
	Events []Event       `yaml:"events"`
	Demo   Demo          `yaml:"demo"`
}

type Event struct {
	ID          string `yaml:"id"`
	Mode        string `yaml:"mode"`
	Capacity    int    `yaml:"capacity"`
	Rate        int    `yaml:"rate"`
	HoldSeconds int    `yaml:"hold_seconds"`
	FixedTurn   bool   `yaml:"fixed_turn"`
	Draw        bool   `yaml:"draw"`
	State       string `yaml:"state"`
}

// Demo configures cmd/wrdemo only.
type Demo struct {
	Users  int `yaml:"users"`
	Finish int `yaml:"finish"`
}

// Load reads and checks the whole file, so a mistake changes nothing.
func Load(path string) (File, error) {
	var f File
	raw, err := os.ReadFile(path)
	if err != nil {
		return f, err
	}
	d := yaml.NewDecoder(bytes.NewReader(raw))
	d.KnownFields(true) // a misspelt setting must not be ignored
	if err := d.Decode(&f); err != nil {
		return f, fmt.Errorf("%s: %w", path, err)
	}
	if len(f.Events) == 0 {
		return f, fmt.Errorf("%s: no events", path)
	}
	seen := map[string]bool{}
	inside := 0
	for _, e := range f.Events {
		err := errors.Join(e.create().Validate(), e.patch().Validate())
		if seen[e.ID] {
			err = errors.Join(err, errors.New("listed twice"))
		}
		if err != nil {
			return f, fmt.Errorf("%s: event %q: %w", path, e.ID, err)
		}
		seen[e.ID] = true
		if e.Mode == store.ModeSession && e.State != store.StateScheduled && e.State != store.StateClosed {
			inside += e.Capacity
		}
	}
	if f.System != nil {
		err := f.System.Validate()
		if m := f.System.MaxInside; err == nil && m > 0 && inside > m {
			err = &store.LimitError{Needed: inside, Max: m}
		}
		if err != nil {
			return f, fmt.Errorf("%s: system: %w", path, err)
		}
	}
	return f, nil
}

func (e Event) create() store.NewEvent {
	return store.NewEvent{ID: e.ID, Mode: e.Mode, Capacity: e.Capacity, Rate: e.Rate, HoldSeconds: e.HoldSeconds, FixedTurn: e.FixedTurn, Draw: e.Draw}
}

func (e Event) patch() store.Patch {
	return store.Patch{State: &e.State, Capacity: &e.Capacity, Rate: &e.Rate, HoldSeconds: &e.HoldSeconds, FixedTurn: &e.FixedTurn, Draw: &e.Draw}
}

// Apply creates missing events and updates the others, all or nothing. Events
// that are not in the file are left alone.
func (f File) Apply(ctx context.Context, s *store.Store) error {
	wanted := make([]store.Wanted, len(f.Events))
	for i, e := range f.Events {
		wanted[i] = store.Wanted{New: e.create(), Patch: e.patch()}
	}
	if err := s.Apply(ctx, f.System, wanted); err != nil {
		return err
	}
	for _, e := range f.Events {
		slog.Info("event applied", "event", e.ID, "mode", e.Mode, "capacity", e.Capacity, "state", e.State)
	}
	return nil
}
