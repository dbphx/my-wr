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
	Events []Event `yaml:"events"`
	Demo   Demo    `yaml:"demo"`
}

type Event struct {
	ID          string `yaml:"id"`
	Mode        string `yaml:"mode"`
	Capacity    int    `yaml:"capacity"`
	Rate        int    `yaml:"rate"`
	HoldSeconds int    `yaml:"hold_seconds"`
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
	for _, e := range f.Events {
		err := errors.Join(e.create().Validate(), e.patch().Validate())
		if seen[e.ID] {
			err = errors.Join(err, errors.New("listed twice"))
		}
		if err != nil {
			return f, fmt.Errorf("%s: event %q: %w", path, e.ID, err)
		}
		seen[e.ID] = true
	}
	return f, nil
}

func (e Event) create() store.NewEvent {
	return store.NewEvent{ID: e.ID, Mode: e.Mode, Capacity: e.Capacity, Rate: e.Rate, HoldSeconds: e.HoldSeconds}
}

func (e Event) patch() store.Patch {
	return store.Patch{State: &e.State, Capacity: &e.Capacity, Rate: &e.Rate, HoldSeconds: &e.HoldSeconds}
}

// Apply creates missing events and updates the others. Events that are not in
// the file are left alone.
func (f File) Apply(ctx context.Context, s *store.Store) error {
	for _, e := range f.Events {
		if err := s.CreateEvent(ctx, e.create()); err != nil && !errors.Is(err, store.ErrExists) {
			return fmt.Errorf("event %q: %w", e.ID, err)
		}
		now, err := s.GetEvent(ctx, e.ID)
		if err == nil && now.Mode != e.Mode {
			err = fmt.Errorf("mode is %s and cannot change; use a new id", now.Mode)
		}
		if err == nil {
			_, err = s.UpdateEvent(ctx, e.ID, e.patch())
		}
		if err != nil {
			return fmt.Errorf("event %q: %w", e.ID, err)
		}
		slog.Info("event applied", "event", e.ID, "mode", e.Mode, "capacity", e.Capacity, "state", e.State)
	}
	return nil
}
