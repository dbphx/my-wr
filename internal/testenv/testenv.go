// Package testenv supplies the real services integration tests run against.
package testenv

import (
	"context"
	"net/url"
	"os"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Must returns an environment variable and fails the test when it is unset,
// so a misconfigured run never passes by silently skipping.
func Must(t testing.TB, key string) string {
	t.Helper()
	v := os.Getenv(key)
	if v == "" {
		t.Fatalf("%s is not set; run the tests with `make test`", key)
	}
	return v
}

// EventID returns a unique event id so tests can share one server.
func EventID() string { return "t-" + uuid.NewString() }

var created sync.Map

// Database returns the URL of a database private to the calling package,
// recreated once per test run: packages run in parallel, and a controller
// ticks every event it can see.
func Database(t testing.TB, name string) string {
	t.Helper()
	base := Must(t, "TEST_DATABASE_URL")
	u, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	once, _ := created.LoadOrStore(name, &sync.Once{})
	once.(*sync.Once).Do(func() {
		ctx := context.Background()
		c, err := pgx.Connect(ctx, base)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close(ctx)
		id := pgx.Identifier{name}.Sanitize()
		for _, q := range []string{`DROP DATABASE IF EXISTS ` + id + ` WITH (FORCE)`, `CREATE DATABASE ` + id} {
			if _, err := c.Exec(ctx, q); err != nil {
				t.Fatal(err)
			}
		}
	})
	return u.String()
}
