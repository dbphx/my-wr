// Package testenv supplies the real services integration tests run against.
package testenv

import (
	"os"
	"testing"

	"github.com/google/uuid"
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

// EventID returns a unique event id so packages can share one database.
func EventID() string { return "t-" + uuid.NewString() }
