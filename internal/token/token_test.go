package token

import (
	"crypto/ed25519"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

func setup(t *testing.T) (*Service, ed25519.PrivateKey) {
	t.Helper()
	_, sign, _ := ed25519.GenerateKey(nil)
	userPub, user, _ := ed25519.GenerateKey(nil)
	return New(sign, userPub), user
}

func userToken(t *testing.T, key ed25519.PrivateKey, c jwt.MapClaims) string {
	t.Helper()
	s, err := jwt.NewWithClaims(jwt.SigningMethodEdDSA, c).SignedString(key)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestTicketRoundTrip(t *testing.T) {
	s, _ := setup(t)
	raw, err := s.SignTicket("ev", "u1", 42)
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.ParseTicket(raw)
	if err != nil || got != (Ticket{Event: "ev", User: "u1", No: 42}) {
		t.Fatalf("got %+v, %v", got, err)
	}
	other, _ := setup(t)
	if _, err := other.ParseTicket(raw); err == nil {
		t.Fatal("ticket signed by another key was accepted")
	}
}

func TestPassIsNotATicket(t *testing.T) {
	s, _ := setup(t)
	raw, err := s.SignPass("ev", "u1", "c1", time.Now().Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.ParseTicket(raw); err == nil {
		t.Fatal("pass was accepted as a ticket")
	}
}

func TestVerifyUser(t *testing.T) {
	s, key := setup(t)
	exp := time.Now().Add(time.Hour).Unix()
	if u, err := s.VerifyUser(userToken(t, key, jwt.MapClaims{"sub": "u1", "exp": exp})); err != nil || u != "u1" {
		t.Fatalf("got %q, %v", u, err)
	}
	for name, c := range map[string]jwt.MapClaims{
		"no exp":   {"sub": "u1"},
		"expired":  {"sub": "u1", "exp": time.Now().Add(-time.Hour).Unix()},
		"no sub":   {"exp": exp},
		"long sub": {"sub": strings.Repeat("x", 129), "exp": exp},
		"nul sub":  {"sub": "a\x00b", "exp": exp},
	} {
		if _, err := s.VerifyUser(userToken(t, key, c)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
