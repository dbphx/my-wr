// Package token signs tickets and access passes and verifies user identity.
package token

import (
	"crypto/ed25519"
	"errors"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const (
	ticketAudience = "wr-ticket"
	passAudience   = "wr-pass"
	maxUserLen     = 128
)

var ErrInvalid = errors.New("invalid token")

// Ticket is a place in an event's queue.
type Ticket struct {
	Event string
	User  string
	No    int64
}

type claims struct {
	Event string `json:"ev"`
	No    int64  `json:"no,omitempty"`
	jwt.RegisteredClaims
}

type Service struct {
	sign    ed25519.PrivateKey
	userKey ed25519.PublicKey
}

// New builds a Service. signKey signs tickets and passes; userKey verifies
// identity tokens issued by the main system.
func New(signKey ed25519.PrivateKey, userKey ed25519.PublicKey) *Service {
	return &Service{sign: signKey, userKey: userKey}
}

// SignTicket returns a ticket without expiry: it stays valid as long as the event runs.
func (s *Service) SignTicket(event, user string, no int64) (string, error) {
	return jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims{
		Event: event, No: no,
		RegisteredClaims: jwt.RegisteredClaims{Subject: user, Audience: jwt.ClaimStrings{ticketAudience}},
	}).SignedString(s.sign)
}

func (s *Service) ParseTicket(raw string) (Ticket, error) {
	var c claims
	_, err := jwt.ParseWithClaims(raw, &c,
		func(*jwt.Token) (any, error) { return s.sign.Public(), nil },
		jwt.WithValidMethods([]string{"EdDSA"}), jwt.WithAudience(ticketAudience))
	if err != nil || c.No <= 0 || c.Event == "" || c.Subject == "" {
		return Ticket{}, ErrInvalid
	}
	return Ticket{Event: c.Event, User: c.Subject, No: c.No}, nil
}

// SignPass returns proof of admission that the main system verifies offline.
func (s *Service) SignPass(event, user, claimID string, exp time.Time) (string, error) {
	return jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims{
		Event: event,
		RegisteredClaims: jwt.RegisteredClaims{
			ID: claimID, Subject: user, Audience: jwt.ClaimStrings{passAudience},
			// NumericDate truncates to seconds, so a pass never outlives its slot.
			ExpiresAt: jwt.NewNumericDate(exp),
		},
	}).SignedString(s.sign)
}

// VerifyUser returns the user id from an identity token.
func (s *Service) VerifyUser(raw string) (string, error) {
	var c jwt.RegisteredClaims
	_, err := jwt.ParseWithClaims(raw, &c,
		func(*jwt.Token) (any, error) { return s.userKey, nil },
		jwt.WithValidMethods([]string{"EdDSA"}), jwt.WithExpirationRequired())
	if err != nil || c.Subject == "" || len(c.Subject) > maxUserLen || strings.ContainsRune(c.Subject, 0) {
		return "", ErrInvalid
	}
	return c.Subject, nil
}
