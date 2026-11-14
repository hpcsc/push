package push

import (
	"errors"
	"time"
)

var ErrUnauthenticated = errors.New("the request has no valid credentials")

// Auth is the user of a connection, and the end of the auth that opened it. A zero ExpiresAt means
// that only Settings.AuthTTL limits the auth.
type Auth struct {
	User      string
	ExpiresAt time.Time
}
