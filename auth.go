package push

import (
	"errors"
	"net/http"
	"time"
)

var ErrUnauthenticated = errors.New("the request has no valid credentials")

// AuthenticateFunc returns the auth of a request. For a request without valid credentials, it returns
// ErrUnauthenticated, and SocketHandler closes the socket with CloseUnauthenticated. Another error gives 500.
// Cookie and Bearer make an AuthenticateFunc from a VerifyFunc.
type AuthenticateFunc func(r *http.Request) (Auth, error)

// Auth is the user of a connection, and the end of the auth that opened it. A zero ExpiresAt means
// that only Settings.AuthTTL limits the auth.
type Auth struct {
	User      string
	ExpiresAt time.Time
}
