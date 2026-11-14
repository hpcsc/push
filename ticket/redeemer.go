package ticket

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/hpcsc/push"
)

// Redeemer authenticates a socket request by the one-time ticket in the ticket parameter of its URL.
func Redeemer(store Store) func(*http.Request) (push.Auth, error) {
	return func(r *http.Request) (push.Auth, error) {
		auth, err := store.Redeem(r.Context(), r.URL.Query().Get("ticket"))
		if errors.Is(err, ErrInvalid) {
			return push.Auth{}, fmt.Errorf("%w: %w", push.ErrUnauthenticated, err)
		}

		return auth, err
	}
}
