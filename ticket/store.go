package ticket

import (
	"context"
	"errors"

	"github.com/hpcsc/push"
)

var ErrInvalid = errors.New("the ticket is used, expired or unknown")

// Store must delete a ticket when it redeems it, so that one ticket opens one connection only.
type Store interface {
	Issue(ctx context.Context, auth push.Auth) (string, error)
	// Redeem returns ErrInvalid for a ticket that is used, expired or unknown.
	Redeem(ctx context.Context, ticket string) (push.Auth, error)
}
