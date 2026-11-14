package push

import (
	"context"
	"errors"
)

var ErrTicketInvalid = errors.New("the ticket is used, expired or unknown")

// TicketStore must delete a ticket when it redeems it, so that one ticket opens one connection only.
type TicketStore interface {
	Issue(ctx context.Context, auth Auth) (string, error)
	// Redeem returns ErrTicketInvalid for a ticket that is used, expired or unknown.
	Redeem(ctx context.Context, ticket string) (Auth, error)
}
