package push

import "context"

// VerifyFunc returns the auth of a credential, for example a session ID or a token. For a credential that it
// refuses, it returns ErrUnauthenticated.
type VerifyFunc func(ctx context.Context, credential string) (Auth, error)
