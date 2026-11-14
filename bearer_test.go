package push_test

import (
	"context"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/hpcsc/push"
	"github.com/stretchr/testify/require"
)

func TestBearer(t *testing.T) {
	t.Run("gives verify the token that the client offers as a protocol", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodGet, "/ws", nil)
		r.Header.Set("Sec-WebSocket-Protocol", "push.v1, bearer."+base64.RawURLEncoding.EncodeToString([]byte("a/b+c=")))

		auth, err := push.Bearer(credentialAsUser)(r)

		require.NoError(t, err)
		require.Equal(t, push.Auth{User: "a/b+c="}, auth)
	})

	t.Run("gives verify the token of an Authorization header", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodGet, "/ws", nil)
		r.Header.Set("Authorization", "Bearer abc")

		auth, err := push.Bearer(credentialAsUser)(r)

		require.NoError(t, err)
		require.Equal(t, push.Auth{User: "abc"}, auth)
	})

	t.Run("refuses a request without a token", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodGet, "/ws", nil)
		r.Header.Set("Sec-WebSocket-Protocol", "push.v1")

		_, err := push.Bearer(credentialAsUser)(r)

		require.ErrorIs(t, err, push.ErrUnauthenticated)
	})

	t.Run("refuses a bearer protocol that is not base64url", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodGet, "/ws", nil)
		r.Header.Set("Sec-WebSocket-Protocol", "push.v1, bearer.a*b")

		_, err := push.Bearer(credentialAsUser)(r)

		require.ErrorIs(t, err, push.ErrUnauthenticated)
	})
}

// credentialAsUser accepts every credential, and returns it as the user.
func credentialAsUser(_ context.Context, credential string) (push.Auth, error) {
	return push.Auth{User: credential}, nil
}
