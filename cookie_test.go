package push_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/hpcsc/push"
	"github.com/stretchr/testify/require"
)

func TestCookie(t *testing.T) {
	t.Run("gives verify the value of the cookie", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodGet, "/ws", nil)
		r.AddCookie(&http.Cookie{Name: "session", Value: "session-1"})

		auth, err := push.Cookie("session", credentialAsUser)(r)

		require.NoError(t, err)
		require.Equal(t, push.Auth{User: "session-1"}, auth)
	})

	t.Run("refuses a request without the cookie", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodGet, "/ws", nil)
		r.AddCookie(&http.Cookie{Name: "other", Value: "session-1"})

		_, err := push.Cookie("session", credentialAsUser)(r)

		require.ErrorIs(t, err, push.ErrUnauthenticated)
	})
}
