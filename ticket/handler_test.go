package ticket_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/hpcsc/push"
	"github.com/hpcsc/push/ticket"
	"github.com/hpcsc/push/ticket/store"
	"github.com/stretchr/testify/require"
)

func TestHandler(t *testing.T) {
	t.Run("issue", func(t *testing.T) {
		t.Run("issues a ticket that the store redeems for the authenticated user", func(t *testing.T) {
			tickets := store.NewMemory(time.Minute)
			handler := ticket.Handler(tickets, func(*http.Request) (push.Auth, error) {
				return push.Auth{User: "alice"}, nil
			}, slog.New(slog.DiscardHandler))
			recorder := httptest.NewRecorder()

			handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/tickets", nil))

			require.Equal(t, http.StatusOK, recorder.Code)
			var body struct {
				Ticket string `json:"ticket"`
			}
			require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &body))
			auth, err := tickets.Redeem(context.Background(), body.Ticket)
			require.NoError(t, err)
			require.Equal(t, "alice", auth.User)
		})

		t.Run("refuses a request that authenticate does not accept", func(t *testing.T) {
			handler := ticket.Handler(store.NewMemory(time.Minute), func(*http.Request) (push.Auth, error) {
				return push.Auth{}, push.ErrUnauthenticated
			}, slog.New(slog.DiscardHandler))
			recorder := httptest.NewRecorder()

			handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/tickets", nil))

			require.Equal(t, http.StatusUnauthorized, recorder.Code)
		})

		t.Run("answers 500 when authenticate fails for another reason", func(t *testing.T) {
			handler := ticket.Handler(store.NewMemory(time.Minute), func(*http.Request) (push.Auth, error) {
				return push.Auth{}, errors.New("the session database is down")
			}, slog.New(slog.DiscardHandler))
			recorder := httptest.NewRecorder()

			handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/tickets", nil))

			require.Equal(t, http.StatusInternalServerError, recorder.Code)
		})
	})
}
