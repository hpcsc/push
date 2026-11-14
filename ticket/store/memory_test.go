package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/hpcsc/push"
	"github.com/hpcsc/push/ticket"
	"github.com/hpcsc/push/ticket/store"
	"github.com/stretchr/testify/require"
)

func TestMemory(t *testing.T) {
	t.Run("redeem", func(t *testing.T) {
		t.Run("returns the auth of an issued ticket", func(t *testing.T) {
			tickets := store.NewMemory(time.Minute)
			id, err := tickets.Issue(context.Background(), push.Auth{User: "alice"})
			require.NoError(t, err)

			auth, err := tickets.Redeem(context.Background(), id)

			require.NoError(t, err)
			require.Equal(t, "alice", auth.User)
		})

		t.Run("refuses a ticket the second time", func(t *testing.T) {
			tickets := store.NewMemory(time.Minute)
			id, err := tickets.Issue(context.Background(), push.Auth{User: "alice"})
			require.NoError(t, err)
			_, err = tickets.Redeem(context.Background(), id)
			require.NoError(t, err)

			_, err = tickets.Redeem(context.Background(), id)

			require.ErrorIs(t, err, ticket.ErrInvalid)
		})

		t.Run("refuses an unknown ticket", func(t *testing.T) {
			tickets := store.NewMemory(time.Minute)

			_, err := tickets.Redeem(context.Background(), "no-such-ticket")

			require.ErrorIs(t, err, ticket.ErrInvalid)
		})

		t.Run("refuses a ticket after its lifetime", func(t *testing.T) {
			tickets := store.NewMemory(-time.Second)
			id, err := tickets.Issue(context.Background(), push.Auth{User: "alice"})
			require.NoError(t, err)

			_, err = tickets.Redeem(context.Background(), id)

			require.ErrorIs(t, err, ticket.ErrInvalid)
		})
	})
}
