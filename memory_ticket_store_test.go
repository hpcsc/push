package push_test

import (
	"context"
	"testing"
	"time"

	"github.com/hpcsc/push"
	"github.com/stretchr/testify/require"
)

func TestMemoryTicketStore(t *testing.T) {
	t.Run("redeem", func(t *testing.T) {
		t.Run("returns the auth of an issued ticket", func(t *testing.T) {
			store := push.NewMemoryTicketStore(time.Minute)
			ticket, err := store.Issue(context.Background(), push.Auth{User: "alice"})
			require.NoError(t, err)

			auth, err := store.Redeem(context.Background(), ticket)

			require.NoError(t, err)
			require.Equal(t, "alice", auth.User)
		})

		t.Run("refuses a ticket the second time", func(t *testing.T) {
			store := push.NewMemoryTicketStore(time.Minute)
			ticket, err := store.Issue(context.Background(), push.Auth{User: "alice"})
			require.NoError(t, err)
			_, err = store.Redeem(context.Background(), ticket)
			require.NoError(t, err)

			_, err = store.Redeem(context.Background(), ticket)

			require.ErrorIs(t, err, push.ErrTicketInvalid)
		})

		t.Run("refuses an unknown ticket", func(t *testing.T) {
			store := push.NewMemoryTicketStore(time.Minute)

			_, err := store.Redeem(context.Background(), "no-such-ticket")

			require.ErrorIs(t, err, push.ErrTicketInvalid)
		})

		t.Run("refuses a ticket after its lifetime", func(t *testing.T) {
			store := push.NewMemoryTicketStore(-time.Second)
			ticket, err := store.Issue(context.Background(), push.Auth{User: "alice"})
			require.NoError(t, err)

			_, err = store.Redeem(context.Background(), ticket)

			require.ErrorIs(t, err, push.ErrTicketInvalid)
		})
	})
}
