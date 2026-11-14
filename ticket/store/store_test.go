package store_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hpcsc/push"
	"github.com/hpcsc/push/ticket"
	"github.com/stretchr/testify/require"
)

// testStore runs the scenarios that every ticket.Store must pass. newStore returns an empty store whose tickets
// live for ttl.
func testStore(t *testing.T, newStore func(t *testing.T, ttl time.Duration) ticket.Store) {
	t.Helper()

	t.Run("redeem", func(t *testing.T) {
		t.Run("returns the auth of an issued ticket", func(t *testing.T) {
			tickets := newStore(t, time.Minute)
			authExpiresAt := time.Date(2026, 11, 15, 10, 30, 0, 0, time.UTC)
			id, err := tickets.Issue(context.Background(), push.Auth{User: "alice", ExpiresAt: authExpiresAt})
			require.NoError(t, err)

			auth, err := tickets.Redeem(context.Background(), id)

			require.NoError(t, err)
			require.Equal(t, "alice", auth.User)
			require.WithinDuration(t, authExpiresAt, auth.ExpiresAt, 0)
		})

		t.Run("returns a zero auth expiry for an auth with no expiry", func(t *testing.T) {
			tickets := newStore(t, time.Minute)
			id, err := tickets.Issue(context.Background(), push.Auth{User: "alice"})
			require.NoError(t, err)

			auth, err := tickets.Redeem(context.Background(), id)

			require.NoError(t, err)
			require.True(t, auth.ExpiresAt.IsZero())
		})

		t.Run("refuses a ticket the second time", func(t *testing.T) {
			tickets := newStore(t, time.Minute)
			id, err := tickets.Issue(context.Background(), push.Auth{User: "alice"})
			require.NoError(t, err)
			_, err = tickets.Redeem(context.Background(), id)
			require.NoError(t, err)

			_, err = tickets.Redeem(context.Background(), id)

			require.ErrorIs(t, err, ticket.ErrInvalid)
		})

		t.Run("redeems a ticket one time when ten callers redeem it at the same time", func(t *testing.T) {
			tickets := newStore(t, time.Minute)
			id, err := tickets.Issue(context.Background(), push.Auth{User: "alice"})
			require.NoError(t, err)

			var redeemed, refused atomic.Int32
			var wg sync.WaitGroup
			start := make(chan struct{})
			for range 10 {
				wg.Go(func() {
					<-start
					_, err := tickets.Redeem(context.Background(), id)
					if err == nil {
						redeemed.Add(1)
					} else if errors.Is(err, ticket.ErrInvalid) {
						refused.Add(1)
					}
				})
			}
			close(start)
			wg.Wait()

			require.Equal(t, int32(1), redeemed.Load())
			require.Equal(t, int32(9), refused.Load())
		})

		t.Run("refuses an unknown ticket", func(t *testing.T) {
			tickets := newStore(t, time.Minute)

			_, err := tickets.Redeem(context.Background(), "no-such-ticket")

			require.ErrorIs(t, err, ticket.ErrInvalid)
		})

		t.Run("refuses a ticket after its lifetime", func(t *testing.T) {
			tickets := newStore(t, -time.Second)
			id, err := tickets.Issue(context.Background(), push.Auth{User: "alice"})
			require.NoError(t, err)

			_, err = tickets.Redeem(context.Background(), id)

			require.ErrorIs(t, err, ticket.ErrInvalid)
		})
	})
}
