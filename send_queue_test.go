package push_test

import (
	"context"
	"testing"
	"time"

	"github.com/hpcsc/push"
	"github.com/stretchr/testify/require"
)

func TestSendQueue(t *testing.T) {
	t.Run("push", func(t *testing.T) {
		t.Run("moves the replacement for a waiting key to the end", func(t *testing.T) {
			queue := push.NewSendQueue[string](10)
			_, err := queue.Push("card-1", "first")
			require.NoError(t, err)
			_, err = queue.Push("card-2", "second")
			require.NoError(t, err)

			replaced, err := queue.Push("card-1", "third")

			require.NoError(t, err)
			require.True(t, replaced)
			require.Equal(t, []string{"second", "third"}, popItems(t, queue, 2))
		})

		t.Run("keeps every item that has an empty key", func(t *testing.T) {
			queue := push.NewSendQueue[string](10)
			_, err := queue.Push("", "pong")
			require.NoError(t, err)

			replaced, err := queue.Push("", "subscribed")

			require.NoError(t, err)
			require.False(t, replaced)
			require.Equal(t, []string{"pong", "subscribed"}, popItems(t, queue, 2))
		})

		t.Run("rejects a new key when the queue is full", func(t *testing.T) {
			queue := push.NewSendQueue[string](2)
			_, err := queue.Push("card-1", "first")
			require.NoError(t, err)
			_, err = queue.Push("card-2", "second")
			require.NoError(t, err)

			_, err = queue.Push("card-3", "third")

			require.ErrorIs(t, err, push.ErrSendQueueFull)
			require.Equal(t, 2, queue.Len())
		})

		t.Run("accepts the replacement for a waiting key when the queue is full", func(t *testing.T) {
			queue := push.NewSendQueue[string](2)
			_, err := queue.Push("card-1", "first")
			require.NoError(t, err)
			_, err = queue.Push("card-2", "second")
			require.NoError(t, err)

			replaced, err := queue.Push("card-1", "third")

			require.NoError(t, err)
			require.True(t, replaced)
			require.Equal(t, []string{"second", "third"}, popItems(t, queue, 2))
		})
	})

	t.Run("pop", func(t *testing.T) {
		t.Run("waits until an item arrives", func(t *testing.T) {
			queue := push.NewSendQueue[string](10)
			go func() {
				time.Sleep(20 * time.Millisecond)
				_, _ = queue.Push("", "late")
			}()

			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			item, err := queue.Pop(ctx)

			require.NoError(t, err)
			require.Equal(t, "late", item)
		})

		t.Run("returns the context error when the context ends", func(t *testing.T) {
			queue := push.NewSendQueue[string](10)
			ctx, cancel := context.WithCancel(context.Background())
			cancel()

			_, err := queue.Pop(ctx)

			require.ErrorIs(t, err, context.Canceled)
		})
	})
}

func popItems(t *testing.T, queue *push.SendQueue[string], count int) []string {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	items := make([]string, 0, count)
	for range count {
		item, err := queue.Pop(ctx)
		require.NoError(t, err)
		items = append(items, item)
	}

	require.Zero(t, queue.Len())
	return items
}
