package recent_test

import (
	"testing"

	"github.com/hpcsc/push/internal/recent"
	"github.com/stretchr/testify/require"
)

func TestUpdates(t *testing.T) {
	t.Run("after", func(t *testing.T) {
		t.Run("returns the updates after the position", func(t *testing.T) {
			updates := recent.NewUpdates[string](10, 10)
			updates.Add("red", "1", "red-1")
			updates.Add("red", "2", "red-2")
			updates.Add("red", "3", "red-3")

			after, err := updates.After("red", "1")

			require.NoError(t, err)
			require.Equal(t, []string{"red-2", "red-3"}, after)
		})

		t.Run("returns ErrNotHeld for a topic without updates", func(t *testing.T) {
			updates := recent.NewUpdates[string](10, 10)
			updates.Add("red", "1", "red-1")

			_, err := updates.After("blue", "0")

			require.ErrorIs(t, err, recent.ErrNotHeld)
		})

		t.Run("returns ErrNotHeld for a position before the first update", func(t *testing.T) {
			updates := recent.NewUpdates[string](10, 10)
			updates.Add("red", "2", "red-2")

			_, err := updates.After("red", "1")

			require.ErrorIs(t, err, recent.ErrNotHeld)
		})

		t.Run("returns ErrGapTooLarge when the topic dropped an update after the position", func(t *testing.T) {
			updates := recent.NewUpdates[string](10, 2)
			updates.Add("red", "1", "red-1")
			updates.Add("red", "2", "red-2")
			updates.Add("red", "3", "red-3")

			_, err := updates.After("red", "0")

			require.ErrorIs(t, err, recent.ErrGapTooLarge)
		})

		t.Run("returns the updates after the position of the last dropped update", func(t *testing.T) {
			updates := recent.NewUpdates[string](10, 2)
			updates.Add("red", "1", "red-1")
			updates.Add("red", "2", "red-2")
			updates.Add("red", "3", "red-3")

			after, err := updates.After("red", "1")

			require.NoError(t, err)
			require.Equal(t, []string{"red-2", "red-3"}, after)
		})
	})

	t.Run("add", func(t *testing.T) {
		t.Run("ignores an update that is not after the last update of its topic", func(t *testing.T) {
			updates := recent.NewUpdates[string](10, 10)
			updates.Add("red", "1", "red-1")
			updates.Add("red", "2", "red-2")

			updates.Add("red", "2", "red-2-again")
			updates.Add("red", "1", "red-1-again")

			after, err := updates.After("red", "1")
			require.NoError(t, err)
			require.Equal(t, []string{"red-2"}, after)
		})

		t.Run("drops the topic whose last update is the oldest when the total is full", func(t *testing.T) {
			updates := recent.NewUpdates[string](3, 10)
			updates.Add("red", "1", "red-1")
			updates.Add("blue", "1", "blue-1")
			updates.Add("red", "2", "red-2")

			updates.Add("green", "1", "green-1")

			_, err := updates.After("blue", "1")
			require.ErrorIs(t, err, recent.ErrNotHeld)
			after, err := updates.After("red", "1")
			require.NoError(t, err)
			require.Equal(t, []string{"red-2"}, after)
		})

		t.Run("keeps no update with a total of 0", func(t *testing.T) {
			updates := recent.NewUpdates[string](0, 10)

			updates.Add("red", "1", "red-1")

			_, err := updates.After("red", "0")
			require.ErrorIs(t, err, recent.ErrNotHeld)
		})
	})
}
