package recent_test

import (
	"testing"

	"github.com/hpcsc/push/internal/recent"
	"github.com/stretchr/testify/require"
)

func TestEvents(t *testing.T) {
	t.Run("after", func(t *testing.T) {
		t.Run("returns the events after the position", func(t *testing.T) {
			events := recent.NewEvents[string](10, 10)
			events.Add("red", "1", "red-1")
			events.Add("red", "2", "red-2")
			events.Add("red", "3", "red-3")

			after, err := events.After("red", "1")

			require.NoError(t, err)
			require.Equal(t, []string{"red-2", "red-3"}, after)
		})

		t.Run("returns ErrNotHeld for a topic without events", func(t *testing.T) {
			events := recent.NewEvents[string](10, 10)
			events.Add("red", "1", "red-1")

			_, err := events.After("blue", "0")

			require.ErrorIs(t, err, recent.ErrNotHeld)
		})

		t.Run("returns ErrNotHeld for a position before the first event", func(t *testing.T) {
			events := recent.NewEvents[string](10, 10)
			events.Add("red", "2", "red-2")

			_, err := events.After("red", "1")

			require.ErrorIs(t, err, recent.ErrNotHeld)
		})

		t.Run("returns ErrGapTooLarge when the topic dropped an event after the position", func(t *testing.T) {
			events := recent.NewEvents[string](10, 2)
			events.Add("red", "1", "red-1")
			events.Add("red", "2", "red-2")
			events.Add("red", "3", "red-3")

			_, err := events.After("red", "0")

			require.ErrorIs(t, err, recent.ErrGapTooLarge)
		})

		t.Run("returns the events after the position of the last dropped event", func(t *testing.T) {
			events := recent.NewEvents[string](10, 2)
			events.Add("red", "1", "red-1")
			events.Add("red", "2", "red-2")
			events.Add("red", "3", "red-3")

			after, err := events.After("red", "1")

			require.NoError(t, err)
			require.Equal(t, []string{"red-2", "red-3"}, after)
		})
	})

	t.Run("add", func(t *testing.T) {
		t.Run("ignores an event that is not after the last event of its topic", func(t *testing.T) {
			events := recent.NewEvents[string](10, 10)
			events.Add("red", "1", "red-1")
			events.Add("red", "2", "red-2")

			events.Add("red", "2", "red-2-again")
			events.Add("red", "1", "red-1-again")

			after, err := events.After("red", "1")
			require.NoError(t, err)
			require.Equal(t, []string{"red-2"}, after)
		})

		t.Run("drops the topic whose last event is the oldest when the total is full", func(t *testing.T) {
			events := recent.NewEvents[string](3, 10)
			events.Add("red", "1", "red-1")
			events.Add("blue", "1", "blue-1")
			events.Add("red", "2", "red-2")

			events.Add("green", "1", "green-1")

			_, err := events.After("blue", "1")
			require.ErrorIs(t, err, recent.ErrNotHeld)
			after, err := events.After("red", "1")
			require.NoError(t, err)
			require.Equal(t, []string{"red-2"}, after)
		})

		t.Run("keeps no event with a total of 0", func(t *testing.T) {
			events := recent.NewEvents[string](0, 10)

			events.Add("red", "1", "red-1")

			_, err := events.After("red", "0")
			require.ErrorIs(t, err, recent.ErrNotHeld)
		})
	})
}
