package push

import (
	"context"
	"errors"
)

var ErrReplayUnavailable = errors.New("replay is not available")

type History interface {
	// EventsAfter returns ErrReplayUnavailable when it cannot return every event after the position.
	EventsAfter(ctx context.Context, topic string, after string, limit int) ([]Event, error)
}
