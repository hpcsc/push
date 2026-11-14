package push

import (
	"context"
	"errors"
)

var ErrReplayUnavailable = errors.New("replay is not available")

type History interface {
	// UpdatesAfter returns ErrReplayUnavailable when it cannot return every update after the position.
	UpdatesAfter(ctx context.Context, topic string, after string, limit int) ([]Update, error)
}
