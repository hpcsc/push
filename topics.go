package push

import (
	"context"
	"errors"
	"log/slog"
	"sync"

	"github.com/hpcsc/push/internal/recent"
)

var errReplayBusy = errors.New("no free replay slot before the replay timeout")

// topics holds the subscribers of each topic of one instance, and the recent updates that a new subscriber gets first.
type topics struct {
	history  History
	settings Settings
	metrics  *metrics
	logger   *slog.Logger

	recent      *recent.Updates[delivery]
	replaySlots chan struct{}

	mu          sync.RWMutex
	subscribers map[string]map[*connection]struct{}
}

func newTopics(history History, settings Settings, metrics *metrics, logger *slog.Logger) *topics {
	return &topics{
		history:     history,
		settings:    settings,
		metrics:     metrics,
		logger:      logger,
		recent:      recent.NewUpdates[delivery](settings.MaxRecentUpdates, settings.MaxReplayUpdates),
		replaySlots: make(chan struct{}, settings.MaxConcurrentReplays),
		subscribers: make(map[string]map[*connection]struct{}),
	}
}

func (t *topics) publish(u Update) {
	d, err := newDelivery(u)
	if err != nil {
		t.logger.Error("encode update", "topic", u.Topic, "position", u.Position, "error", err)
		return
	}

	// the recent updates get the update before the subscribers do: a subscription that joins between the two then finds it in the replay
	t.recent.Add(u.Topic, u.Position, d)

	t.mu.RLock()
	defer t.mu.RUnlock()

	for c := range t.subscribers[u.Topic] {
		c.deliver(d)
	}
}

// subscribe returns the updates of the topic after the position, and errReplayBusy when no History slot is free
// before the replay timeout. After an error, the connection is not a subscriber of the topic.
func (t *topics) subscribe(ctx context.Context, c *connection, topic, after string) ([]delivery, error) {
	// the join comes before the replay: an update that publish sends between the two then goes to the subscription, which holds it until the replay ends
	t.join(c, topic)

	replayed, err := t.replay(ctx, topic, after)
	if err != nil {
		t.unsubscribe(c, topic)
		return nil, err
	}

	return replayed, nil
}

func (t *topics) unsubscribe(c *connection, topic string) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.leaveLocked(c, topic)
}

func (t *topics) unsubscribeAll(c *connection) {
	subscribed := c.subscribedTopics()

	t.mu.Lock()
	defer t.mu.Unlock()

	for _, topic := range subscribed {
		t.leaveLocked(c, topic)
	}
}

func (t *topics) join(c *connection, topic string) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.subscribers[topic] == nil {
		t.subscribers[topic] = make(map[*connection]struct{})
	}
	t.subscribers[topic][c] = struct{}{}
}

// caller must hold t.mu
func (t *topics) leaveLocked(c *connection, topic string) {
	delete(t.subscribers[topic], c)
	if len(t.subscribers[topic]) == 0 {
		delete(t.subscribers, topic)
	}
}

func (t *topics) replay(ctx context.Context, topic, after string) ([]delivery, error) {
	held, err := t.recent.After(topic, after)
	if err == nil {
		t.metrics.replayedFromRecentUpdates(len(held))
		return held, nil
	}
	if errors.Is(err, recent.ErrGapTooLarge) {
		return nil, ErrReplayUnavailable
	}

	ctx, cancel := context.WithTimeout(ctx, t.settings.ReplayTimeout)
	defer cancel()

	select {
	case t.replaySlots <- struct{}{}:
		defer func() { <-t.replaySlots }()
	case <-ctx.Done():
		return nil, errReplayBusy
	}

	updates, err := t.history.UpdatesAfter(ctx, topic, after, t.settings.MaxReplayUpdates)
	if err != nil {
		return nil, err
	}

	t.metrics.replayedFromHistory(len(updates))
	return t.deliveries(updates), nil
}

func (t *topics) deliveries(updates []Update) []delivery {
	result := make([]delivery, 0, len(updates))
	for _, u := range updates {
		d, err := newDelivery(u)
		if err != nil {
			t.logger.Error("encode update", "topic", u.Topic, "position", u.Position, "error", err)
			continue
		}
		result = append(result, d)
	}

	return result
}
