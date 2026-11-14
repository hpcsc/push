package push

import (
	"slices"
	"sync"
)

type subscription struct {
	send func(delivery) error

	mu        sync.Mutex
	replaying bool
	pending   []delivery
	cursor    string
}

func newSubscription(after string, send func(delivery) error) *subscription {
	return &subscription{send: send, replaying: true, cursor: after}
}

func (s *subscription) deliver(d delivery) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.replaying {
		s.pending = append(s.pending, d)
		return
	}

	_ = s.sendNewer(d)
}

func (s *subscription) finishReplay(replayed []delivery) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, d := range slices.Concat(replayed, s.pending) {
		if s.sendNewer(d) != nil {
			break
		}
	}

	s.replaying = false
	s.pending = nil
}

// caller must hold s.mu, so that the updates of one topic enter the send queue in position order
func (s *subscription) sendNewer(d delivery) error {
	if d.update.Position <= s.cursor {
		return nil
	}

	if err := s.send(d); err != nil {
		return err
	}

	s.cursor = d.update.Position
	return nil
}
