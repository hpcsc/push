package recent

import (
	"container/list"
	"errors"
	"sync"
)

var (
	ErrNotHeld     = errors.New("the recent updates do not hold every update after the position")
	ErrGapTooLarge = errors.New("an update after the position is no longer held, so the gap is larger than the updates of one topic")
)

// Updates keeps the last updates of each topic, so that a short gap replays with no call to the history of all updates.
// It trusts its caller: each topic gets every one of its updates, in position order. Positions must sort as text.
type Updates[T any] struct {
	total    int
	perTopic int

	mu      sync.Mutex
	count   int
	order   *list.List
	byTopic map[string]*list.Element
}

// NewUpdates keeps at most perTopic updates for each topic, and total updates over all topics. A total of 0 keeps none.
func NewUpdates[T any](total, perTopic int) *Updates[T] {
	return &Updates[T]{total: total, perTopic: perTopic, order: list.New(), byTopic: make(map[string]*list.Element)}
}

// Add ignores an update that is not after the last update of its topic. Above the total, Add drops the topic
// whose last Add is the oldest.
func (u *Updates[T]) Add(topic, position string, update T) {
	if u.total == 0 {
		return
	}

	u.mu.Lock()
	defer u.mu.Unlock()

	element, ok := u.byTopic[topic]
	if !ok {
		element = u.order.PushBack(&topicUpdates[T]{topic: topic, capacity: u.perTopic, coveredAfter: position})
		u.byTopic[topic] = element
	}
	u.order.MoveToBack(element)

	u.count += element.Value.(*topicUpdates[T]).add(position, update)

	for u.count > u.total {
		oldest := u.order.Front()
		dropped := oldest.Value.(*topicUpdates[T])
		u.order.Remove(oldest)
		delete(u.byTopic, dropped.topic)
		u.count -= dropped.count()
	}
}

// After returns the updates of the topic after the position. It returns ErrNotHeld when only the history of all
// updates can answer, and ErrGapTooLarge when the gap is too large for any replay.
func (u *Updates[T]) After(topic, position string) ([]T, error) {
	u.mu.Lock()
	defer u.mu.Unlock()

	element, ok := u.byTopic[topic]
	if !ok {
		return nil, ErrNotHeld
	}

	return element.Value.(*topicUpdates[T]).after(position)
}

type held[T any] struct {
	position string
	update   T
}

type topicUpdates[T any] struct {
	topic    string
	capacity int
	ring     []held[T]
	start    int
	dropped  bool
	// coveredAfter is the position after which the ring holds every update of the topic
	coveredAfter string
}

// add returns the number of updates that the ring holds in addition: 0 when it ignores the update, and when the
// update replaces the oldest update.
func (t *topicUpdates[T]) add(position string, update T) int {
	if len(t.ring) > 0 && position <= t.last().position {
		return 0
	}

	h := held[T]{position: position, update: update}
	if len(t.ring) < t.capacity {
		t.ring = append(t.ring, h)
		return 1
	}

	t.coveredAfter = t.ring[t.start].position
	t.dropped = true
	t.ring[t.start] = h
	t.start = (t.start + 1) % len(t.ring)
	return 0
}

func (t *topicUpdates[T]) after(position string) ([]T, error) {
	if position < t.coveredAfter {
		// the ring dropped an update after the position and still holds a full ring after it, so the gap is larger than the capacity
		if t.dropped {
			return nil, ErrGapTooLarge
		}
		return nil, ErrNotHeld
	}

	var result []T
	for i := range t.ring {
		h := t.ring[(t.start+i)%len(t.ring)]
		if h.position > position {
			result = append(result, h.update)
		}
	}

	return result, nil
}

func (t *topicUpdates[T]) count() int {
	return len(t.ring)
}

func (t *topicUpdates[T]) last() held[T] {
	return t.ring[(t.start+len(t.ring)-1)%len(t.ring)]
}
