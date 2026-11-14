package recent

import (
	"container/list"
	"errors"
	"sync"
)

var (
	ErrNotHeld     = errors.New("the recent events do not hold every event after the position")
	ErrGapTooLarge = errors.New("an event after the position is no longer held, so the gap is larger than the events of one topic")
)

// Events keeps the last events of each topic, so that a short gap replays with no call to the store of all events.
// It trusts its caller: each topic gets every one of its events, in position order. Positions must sort as text.
type Events[T any] struct {
	total    int
	perTopic int

	mu      sync.Mutex
	count   int
	order   *list.List
	byTopic map[string]*list.Element
}

// NewEvents keeps at most perTopic events for each topic, and total events over all topics. A total of 0 keeps none.
func NewEvents[T any](total, perTopic int) *Events[T] {
	return &Events[T]{total: total, perTopic: perTopic, order: list.New(), byTopic: make(map[string]*list.Element)}
}

// Add ignores an event that is not after the last event of its topic. Above the total, Add drops the topic
// whose last Add is the oldest.
func (e *Events[T]) Add(topic, position string, event T) {
	if e.total == 0 {
		return
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	element, ok := e.byTopic[topic]
	if !ok {
		element = e.order.PushBack(&topicEvents[T]{topic: topic, coveredAfter: position})
		e.byTopic[topic] = element
	}
	e.order.MoveToBack(element)

	events := element.Value.(*topicEvents[T])
	if len(events.ring) > 0 && position <= events.last().position {
		return
	}

	before := len(events.ring)
	events.push(held[T]{position: position, event: event}, e.perTopic)
	e.count += len(events.ring) - before

	for e.count > e.total {
		oldest := e.order.Front()
		dropped := oldest.Value.(*topicEvents[T])
		e.order.Remove(oldest)
		delete(e.byTopic, dropped.topic)
		e.count -= len(dropped.ring)
	}
}

// After returns the events of the topic after the position. It returns ErrNotHeld when only the store of all
// events can answer, and ErrGapTooLarge when the gap is too large for any replay.
func (e *Events[T]) After(topic, position string) ([]T, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	element, ok := e.byTopic[topic]
	if !ok {
		return nil, ErrNotHeld
	}

	events := element.Value.(*topicEvents[T])
	if position < events.coveredAfter {
		// the ring dropped an event after the position and still holds a full ring after it, so the gap is larger than perTopic
		if events.dropped {
			return nil, ErrGapTooLarge
		}
		return nil, ErrNotHeld
	}

	return events.after(position), nil
}

type held[T any] struct {
	position string
	event    T
}

type topicEvents[T any] struct {
	topic   string
	ring    []held[T]
	start   int
	dropped bool
	// coveredAfter is the position after which the ring holds every event of the topic
	coveredAfter string
}

func (t *topicEvents[T]) push(h held[T], capacity int) {
	if len(t.ring) < capacity {
		t.ring = append(t.ring, h)
		return
	}

	t.coveredAfter = t.ring[t.start].position
	t.dropped = true
	t.ring[t.start] = h
	t.start = (t.start + 1) % len(t.ring)
}

func (t *topicEvents[T]) last() held[T] {
	return t.ring[(t.start+len(t.ring)-1)%len(t.ring)]
}

func (t *topicEvents[T]) after(position string) []T {
	var result []T
	for i := range t.ring {
		h := t.ring[(t.start+i)%len(t.ring)]
		if h.position > position {
			result = append(result, h.event)
		}
	}

	return result
}
