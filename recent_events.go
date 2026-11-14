package push

import (
	"container/list"
	"errors"
	"sync"
)

var errNotInRecentEvents = errors.New("the recent events do not hold every event after the position")

// recentEvents keeps the last published events of each topic, so that a short gap replays with no History call.
// It trusts the source: each topic gets every one of its events, in position order.
type recentEvents struct {
	total    int
	perTopic int

	mu      sync.Mutex
	count   int
	order   *list.List
	byTopic map[string]*list.Element
}

func newRecentEvents(total, perTopic int) *recentEvents {
	return &recentEvents{total: total, perTopic: perTopic, order: list.New(), byTopic: make(map[string]*list.Element)}
}

func (r *recentEvents) add(d delivery) {
	if r.total == 0 {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	element, ok := r.byTopic[d.event.Topic]
	if !ok {
		element = r.order.PushBack(&topicEvents{topic: d.event.Topic, coveredAfter: d.event.Position})
		r.byTopic[d.event.Topic] = element
	}
	r.order.MoveToBack(element)

	events := element.Value.(*topicEvents)
	if len(events.ring) > 0 && d.event.Position <= events.last().event.Position {
		return
	}

	before := len(events.ring)
	events.push(d, r.perTopic)
	r.count += len(events.ring) - before

	for r.count > r.total {
		oldest := r.order.Front()
		dropped := oldest.Value.(*topicEvents)
		r.order.Remove(oldest)
		delete(r.byTopic, dropped.topic)
		r.count -= len(dropped.ring)
	}
}

// after returns errNotInRecentEvents when only History can answer, and ErrReplayUnavailable when the gap is too large for any replay.
func (r *recentEvents) after(topic, position string) ([]delivery, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	element, ok := r.byTopic[topic]
	if !ok {
		return nil, errNotInRecentEvents
	}

	events := element.Value.(*topicEvents)
	if position < events.coveredAfter {
		// the ring dropped an event after the position and still holds a full ring after it, so the gap is larger than MaxReplayEvents
		if events.dropped {
			return nil, ErrReplayUnavailable
		}
		return nil, errNotInRecentEvents
	}

	return events.after(position), nil
}

type topicEvents struct {
	topic   string
	ring    []delivery
	start   int
	dropped bool
	// coveredAfter is the position after which the ring holds every event of the topic
	coveredAfter string
}

func (t *topicEvents) push(d delivery, capacity int) {
	if len(t.ring) < capacity {
		t.ring = append(t.ring, d)
		return
	}

	t.coveredAfter = t.ring[t.start].event.Position
	t.dropped = true
	t.ring[t.start] = d
	t.start = (t.start + 1) % len(t.ring)
}

func (t *topicEvents) last() delivery {
	return t.ring[(t.start+len(t.ring)-1)%len(t.ring)]
}

func (t *topicEvents) after(position string) []delivery {
	var result []delivery
	for i := range t.ring {
		d := t.ring[(t.start+i)%len(t.ring)]
		if d.event.Position > position {
			result = append(result, d)
		}
	}

	return result
}
