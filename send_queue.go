package push

import (
	"container/list"
	"context"
	"errors"
	"sync"
)

var ErrSendQueueFull = errors.New("send queue is full")

type queued[T any] struct {
	key  string
	item T
}

type SendQueue[T any] struct {
	limit int
	ready chan struct{}

	mu    sync.Mutex
	order *list.List
	byKey map[string]*list.Element
}

func NewSendQueue[T any](limit int) *SendQueue[T] {
	return &SendQueue[T]{
		limit: limit,
		ready: make(chan struct{}, 1),
		order: list.New(),
		byKey: make(map[string]*list.Element),
	}
}

// Push replaces the waiting item that has the same key. An empty key replaces nothing.
func (q *SendQueue[T]) Push(key string, item T) (replaced bool, err error) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if previous, ok := q.byKey[key]; ok {
		// the replacement goes to the end: in place, it can overtake an older item, and a client cursor then skips that item
		q.order.Remove(previous)
		delete(q.byKey, key)
		replaced = true
	}

	if q.order.Len() >= q.limit {
		return replaced, ErrSendQueueFull
	}

	element := q.order.PushBack(queued[T]{key: key, item: item})
	if key != "" {
		q.byKey[key] = element
	}

	select {
	case q.ready <- struct{}{}:
	default:
	}

	return replaced, nil
}

func (q *SendQueue[T]) Pop(ctx context.Context) (T, error) {
	for {
		if item, ok := q.takeFirst(); ok {
			return item, nil
		}

		select {
		case <-ctx.Done():
			var zero T
			return zero, ctx.Err()
		case <-q.ready:
		}
	}
}

func (q *SendQueue[T]) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()

	return q.order.Len()
}

func (q *SendQueue[T]) takeFirst() (T, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	first := q.order.Front()
	if first == nil {
		var zero T
		return zero, false
	}

	q.order.Remove(first)
	entry := first.Value.(queued[T])
	if entry.key != "" {
		delete(q.byKey, entry.key)
	}

	return entry.item, true
}
