package push

import (
	"expvar"
	"time"
)

type metrics struct {
	all               *expvar.Map
	opened            *expvar.Int
	refused           *expvar.Int
	unauthenticated   *expvar.Int
	reconnects        *expvar.Int
	closed            *expvar.Map
	sent              *expvar.Int
	replaced          *expvar.Int
	replayed          *expvar.Int
	fromRecentUpdates *expvar.Int
	fromHistory       *expvar.Int
	resyncs           *expvar.Int
	latency           *expvar.Map
}

func newMetrics() *metrics {
	m := &metrics{
		all:               new(expvar.Map).Init(),
		opened:            new(expvar.Int),
		refused:           new(expvar.Int),
		unauthenticated:   new(expvar.Int),
		reconnects:        new(expvar.Int),
		closed:            new(expvar.Map).Init(),
		sent:              new(expvar.Int),
		replaced:          new(expvar.Int),
		replayed:          new(expvar.Int),
		fromRecentUpdates: new(expvar.Int),
		fromHistory:       new(expvar.Int),
		resyncs:           new(expvar.Int),
		latency:           new(expvar.Map).Init(),
	}

	m.all.Set("connections_opened", m.opened)
	m.all.Set("connections_refused", m.refused)
	m.all.Set("connections_unauthenticated", m.unauthenticated)
	m.all.Set("reconnects", m.reconnects)
	m.all.Set("connections_closed", m.closed)
	m.all.Set("messages_sent", m.sent)
	m.all.Set("messages_replaced", m.replaced)
	m.all.Set("updates_replayed", m.replayed)
	m.all.Set("replays_from_recent_updates", m.fromRecentUpdates)
	m.all.Set("replays_from_history", m.fromHistory)
	m.all.Set("resyncs", m.resyncs)
	m.all.Set("push_latency", m.latency)

	return m
}

func (m *metrics) String() string {
	return m.all.String()
}

func (m *metrics) track(name string, value func() any) {
	m.all.Set(name, expvar.Func(value))
}

func (m *metrics) connectionOpened(reconnect bool) {
	m.opened.Add(1)
	if reconnect {
		m.reconnects.Add(1)
	}
}

func (m *metrics) connectionRefused() {
	m.refused.Add(1)
}

func (m *metrics) connectionUnauthenticated() {
	m.unauthenticated.Add(1)
}

func (m *metrics) connectionClosed(cause string) {
	m.closed.Add(cause, 1)
}

func (m *metrics) messageSent(createdAt time.Time) {
	m.sent.Add(1)
	if !createdAt.IsZero() {
		m.latency.Add(m.latencyBucket(time.Since(createdAt)), 1)
	}
}

func (m *metrics) messageReplaced() {
	m.replaced.Add(1)
}

func (m *metrics) replayedFromRecentUpdates(count int) {
	m.fromRecentUpdates.Add(1)
	m.replayed.Add(int64(count))
}

func (m *metrics) replayedFromHistory(count int) {
	m.fromHistory.Add(1)
	m.replayed.Add(int64(count))
}

func (m *metrics) resyncSent() {
	m.resyncs.Add(1)
}

func (m *metrics) latencyBucket(d time.Duration) string {
	switch {
	case d <= 10*time.Millisecond:
		return "le_10ms"
	case d <= 50*time.Millisecond:
		return "le_50ms"
	case d <= 250*time.Millisecond:
		return "le_250ms"
	case d <= time.Second:
		return "le_1s"
	default:
		return "gt_1s"
	}
}
