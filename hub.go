package push

import (
	"context"
	"errors"
	"expvar"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/coder/websocket"
)

var ErrReplayUnavailable = errors.New("replay is not available")

type History interface {
	// EventsAfter returns ErrReplayUnavailable when it cannot return every event after the position.
	EventsAfter(ctx context.Context, topic string, after string, limit int) ([]Event, error)
}

type Access interface {
	CanSubscribe(user, topic string) bool
}

// Auth is the user of a connection, and the end of the auth that opened it. A zero ExpiresAt means
// that only Settings.AuthTTL limits the auth.
type Auth struct {
	User      string
	ExpiresAt time.Time
}

type Client struct {
	Auth      Auth
	Reconnect bool
	// WriteDelay makes the server wait before each message to this client. Use it only to show a slow client in tests and demos.
	WriteDelay time.Duration
}

type Settings struct {
	Instance          string
	HeartbeatInterval time.Duration
	AuthTTL           time.Duration
	MaxAge            time.Duration
	SendQueueSize     int
	ReplayLimit       int
	WriteTimeout      time.Duration
	ReadLimit         int64
	MessagesPerSecond float64
	MessageBurst      int
}

func DefaultSettings() Settings {
	return Settings{
		HeartbeatInterval: 25 * time.Second,
		AuthTTL:           15 * time.Minute,
		MaxAge:            30 * time.Minute,
		SendQueueSize:     256,
		ReplayLimit:       200,
		WriteTimeout:      10 * time.Second,
		ReadLimit:         4096,
		MessagesPerSecond: 10,
		MessageBurst:      20,
	}
}

func (s Settings) check() error {
	positive := []struct {
		name  string
		value float64
	}{
		{"HeartbeatInterval", float64(s.HeartbeatInterval)},
		{"AuthTTL", float64(s.AuthTTL)},
		{"MaxAge", float64(s.MaxAge)},
		{"SendQueueSize", float64(s.SendQueueSize)},
		{"ReplayLimit", float64(s.ReplayLimit)},
		{"WriteTimeout", float64(s.WriteTimeout)},
		{"ReadLimit", float64(s.ReadLimit)},
		{"MessagesPerSecond", s.MessagesPerSecond},
		{"MessageBurst", float64(s.MessageBurst)},
	}

	var problems []error
	for _, setting := range positive {
		if setting.value <= 0 {
			problems = append(problems, fmt.Errorf("%s must be more than 0", setting.name))
		}
	}

	if s.ReplayLimit >= s.SendQueueSize {
		problems = append(problems, fmt.Errorf(
			"the replay limit (%d) must be smaller than the send queue (%d): a replay goes into the send queue at once",
			s.ReplayLimit, s.SendQueueSize))
	}

	return errors.Join(problems...)
}

type Hub struct {
	history  History
	access   Access
	settings Settings
	metrics  *metrics
	logger   *slog.Logger

	mu          sync.RWMutex
	connections map[*connection]struct{}
	topics      map[string]map[*connection]struct{}
}

func NewHub(history History, access Access, settings Settings, logger *slog.Logger) (*Hub, error) {
	if err := settings.check(); err != nil {
		return nil, err
	}

	h := &Hub{
		history:     history,
		access:      access,
		settings:    settings,
		metrics:     newMetrics(),
		logger:      logger,
		connections: make(map[*connection]struct{}),
		topics:      make(map[string]map[*connection]struct{}),
	}

	h.metrics.track("connections_open", func() any { return h.Len() })
	h.metrics.track("send_queue_longest", func() any { return h.longestSendQueue() })

	return h, nil
}

func (h *Hub) Metrics() expvar.Var {
	return h.metrics
}

// Serve returns when the connection closes.
func (h *Hub) Serve(ctx context.Context, ws *websocket.Conn, client Client) {
	ws.SetReadLimit(h.settings.ReadLimit)

	authExpiresAt := time.Now().Add(h.settings.AuthTTL)
	if !client.Auth.ExpiresAt.IsZero() && client.Auth.ExpiresAt.Before(authExpiresAt) {
		authExpiresAt = client.Auth.ExpiresAt
	}

	c := newConnection(ctx, h, ws, client, authExpiresAt)
	h.add(c)
	defer h.remove(c)

	h.metrics.connectionOpened(client.Reconnect)
	h.logger.Info("connection opened", "connection", c.id, "user", client.Auth.User, "reconnect", client.Reconnect)

	c.run()
}

func (h *Hub) Publish(e Event) {
	d, err := newDelivery(e)
	if err != nil {
		h.logger.Error("encode event", "topic", e.Topic, "position", e.Position, "error", err)
		return
	}

	h.mu.RLock()
	defer h.mu.RUnlock()

	for c := range h.topics[e.Topic] {
		c.deliver(d)
	}
}

func (h *Hub) Len() int {
	h.mu.RLock()
	defer h.mu.RUnlock()

	return len(h.connections)
}

func (h *Hub) longestSendQueue() int {
	h.mu.RLock()
	defer h.mu.RUnlock()

	longest := 0
	for c := range h.connections {
		longest = max(longest, c.queue.Len())
	}

	return longest
}

func (h *Hub) add(c *connection) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.connections[c] = struct{}{}
}

func (h *Hub) remove(c *connection) {
	h.mu.Lock()
	defer h.mu.Unlock()

	delete(h.connections, c)
	for _, topic := range c.topics() {
		h.leaveLocked(topic, c)
	}
}

func (h *Hub) join(topic string, c *connection) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.topics[topic] == nil {
		h.topics[topic] = make(map[*connection]struct{})
	}
	h.topics[topic][c] = struct{}{}
}

func (h *Hub) leave(topic string, c *connection) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.leaveLocked(topic, c)
}

// caller must hold h.mu
func (h *Hub) leaveLocked(topic string, c *connection) {
	delete(h.topics[topic], c)
	if len(h.topics[topic]) == 0 {
		delete(h.topics, topic)
	}
}
