package push

import (
	"context"
	"encoding/json"
	"errors"
	"expvar"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

var ErrReplayUnavailable = errors.New("replay is not available")

var errReplayBusy = errors.New("no free replay slot before the replay timeout")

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
	// RecentEvents is the number of published events, over all topics, that the hub keeps in memory for replays. 0 turns the memory off.
	RecentEvents         int
	MaxConcurrentReplays int
	ReplayTimeout        time.Duration
	WriteTimeout         time.Duration
	ReadLimit            int64
	MessagesPerSecond    float64
	MessageBurst         int
	// MaxConnections is the most sockets that SocketHandler keeps open at the same time. 0 turns the limit off.
	MaxConnections int
	// DrainDelay is the wait between the failed health check and the first close, so that the load balancer stops new connections first.
	DrainDelay  time.Duration
	DrainPeriod time.Duration
}

func DefaultSettings() Settings {
	return Settings{
		HeartbeatInterval:    25 * time.Second,
		AuthTTL:              15 * time.Minute,
		MaxAge:               30 * time.Minute,
		SendQueueSize:        256,
		ReplayLimit:          200,
		RecentEvents:         10_000,
		MaxConcurrentReplays: 8,
		ReplayTimeout:        5 * time.Second,
		WriteTimeout:         10 * time.Second,
		ReadLimit:            4096,
		MessagesPerSecond:    10,
		MessageBurst:         20,
		MaxConnections:       10_000,
		DrainDelay:           5 * time.Second,
		DrainPeriod:          10 * time.Second,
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
		{"MaxConcurrentReplays", float64(s.MaxConcurrentReplays)},
		{"ReplayTimeout", float64(s.ReplayTimeout)},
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

	if s.RecentEvents < 0 {
		problems = append(problems, errors.New("RecentEvents must not be less than 0"))
	}

	if s.MaxConnections < 0 {
		problems = append(problems, errors.New("MaxConnections must not be less than 0"))
	}

	if s.ReplayLimit >= s.SendQueueSize {
		problems = append(problems, fmt.Errorf(
			"the replay limit (%d) must be smaller than the send queue (%d): a replay goes into the send queue at once",
			s.ReplayLimit, s.SendQueueSize))
	}

	return errors.Join(problems...)
}

type SocketOptions struct {
	// OriginPatterns are the hosts, other than the host of the request, whose pages can open a socket.
	OriginPatterns []string
	// SlowWriteDelay lets a client ask for slow mode with slow=1 in the URL. Leave it 0 outside tests and demos.
	SlowWriteDelay time.Duration
}

type Hub struct {
	history  History
	access   Access
	settings Settings
	metrics  *metrics
	logger   *slog.Logger

	recent      *recentEvents
	replaySlots chan struct{}
	admitted    atomic.Int64

	draining atomic.Bool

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
		recent:      newRecentEvents(settings.RecentEvents, settings.ReplayLimit),
		replaySlots: make(chan struct{}, settings.MaxConcurrentReplays),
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

// TicketHandler answers {"ticket": "..."} when authenticate accepts the request.
func (h *Hub) TicketHandler(store TicketStore, authenticate func(*http.Request) (Auth, bool)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth, ok := authenticate(r)
		if !ok {
			http.Error(w, "sign in first", http.StatusUnauthorized)
			return
		}

		ticket, err := store.Issue(r.Context(), auth)
		if err != nil {
			h.logger.Error("issue ticket", "user", auth.User, "error", err)
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"ticket": ticket})
	})
}

// SocketHandler opens a WebSocket for a request with a valid ticket in its URL, and serves it until it closes.
func (h *Hub) SocketHandler(store TicketStore, options SocketOptions) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if h.Draining() {
			http.Error(w, "this instance is draining", http.StatusServiceUnavailable)
			return
		}

		// the check comes before the redeem, so that a refused client can use its ticket on another instance
		if !h.admit() {
			h.metrics.connectionRefused()
			http.Error(w, "this instance is full", http.StatusServiceUnavailable)
			return
		}
		defer h.admitted.Add(-1)

		query := r.URL.Query()

		auth, err := store.Redeem(r.Context(), query.Get("ticket"))
		if errors.Is(err, ErrTicketInvalid) {
			http.Error(w, "the ticket is not valid", http.StatusUnauthorized)
			return
		}
		if err != nil {
			h.logger.Error("redeem ticket", "error", err)
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}

		// Accept refuses a request whose Origin is not the host or one of the patterns, so another site cannot open a socket for the user
		ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{OriginPatterns: options.OriginPatterns})
		if err != nil {
			return
		}

		client := Client{Auth: auth, Reconnect: query.Get("reconnect") == "1"}
		if options.SlowWriteDelay > 0 && query.Get("slow") == "1" {
			client.WriteDelay = options.SlowWriteDelay
		}

		h.Serve(r.Context(), ws, client)
	})
}

// HealthHandler answers 503 from the start of a drain, so that a load balancer sends no new connection to this instance.
func (h *Hub) HealthHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if h.Draining() {
			http.Error(w, "draining", http.StatusServiceUnavailable)
			return
		}

		_, _ = w.Write([]byte("ok"))
	})
}

// Drain fails the health check, waits Settings.DrainDelay, then closes the connections with 1012 in batches over
// Settings.DrainPeriod. It returns when every connection has closed, or when ctx ends.
func (h *Hub) Drain(ctx context.Context) {
	h.draining.Store(true)
	h.logger.Info("drain started", "connections", h.Len())

	select {
	case <-ctx.Done():
		return
	case <-time.After(h.settings.DrainDelay):
	}

	h.closeAll(ctx, websocket.StatusServiceRestart, "server restart", h.settings.DrainPeriod)
	h.waitClosed(ctx)
	h.logger.Info("drain finished", "connections", h.Len())
}

func (h *Hub) Draining() bool {
	return h.draining.Load()
}

func (h *Hub) Publish(e Event) {
	d, err := newDelivery(e)
	if err != nil {
		h.logger.Error("encode event", "topic", e.Topic, "position", e.Position, "error", err)
		return
	}

	// the memory gets the event before the subscribers do: a subscription that joins between the two then finds it in the replay
	h.recent.add(d)

	h.mu.RLock()
	defer h.mu.RUnlock()

	for c := range h.topics[e.Topic] {
		c.deliver(d)
	}
}

// replay returns errReplayBusy when no History slot is free before the replay timeout.
func (h *Hub) replay(ctx context.Context, topic, after string) ([]delivery, error) {
	recent, err := h.recent.after(topic, after)
	if err == nil {
		h.metrics.replayedFromMemory(len(recent))
		return recent, nil
	}
	if !errors.Is(err, errNotInMemory) {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, h.settings.ReplayTimeout)
	defer cancel()

	select {
	case h.replaySlots <- struct{}{}:
		defer func() { <-h.replaySlots }()
	case <-ctx.Done():
		return nil, errReplayBusy
	}

	events, err := h.history.EventsAfter(ctx, topic, after, h.settings.ReplayLimit)
	if err != nil {
		return nil, err
	}

	h.metrics.replayedFromHistory(len(events))
	return h.deliveries(events), nil
}

func (h *Hub) deliveries(events []Event) []delivery {
	result := make([]delivery, 0, len(events))
	for _, e := range events {
		d, err := newDelivery(e)
		if err != nil {
			h.logger.Error("encode event", "topic", e.Topic, "position", e.Position, "error", err)
			continue
		}
		result = append(result, d)
	}

	return result
}

func (h *Hub) admit() bool {
	for {
		admitted := h.admitted.Load()
		if h.settings.MaxConnections > 0 && admitted >= int64(h.settings.MaxConnections) {
			return false
		}
		if h.admitted.CompareAndSwap(admitted, admitted+1) {
			return true
		}
	}
}

func (h *Hub) Len() int {
	h.mu.RLock()
	defer h.mu.RUnlock()

	return len(h.connections)
}

// closeAll closes the connections in batches over the period, so that the clients do not all reconnect at the same time.
func (h *Hub) closeAll(ctx context.Context, code websocket.StatusCode, reason string, period time.Duration) {
	h.mu.RLock()
	connections := slices.Collect(maps.Keys(h.connections))
	h.mu.RUnlock()

	if len(connections) == 0 {
		return
	}

	const batches = 10
	size := (len(connections) + batches - 1) / batches

	for batch := range slices.Chunk(connections, size) {
		for _, c := range batch {
			c.stop(code, reason)
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(period / batches):
		}
	}
}

func (h *Hub) waitClosed(ctx context.Context) {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for h.Len() > 0 {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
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
