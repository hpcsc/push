package push

import (
	"context"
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

var ErrUnauthenticated = errors.New("the request has no valid credentials")

// Auth is the user of a connection, and the end of the auth that opened it. A zero ExpiresAt means
// that only Settings.AuthTTL limits the auth.
type Auth struct {
	User      string
	ExpiresAt time.Time
}

type client struct {
	auth       Auth
	reconnect  bool
	writeDelay time.Duration
}

type Settings struct {
	Instance          string
	HeartbeatInterval time.Duration
	AuthTTL           time.Duration
	MaxAge            time.Duration
	SendQueueSize     int
	MaxReplayEvents   int
	// MaxRecentEvents is the number of published events, over all topics, that the server keeps for replays. 0 keeps none.
	MaxRecentEvents      int
	MaxConcurrentReplays int
	ReplayTimeout        time.Duration
	WriteTimeout         time.Duration
	MaxMessageBytes      int64
	MessagesPerSecond    float64
	MessageBurst         int
	// MaxConnections is the most sockets that SocketHandler keeps open at the same time. 0 turns the limit off.
	MaxConnections int
	// DrainDelay is the wait between the failed health check and the first close, so that the load balancer stops new connections first.
	DrainDelay  time.Duration
	DrainPeriod time.Duration
	// OriginPatterns are the hosts, other than the host of the request, whose pages can open a socket.
	OriginPatterns []string
	// SlowWriteDelay lets a client ask for slow mode with slow=1 in the URL. Leave it 0 outside tests and demos.
	SlowWriteDelay time.Duration
}

func DefaultSettings() Settings {
	return Settings{
		HeartbeatInterval:    25 * time.Second,
		AuthTTL:              15 * time.Minute,
		MaxAge:               30 * time.Minute,
		SendQueueSize:        256,
		MaxReplayEvents:      200,
		MaxRecentEvents:      10_000,
		MaxConcurrentReplays: 8,
		ReplayTimeout:        5 * time.Second,
		WriteTimeout:         10 * time.Second,
		MaxMessageBytes:      4096,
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
		{"MaxReplayEvents", float64(s.MaxReplayEvents)},
		{"MaxConcurrentReplays", float64(s.MaxConcurrentReplays)},
		{"ReplayTimeout", float64(s.ReplayTimeout)},
		{"WriteTimeout", float64(s.WriteTimeout)},
		{"MaxMessageBytes", float64(s.MaxMessageBytes)},
		{"MessagesPerSecond", s.MessagesPerSecond},
		{"MessageBurst", float64(s.MessageBurst)},
	}

	var problems []error
	for _, setting := range positive {
		if setting.value <= 0 {
			problems = append(problems, fmt.Errorf("%s must be more than 0", setting.name))
		}
	}

	if s.MaxRecentEvents < 0 {
		problems = append(problems, errors.New("MaxRecentEvents must not be less than 0"))
	}

	if s.MaxConnections < 0 {
		problems = append(problems, errors.New("MaxConnections must not be less than 0"))
	}

	if s.MaxReplayEvents >= s.SendQueueSize {
		problems = append(problems, fmt.Errorf(
			"MaxReplayEvents (%d) must be smaller than SendQueueSize (%d): a replay goes into the send queue at once",
			s.MaxReplayEvents, s.SendQueueSize))
	}

	return errors.Join(problems...)
}

type Server struct {
	history  History
	access   Access
	settings Settings
	metrics  *metrics
	logger   *slog.Logger

	recentEvents *recentEvents
	replaySlots  chan struct{}
	admitted     atomic.Int64

	draining atomic.Bool

	mu          sync.RWMutex
	connections map[*connection]struct{}
	topics      map[string]map[*connection]struct{}
}

func NewServer(history History, access Access, settings Settings, logger *slog.Logger) (*Server, error) {
	if err := settings.check(); err != nil {
		return nil, err
	}

	s := &Server{
		history:      history,
		access:       access,
		settings:     settings,
		metrics:      newMetrics(),
		logger:       logger,
		recentEvents: newRecentEvents(settings.MaxRecentEvents, settings.MaxReplayEvents),
		replaySlots:  make(chan struct{}, settings.MaxConcurrentReplays),
		connections:  make(map[*connection]struct{}),
		topics:       make(map[string]map[*connection]struct{}),
	}

	s.metrics.track("connections_open", func() any { return s.OpenConnections() })
	s.metrics.track("send_queue_longest", func() any { return s.longestSendQueue() })

	return s, nil
}

func (s *Server) Metrics() expvar.Var {
	return s.metrics
}

func (s *Server) serve(ctx context.Context, ws *websocket.Conn, client client) {
	ws.SetReadLimit(s.settings.MaxMessageBytes)

	authExpiresAt := time.Now().Add(s.settings.AuthTTL)
	if !client.auth.ExpiresAt.IsZero() && client.auth.ExpiresAt.Before(authExpiresAt) {
		authExpiresAt = client.auth.ExpiresAt
	}

	c := newConnection(ctx, s, ws, client, authExpiresAt)
	s.add(c)
	defer s.remove(c)

	s.metrics.connectionOpened(client.reconnect)
	s.logger.Info("connection opened", "connection", c.id, "user", client.auth.User, "reconnect", client.reconnect)

	c.run()
}

// SocketHandler opens a WebSocket for a request that authenticate accepts, and serves it until it closes.
// authenticate returns ErrUnauthenticated for a request without valid credentials.
func (s *Server) SocketHandler(authenticate func(*http.Request) (Auth, error)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.Draining() {
			http.Error(w, "this instance is draining", http.StatusServiceUnavailable)
			return
		}

		// the check comes before authenticate, so that a refused client keeps a one-time credential, such as a ticket, for another instance
		if !s.admit() {
			s.metrics.connectionRefused()
			http.Error(w, "this instance is full", http.StatusServiceUnavailable)
			return
		}
		defer s.admitted.Add(-1)

		auth, err := authenticate(r)
		if errors.Is(err, ErrUnauthenticated) {
			http.Error(w, "sign in first", http.StatusUnauthorized)
			return
		}
		if err != nil {
			s.logger.Error("authenticate socket request", "error", err)
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}

		// Accept refuses a request whose Origin is not the host or one of the patterns, so another site cannot open a socket for the user
		ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{OriginPatterns: s.settings.OriginPatterns})
		if err != nil {
			return
		}

		query := r.URL.Query()
		var writeDelay time.Duration
		if s.settings.SlowWriteDelay > 0 && query.Get("slow") == "1" {
			writeDelay = s.settings.SlowWriteDelay
		}

		s.serve(r.Context(), ws, client{auth: auth, reconnect: query.Get("reconnect") == "1", writeDelay: writeDelay})
	})
}

// HealthHandler answers 503 from the start of a drain, so that a load balancer sends no new connection to this instance.
func (s *Server) HealthHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if s.Draining() {
			http.Error(w, "draining", http.StatusServiceUnavailable)
			return
		}

		_, _ = w.Write([]byte("ok"))
	})
}

// Drain fails the health check, waits Settings.DrainDelay, then closes the connections with 1012 in batches over
// Settings.DrainPeriod. It returns when every connection has closed, or when ctx ends.
func (s *Server) Drain(ctx context.Context) {
	s.draining.Store(true)
	s.logger.Info("drain started", "connections", s.OpenConnections())

	select {
	case <-ctx.Done():
		return
	case <-time.After(s.settings.DrainDelay):
	}

	s.closeAll(ctx, websocket.StatusServiceRestart, "server restart", s.settings.DrainPeriod)
	s.waitClosed(ctx)
	s.logger.Info("drain finished", "connections", s.OpenConnections())
}

func (s *Server) Draining() bool {
	return s.draining.Load()
}

func (s *Server) Publish(e Event) {
	d, err := newDelivery(e)
	if err != nil {
		s.logger.Error("encode event", "topic", e.Topic, "position", e.Position, "error", err)
		return
	}

	// the recent events get the event before the subscribers do: a subscription that joins between the two then finds it in the replay
	s.recentEvents.add(d)

	s.mu.RLock()
	defer s.mu.RUnlock()

	for c := range s.topics[e.Topic] {
		c.deliver(d)
	}
}

// replay returns errReplayBusy when no History slot is free before the replay timeout.
func (s *Server) replay(ctx context.Context, topic, after string) ([]delivery, error) {
	recent, err := s.recentEvents.after(topic, after)
	if err == nil {
		s.metrics.replayedFromRecentEvents(len(recent))
		return recent, nil
	}
	if !errors.Is(err, errNotInRecentEvents) {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, s.settings.ReplayTimeout)
	defer cancel()

	select {
	case s.replaySlots <- struct{}{}:
		defer func() { <-s.replaySlots }()
	case <-ctx.Done():
		return nil, errReplayBusy
	}

	events, err := s.history.EventsAfter(ctx, topic, after, s.settings.MaxReplayEvents)
	if err != nil {
		return nil, err
	}

	s.metrics.replayedFromHistory(len(events))
	return s.deliveries(events), nil
}

func (s *Server) deliveries(events []Event) []delivery {
	result := make([]delivery, 0, len(events))
	for _, e := range events {
		d, err := newDelivery(e)
		if err != nil {
			s.logger.Error("encode event", "topic", e.Topic, "position", e.Position, "error", err)
			continue
		}
		result = append(result, d)
	}

	return result
}

func (s *Server) admit() bool {
	for {
		admitted := s.admitted.Load()
		if s.settings.MaxConnections > 0 && admitted >= int64(s.settings.MaxConnections) {
			return false
		}
		if s.admitted.CompareAndSwap(admitted, admitted+1) {
			return true
		}
	}
}

func (s *Server) OpenConnections() int {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return len(s.connections)
}

// closeAll closes the connections in batches over the period, so that the clients do not all reconnect at the same time.
func (s *Server) closeAll(ctx context.Context, code websocket.StatusCode, reason string, period time.Duration) {
	s.mu.RLock()
	connections := slices.Collect(maps.Keys(s.connections))
	s.mu.RUnlock()

	if len(connections) == 0 {
		return
	}

	const batches = 10
	size := (len(connections) + batches - 1) / batches

	for batch := range slices.Chunk(connections, size) {
		for _, c := range batch {
			c.close(code, reason)
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(period / batches):
		}
	}
}

func (s *Server) waitClosed(ctx context.Context) {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for s.OpenConnections() > 0 {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *Server) longestSendQueue() int {
	s.mu.RLock()
	defer s.mu.RUnlock()

	longest := 0
	for c := range s.connections {
		longest = max(longest, c.queue.Len())
	}

	return longest
}

func (s *Server) add(c *connection) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.connections[c] = struct{}{}
}

func (s *Server) remove(c *connection) {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.connections, c)
	for _, topic := range c.topics() {
		s.leaveLocked(topic, c)
	}
}

func (s *Server) join(topic string, c *connection) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.topics[topic] == nil {
		s.topics[topic] = make(map[*connection]struct{})
	}
	s.topics[topic][c] = struct{}{}
}

func (s *Server) leave(topic string, c *connection) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.leaveLocked(topic, c)
}

// caller must hold s.mu
func (s *Server) leaveLocked(topic string, c *connection) {
	delete(s.topics[topic], c)
	if len(s.topics[topic]) == 0 {
		delete(s.topics, topic)
	}
}
