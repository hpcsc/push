package push

import (
	"context"
	"errors"
	"expvar"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/hpcsc/push/internal/recent"
)

var errReplayBusy = errors.New("no free replay slot before the replay timeout")

type Server struct {
	history  History
	access   Access
	settings Settings
	metrics  *metrics
	logger   *slog.Logger

	recentEvents *recent.Events[delivery]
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
		recentEvents: recent.NewEvents[delivery](settings.MaxRecentEvents, settings.MaxReplayEvents),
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
	s.recentEvents.Add(e.Topic, e.Position, d)

	s.mu.RLock()
	defer s.mu.RUnlock()

	for c := range s.topics[e.Topic] {
		c.deliver(d)
	}
}

// replay returns errReplayBusy when no History slot is free before the replay timeout.
func (s *Server) replay(ctx context.Context, topic, after string) ([]delivery, error) {
	held, err := s.recentEvents.After(topic, after)
	if err == nil {
		s.metrics.replayedFromRecentEvents(len(held))
		return held, nil
	}
	if errors.Is(err, recent.ErrGapTooLarge) {
		return nil, ErrReplayUnavailable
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
