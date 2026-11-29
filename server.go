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
)

type Server struct {
	topics   *topics
	access   Access
	settings Settings
	metrics  *metrics
	logger   *slog.Logger

	admitted atomic.Int64
	draining atomic.Bool

	mu          sync.RWMutex
	connections map[*connection]struct{}
}

func NewServer(history History, access Access, settings Settings, logger *slog.Logger) (*Server, error) {
	if err := settings.check(); err != nil {
		return nil, err
	}

	m := newMetrics()
	s := &Server{
		topics:      newTopics(history, settings, m, logger),
		access:      access,
		settings:    settings,
		metrics:     m,
		logger:      logger,
		connections: make(map[*connection]struct{}),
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

	c := newConnection(ctx, s, ws, client)
	s.add(c)
	defer s.remove(c)

	s.metrics.connectionOpened(client.reconnect)
	s.logger.Info("connection opened", "connection", c.id, "user", client.auth.User, "reconnect", client.reconnect)

	c.run()
}

// SocketHandler opens a WebSocket for a request that authenticate accepts, and serves it until it closes.
func (s *Server) SocketHandler(authenticate AuthenticateFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.Draining() {
			http.Error(w, "this instance is draining", http.StatusServiceUnavailable)
			return
		}

		if !s.admit() {
			s.metrics.connectionRefused()
			http.Error(w, "this instance is full", http.StatusServiceUnavailable)
			return
		}
		defer s.admitted.Add(-1)

		auth, err := authenticate(r)
		unauthenticated := errors.Is(err, ErrUnauthenticated)
		if err != nil && !unauthenticated {
			s.logger.Error("authenticate socket request", "error", err)
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}

		// Accept refuses a request whose Origin is not the host or one of the patterns, so another site cannot open a socket for the user
		ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{
			OriginPatterns: s.settings.OriginPatterns,
			Subprotocols:   []string{Protocol},
		})
		if err != nil {
			return
		}

		// a page cannot read the status of a refused handshake, so the refusal is a close code
		if unauthenticated {
			s.metrics.connectionUnauthenticated()
			_ = ws.Close(CloseUnauthenticated, "sign in first")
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

func (s *Server) Publish(u Update) {
	s.topics.publish(u)
}

// RevokeAuth closes the connections of the user on this instance with CloseAuthRevoked. Every instance must get the call.
func (s *Server) RevokeAuth(user string) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	for c := range s.connections {
		if c.client.auth.User == user {
			c.close(CloseAuthRevoked, "auth revoked")
		}
	}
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
	s.topics.unsubscribeAll(c)

	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.connections, c)
}
