package push_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/hpcsc/push"
	"github.com/stretchr/testify/require"
)

func TestServer(t *testing.T) {
	t.Run("welcome", func(t *testing.T) {
		t.Run("names the build of the server", func(t *testing.T) {
			settings := testSettings()
			settings.Build = "2026.11.29-3f2c1a"
			s := startSocketHandler(t, settings)

			conn, _, err := s.dial(t, "alice-token", nil)
			require.NoError(t, err)

			require.Equal(t, received{Type: "welcome", Build: "2026.11.29-3f2c1a"}, readMessage(t, conn))
		})
	})

	t.Run("subscribe", func(t *testing.T) {
		t.Run("replays the updates after the cursor and then sends live updates", func(t *testing.T) {
			history := memoryHistory{updates: []push.Update{
				cardUpdate("board:red", 1), cardUpdate("board:red", 2), cardUpdate("board:red", 3),
			}}
			h := startServer(t, history, testSettings(), alice())
			conn := h.dial(t)

			h.send(t, conn, `{"type":"subscribe","topic":"board:red","after":"0001"}`)

			subscribed := h.read(t, conn)
			require.Equal(t, "subscribed", subscribed.Type)
			require.Equal(t, 2, *subscribed.Replayed)
			require.Equal(t, position(2), h.read(t, conn).Position)
			require.Equal(t, position(3), h.read(t, conn).Position)

			h.server.Publish(cardUpdate("board:red", 4))
			require.Equal(t, position(4), h.read(t, conn).Position)
		})

		t.Run("refuses a topic that the user cannot read", func(t *testing.T) {
			h := startServer(t, memoryHistory{}, testSettings(), alice())
			conn := h.dial(t)

			h.send(t, conn, `{"type":"subscribe","topic":"board:green","after":"0000"}`)

			refused := h.read(t, conn)
			require.Equal(t, "error", refused.Type)
			require.Equal(t, "board:green", refused.Topic)
			require.Equal(t, "forbidden", refused.Code)
		})

		t.Run("asks for a resync when the history cannot replay the gap", func(t *testing.T) {
			h := startServer(t, memoryHistory{unavailable: true}, testSettings(), alice())
			conn := h.dial(t)

			h.send(t, conn, `{"type":"subscribe","topic":"board:red","after":"0005"}`)

			resync := h.read(t, conn)
			require.Equal(t, "resync", resync.Type)
			require.Equal(t, "board:red", resync.Topic)
		})

		t.Run("refuses a subscription without a cursor", func(t *testing.T) {
			h := startServer(t, memoryHistory{}, testSettings(), alice())
			conn := h.dial(t)

			h.send(t, conn, `{"type":"subscribe","topic":"board:red"}`)

			refused := h.read(t, conn)
			require.Equal(t, "error", refused.Type)
			require.Equal(t, "missing_after", refused.Code)
		})
	})

	t.Run("publish", func(t *testing.T) {
		t.Run("skips an update that the replay sent before", func(t *testing.T) {
			history := memoryHistory{updates: []push.Update{cardUpdate("board:red", 1), cardUpdate("board:red", 2)}}
			h := startServer(t, history, testSettings(), alice())
			conn := h.dial(t)
			h.subscribe(t, conn, "board:red", position(0))
			require.Equal(t, position(1), h.read(t, conn).Position)
			require.Equal(t, position(2), h.read(t, conn).Position)

			h.server.Publish(cardUpdate("board:red", 2))
			h.server.Publish(cardUpdate("board:red", 3))

			require.Equal(t, position(3), h.read(t, conn).Position)
		})

		t.Run("sends no update of a topic without a subscription", func(t *testing.T) {
			h := startServer(t, memoryHistory{}, testSettings(), alice())
			conn := h.dial(t)
			h.subscribe(t, conn, "board:red", position(0))

			h.server.Publish(cardUpdate("board:blue", 1))
			h.server.Publish(cardUpdate("board:red", 2))

			received := h.read(t, conn)
			require.Equal(t, "board:red", received.Topic)
			require.Equal(t, position(2), received.Position)
		})
	})

	t.Run("heartbeat", func(t *testing.T) {
		t.Run("answers a ping with a pong that has the same id", func(t *testing.T) {
			h := startServer(t, memoryHistory{}, testSettings(), alice())
			conn := h.dial(t)

			h.send(t, conn, `{"type":"ping","id":7}`)

			pong := h.read(t, conn)
			require.Equal(t, "pong", pong.Type)
			require.Equal(t, int64(7), pong.ID)
		})

		t.Run("closes a silent connection with 4003", func(t *testing.T) {
			settings := testSettings()
			settings.HeartbeatInterval = 50 * time.Millisecond
			h := startServer(t, memoryHistory{}, settings, alice())
			conn := h.dial(t)

			require.Equal(t, push.CloseHeartbeatMissed, h.readUntilClose(t, conn))
		})
	})

	t.Run("limits", func(t *testing.T) {
		t.Run("closes with 1008 when the client sends more messages than the burst", func(t *testing.T) {
			settings := testSettings()
			settings.MessagesPerSecond = 1
			settings.MessageBurst = 2
			h := startServer(t, memoryHistory{}, settings, alice())
			conn := h.dial(t)

			for id := range 3 {
				h.send(t, conn, `{"type":"ping","id":`+strconv.Itoa(id+1)+`}`)
			}

			require.Equal(t, websocket.StatusPolicyViolation, h.readUntilClose(t, conn))
		})

		t.Run("closes with 1009 when a message is larger than MaxMessageBytes", func(t *testing.T) {
			settings := testSettings()
			settings.MaxMessageBytes = 64
			h := startServer(t, memoryHistory{}, settings, alice())
			conn := h.dial(t)

			h.send(t, conn, `{"type":"ping","id":1,"padding":"`+strings.Repeat("x", 100)+`"}`)

			require.Equal(t, websocket.StatusMessageTooBig, h.readUntilClose(t, conn))
		})
	})

	t.Run("expiry", func(t *testing.T) {
		t.Run("closes with 4001 when the auth expires", func(t *testing.T) {
			auth := alice()
			auth.ExpiresAt = time.Now().Add(100 * time.Millisecond)
			h := startServer(t, memoryHistory{}, testSettings(), auth)
			conn := h.dial(t)

			require.Equal(t, push.CloseAuthExpired, h.readUntilClose(t, conn))
		})

		t.Run("closes with 4001 when AuthTTL ends before the auth", func(t *testing.T) {
			settings := testSettings()
			settings.AuthTTL = 100 * time.Millisecond
			h := startServer(t, memoryHistory{}, settings, alice())
			conn := h.dial(t)

			require.Equal(t, push.CloseAuthExpired, h.readUntilClose(t, conn))
		})

		t.Run("closes with 4000 when the connection reaches the maximum age", func(t *testing.T) {
			settings := testSettings()
			settings.MaxAge = 100 * time.Millisecond
			h := startServer(t, memoryHistory{}, settings, alice())
			conn := h.dial(t)

			require.Equal(t, push.CloseMaxAge, h.readUntilClose(t, conn))
		})
	})

	t.Run("revoke auth", func(t *testing.T) {
		t.Run("closes every connection of the user with 4005", func(t *testing.T) {
			h := startServer(t, memoryHistory{}, testSettings(), alice())
			first := h.dial(t)
			second := h.dial(t)

			h.server.RevokeAuth("alice")

			require.Equal(t, push.CloseAuthRevoked, h.readUntilClose(t, first))
			require.Equal(t, push.CloseAuthRevoked, h.readUntilClose(t, second))
		})

		t.Run("keeps the connections of other users open", func(t *testing.T) {
			s := startSocketHandler(t, testSettings())
			aliceConn, _, err := s.dial(t, "alice-token", nil)
			require.NoError(t, err)
			require.Equal(t, "welcome", readMessage(t, aliceConn).Type)
			bobConn, _, err := s.dial(t, "bob-token", nil)
			require.NoError(t, err)
			require.Equal(t, "welcome", readMessage(t, bobConn).Type)

			s.server.RevokeAuth("alice")
			writeMessage(t, bobConn, `{"type":"ping","id":7}`)

			require.Equal(t, received{Type: "pong", ID: 7}, readMessage(t, bobConn))
		})
	})

	t.Run("backpressure", func(t *testing.T) {
		t.Run("closes with 4002 when the send queue of a slow client is full", func(t *testing.T) {
			settings := testSettings()
			settings.SendQueueSize = 2
			settings.MaxReplayUpdates = 1
			settings.SlowWriteDelay = 200 * time.Millisecond
			h := startServer(t, memoryHistory{}, settings, alice())
			conn := h.dialSlow(t)
			h.subscribe(t, conn, "board:red", position(0))

			for n := range 5 {
				h.server.Publish(cardUpdate("board:red", n+1))
				time.Sleep(publishPause)
			}

			require.Equal(t, push.CloseSendQueueFull, h.readUntilClose(t, conn))
		})

		t.Run("replaces a waiting update of a card with the newer update of that card for a slow client", func(t *testing.T) {
			settings := testSettings()
			settings.SlowWriteDelay = 200 * time.Millisecond
			h := startServer(t, memoryHistory{}, settings, alice())
			conn := h.dialSlow(t)
			h.subscribe(t, conn, "board:red", position(0))

			for n := range 5 {
				h.server.Publish(push.Update{Topic: "board:red", Key: "card-1", Position: position(n + 1), Data: json.RawMessage(`{}`)})
				time.Sleep(publishPause)
			}

			var positions []string
			for !slices.Contains(positions, position(5)) {
				positions = append(positions, h.read(t, conn).Position)
			}
			require.Less(t, len(positions), 5)
		})

		t.Run("keeps every update that has no key for a slow client", func(t *testing.T) {
			settings := testSettings()
			settings.SlowWriteDelay = 200 * time.Millisecond
			h := startServer(t, memoryHistory{}, settings, alice())
			conn := h.dialSlow(t)
			h.subscribe(t, conn, "board:red", position(0))

			for n := range 5 {
				h.server.Publish(push.Update{Topic: "board:red", Position: position(n + 1), Data: json.RawMessage(`{}`)})
			}

			var positions []string
			for !slices.Contains(positions, position(5)) {
				positions = append(positions, h.read(t, conn).Position)
			}
			require.Equal(t, []string{position(1), position(2), position(3), position(4), position(5)}, positions)
		})
	})

	t.Run("settings", func(t *testing.T) {
		t.Run("refuses MaxReplayUpdates that is not smaller than SendQueueSize", func(t *testing.T) {
			settings := testSettings()
			settings.SendQueueSize = 64
			settings.MaxReplayUpdates = 64

			_, err := push.NewServer(memoryHistory{}, topicAccess{}, settings, slog.New(slog.DiscardHandler))

			require.ErrorContains(t, err, "MaxReplayUpdates (64) must be smaller than SendQueueSize (64)")
		})

		t.Run("refuses a heartbeat interval of 0", func(t *testing.T) {
			settings := testSettings()
			settings.HeartbeatInterval = 0

			_, err := push.NewServer(memoryHistory{}, topicAccess{}, settings, slog.New(slog.DiscardHandler))

			require.ErrorContains(t, err, "HeartbeatInterval must be more than 0")
		})

		t.Run("accepts the default settings", func(t *testing.T) {
			_, err := push.NewServer(memoryHistory{}, topicAccess{}, push.DefaultSettings(), slog.New(slog.DiscardHandler))

			require.NoError(t, err)
		})
	})

	t.Run("socket handler", func(t *testing.T) {
		t.Run("opens a connection for a valid token with the push protocol", func(t *testing.T) {
			s := startSocketHandler(t, testSettings())

			conn, _, err := s.dial(t, "alice-token", nil)

			require.NoError(t, err)
			require.Equal(t, push.Protocol, conn.Subprotocol())
			require.Equal(t, "welcome", readMessage(t, conn).Type)
		})

		t.Run("closes with 4004 when authenticate refuses the token", func(t *testing.T) {
			s := startSocketHandler(t, testSettings())
			conn, _, err := s.dial(t, "stolen-token", nil)
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()

			_, _, err = conn.Read(ctx)

			require.Equal(t, push.CloseUnauthenticated, websocket.CloseStatus(err))
		})

		t.Run("refuses a handshake from a page on another site", func(t *testing.T) {
			s := startSocketHandler(t, testSettings())

			_, response, err := s.dial(t, "alice-token", http.Header{"Origin": {"http://other.example"}})

			require.Error(t, err)
			require.Equal(t, http.StatusForbidden, response.StatusCode)
		})

		t.Run("refuses a socket with 503 when the instance is full", func(t *testing.T) {
			settings := testSettings()
			settings.MaxConnections = 1
			s := startSocketHandler(t, settings)
			_, _, err := s.dial(t, "alice-token", nil)
			require.NoError(t, err)

			_, response, err := s.dial(t, "alice-token", nil)

			require.Error(t, err)
			require.Equal(t, http.StatusServiceUnavailable, response.StatusCode)
		})

		t.Run("accepts a handshake from a page on an allowed site", func(t *testing.T) {
			settings := testSettings()
			settings.OriginPatterns = []string{"allowed.example"}
			s := startSocketHandler(t, settings)

			conn, _, err := s.dial(t, "alice-token", http.Header{"Origin": {"http://allowed.example"}})

			require.NoError(t, err)
			require.Equal(t, "welcome", readMessage(t, conn).Type)
		})

		t.Run("answers 500 when authenticate fails for another reason", func(t *testing.T) {
			server := newTestServer(t, testSettings())
			httpServer := httptest.NewServer(server.SocketHandler(func(*http.Request) (push.Auth, error) {
				return push.Auth{}, errors.New("the session database is down")
			}))
			t.Cleanup(httpServer.Close)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()

			_, response, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(httpServer.URL, "http"), nil)

			require.Error(t, err)
			require.Equal(t, http.StatusInternalServerError, response.StatusCode)
		})
	})

	t.Run("drain", func(t *testing.T) {
		t.Run("closes every connection with 1012", func(t *testing.T) {
			h := startServer(t, memoryHistory{}, testSettings(), alice())
			first := h.dial(t)
			second := h.dial(t)

			drained := make(chan struct{})
			go func() {
				h.server.Drain(context.Background())
				close(drained)
			}()

			require.Equal(t, websocket.StatusServiceRestart, h.readUntilClose(t, first))
			require.Equal(t, websocket.StatusServiceRestart, h.readUntilClose(t, second))
			<-drained
			require.Zero(t, h.server.OpenConnections())
		})

		t.Run("fails the health check", func(t *testing.T) {
			server := newTestServer(t, testSettings())
			server.Drain(context.Background())
			recorder := httptest.NewRecorder()

			server.HealthHandler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/healthz", nil))

			require.Equal(t, http.StatusServiceUnavailable, recorder.Code)
		})

		t.Run("refuses a new socket", func(t *testing.T) {
			s := startSocketHandler(t, testSettings())
			s.server.Drain(context.Background())

			_, response, err := s.dial(t, "alice-token", nil)

			require.Error(t, err)
			require.Equal(t, http.StatusServiceUnavailable, response.StatusCode)
		})
	})

	t.Run("health handler", func(t *testing.T) {
		t.Run("answers 200 before a drain", func(t *testing.T) {
			server := newTestServer(t, testSettings())
			recorder := httptest.NewRecorder()

			server.HealthHandler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/healthz", nil))

			require.Equal(t, http.StatusOK, recorder.Code)
		})
	})

	t.Run("replay from recent updates", func(t *testing.T) {
		t.Run("replays published updates with no History call", func(t *testing.T) {
			history := &countingHistory{}
			h := startServer(t, history, testSettings(), alice())
			for n := range 3 {
				h.server.Publish(cardUpdate("board:red", n+1))
			}
			conn := h.dial(t)

			h.send(t, conn, `{"type":"subscribe","topic":"board:red","after":"0001"}`)

			require.Equal(t, 2, *h.read(t, conn).Replayed)
			require.Equal(t, position(2), h.read(t, conn).Position)
			require.Equal(t, position(3), h.read(t, conn).Position)
			require.Zero(t, history.calls.Load())
		})

		t.Run("reads History for a cursor before the first recent update", func(t *testing.T) {
			history := &countingHistory{memoryHistory: memoryHistory{updates: []push.Update{
				cardUpdate("board:red", 1), cardUpdate("board:red", 2), cardUpdate("board:red", 3),
			}}}
			h := startServer(t, history, testSettings(), alice())
			h.server.Publish(cardUpdate("board:red", 2))
			h.server.Publish(cardUpdate("board:red", 3))
			conn := h.dial(t)

			h.send(t, conn, `{"type":"subscribe","topic":"board:red","after":"0000"}`)

			require.Equal(t, 3, *h.read(t, conn).Replayed)
			require.Equal(t, int32(1), history.calls.Load())
		})

		t.Run("asks for a resync with no History call when the recent updates dropped an update after the cursor", func(t *testing.T) {
			settings := testSettings()
			settings.MaxReplayUpdates = 2
			history := &countingHistory{}
			h := startServer(t, history, settings, alice())
			for n := range 3 {
				h.server.Publish(cardUpdate("board:red", n+1))
			}
			conn := h.dial(t)

			h.send(t, conn, `{"type":"subscribe","topic":"board:red","after":"0000"}`)

			require.Equal(t, "resync", h.read(t, conn).Type)
			require.Zero(t, history.calls.Load())
		})

		t.Run("reads History for a topic that the recent updates dropped to stay under MaxRecentUpdates", func(t *testing.T) {
			settings := testSettings()
			settings.MaxRecentUpdates = 2
			history := &countingHistory{memoryHistory: memoryHistory{updates: []push.Update{
				cardUpdate("board:red", 1), cardUpdate("board:red", 2),
			}}}
			h := startServer(t, history, settings, alice())
			h.server.Publish(cardUpdate("board:red", 1))
			h.server.Publish(cardUpdate("board:red", 2))
			h.server.Publish(cardUpdate("board:blue", 3))
			conn := h.dial(t)

			h.send(t, conn, `{"type":"subscribe","topic":"board:red","after":"0001"}`)

			require.Equal(t, 1, *h.read(t, conn).Replayed)
			require.Equal(t, int32(1), history.calls.Load())
		})
	})

	t.Run("replay slots", func(t *testing.T) {
		t.Run("closes with 1013 when no History slot is free before the replay timeout", func(t *testing.T) {
			settings := testSettings()
			settings.MaxConcurrentReplays = 1
			settings.ReplayTimeout = 200 * time.Millisecond
			history := newBlockingHistory(t)
			h := startServer(t, history, settings, alice())
			first := h.dial(t)
			second := h.dial(t)
			h.send(t, first, `{"type":"subscribe","topic":"board:red","after":"0000"}`)
			<-history.started

			h.send(t, second, `{"type":"subscribe","topic":"board:blue","after":"0000"}`)

			require.Equal(t, websocket.StatusTryAgainLater, h.readUntilClose(t, second))
		})
	})
}

// publishPause lets a client at normal speed write each update before the next one, so that only slow mode fills the send queue.
const publishPause = 25 * time.Millisecond

type memoryHistory struct {
	updates     []push.Update
	unavailable bool
}

func (m memoryHistory) UpdatesAfter(_ context.Context, topic string, after string, limit int) ([]push.Update, error) {
	if m.unavailable {
		return nil, push.ErrReplayUnavailable
	}

	var found []push.Update
	for _, e := range m.updates {
		if e.Topic == topic && e.Position > after {
			found = append(found, e)
		}
	}

	if len(found) > limit {
		return nil, push.ErrReplayUnavailable
	}

	return found, nil
}

type countingHistory struct {
	memoryHistory
	calls atomic.Int32
}

func (c *countingHistory) UpdatesAfter(ctx context.Context, topic string, after string, limit int) ([]push.Update, error) {
	c.calls.Add(1)
	return c.memoryHistory.UpdatesAfter(ctx, topic, after, limit)
}

// blockingHistory holds its replay slot until the test ends, also after the replay timeout.
type blockingHistory struct {
	started chan struct{}
	release chan struct{}
}

func newBlockingHistory(t *testing.T) *blockingHistory {
	t.Helper()

	history := &blockingHistory{started: make(chan struct{}, 1), release: make(chan struct{})}
	t.Cleanup(func() { close(history.release) })
	return history
}

func (b *blockingHistory) UpdatesAfter(context.Context, string, string, int) ([]push.Update, error) {
	b.started <- struct{}{}
	<-b.release
	return nil, nil
}

type topicAccess map[string][]string

func (a topicAccess) CanSubscribe(user, topic string) bool {
	return slices.Contains(a[user], topic)
}

type received struct {
	Type     string `json:"type"`
	ID       int64  `json:"id"`
	Topic    string `json:"topic"`
	Position string `json:"position"`
	Replayed *int   `json:"replayed"`
	Code     string `json:"code"`
	Build    string `json:"build"`
}

type serverHarness struct {
	server *push.Server
	url    string
}

func newTestServer(t *testing.T, settings push.Settings) *push.Server {
	t.Helper()

	return newTestServerWithHistory(t, memoryHistory{}, settings)
}

func newTestServerWithHistory(t *testing.T, history push.History, settings push.Settings) *push.Server {
	t.Helper()

	access := topicAccess{"alice": {"board:red", "board:blue"}}
	server, err := push.NewServer(history, access, settings, slog.New(slog.DiscardHandler))
	require.NoError(t, err)

	return server
}

func startServer(t *testing.T, history push.History, settings push.Settings, auth push.Auth) *serverHarness {
	t.Helper()

	server := newTestServerWithHistory(t, history, settings)

	httpServer := httptest.NewServer(server.SocketHandler(func(*http.Request) (push.Auth, error) {
		return auth, nil
	}))
	t.Cleanup(httpServer.Close)

	return &serverHarness{server: server, url: "ws" + strings.TrimPrefix(httpServer.URL, "http")}
}

func (h *serverHarness) dial(t *testing.T) *websocket.Conn {
	t.Helper()

	return h.dialURL(t, h.url)
}

// dialSlow asks for slow mode, so that the server waits Settings.SlowWriteDelay before each message.
func (h *serverHarness) dialSlow(t *testing.T) *websocket.Conn {
	t.Helper()

	return h.dialURL(t, h.url+"?slow=1")
}

func (h *serverHarness) dialURL(t *testing.T, url string) *websocket.Conn {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	conn, _, err := websocket.Dial(ctx, url, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.CloseNow() })

	require.Equal(t, "welcome", h.read(t, conn).Type)
	return conn
}

func (h *serverHarness) subscribe(t *testing.T, conn *websocket.Conn, topic string, after string) {
	t.Helper()

	h.send(t, conn, `{"type":"subscribe","topic":"`+topic+`","after":"`+after+`"}`)
	require.Equal(t, "subscribed", h.read(t, conn).Type)
}

func (h *serverHarness) send(t *testing.T, conn *websocket.Conn, message string) {
	t.Helper()

	writeMessage(t, conn, message)
}

func (h *serverHarness) read(t *testing.T, conn *websocket.Conn) received {
	t.Helper()

	return readMessage(t, conn)
}

func (h *serverHarness) readUntilClose(t *testing.T, conn *websocket.Conn) websocket.StatusCode {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	for {
		if _, _, err := conn.Read(ctx); err != nil {
			require.NoError(t, ctx.Err(), "the server did not close the connection")
			return websocket.CloseStatus(err)
		}
	}
}

type socketHarness struct {
	server *push.Server
	url    string
}

// startSocketHandler accepts the bearer tokens alice-token and bob-token for their users, and refuses every other token.
func startSocketHandler(t *testing.T, settings push.Settings) *socketHarness {
	t.Helper()

	users := map[string]push.Auth{"alice-token": alice(), "bob-token": bob()}
	server := newTestServer(t, settings)
	httpServer := httptest.NewServer(server.SocketHandler(push.Bearer(func(_ context.Context, token string) (push.Auth, error) {
		auth, ok := users[token]
		if !ok {
			return push.Auth{}, push.ErrUnauthenticated
		}
		return auth, nil
	})))
	t.Cleanup(httpServer.Close)

	return &socketHarness{server: server, url: "ws" + strings.TrimPrefix(httpServer.URL, "http")}
}

// dial offers the push protocol and the token, as the browser client does.
func (s *socketHarness) dial(t *testing.T, token string, header http.Header) (*websocket.Conn, *http.Response, error) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	protocols := []string{push.Protocol, "bearer." + base64.RawURLEncoding.EncodeToString([]byte(token))}
	conn, response, err := websocket.Dial(ctx, s.url, &websocket.DialOptions{HTTPHeader: header, Subprotocols: protocols})
	if conn != nil {
		t.Cleanup(func() { _ = conn.CloseNow() })
	}

	return conn, response, err
}

func readMessage(t *testing.T, conn *websocket.Conn) received {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_, data, err := conn.Read(ctx)
	require.NoError(t, err)

	var message received
	require.NoError(t, json.Unmarshal(data, &message))
	return message
}

func writeMessage(t *testing.T, conn *websocket.Conn, message string) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	require.NoError(t, conn.Write(ctx, websocket.MessageText, []byte(message)))
}

func testSettings() push.Settings {
	return push.Settings{
		Instance:             "test",
		HeartbeatInterval:    time.Minute,
		AuthTTL:              time.Hour,
		MaxAge:               time.Hour,
		SendQueueSize:        64,
		MaxReplayUpdates:     50,
		MaxRecentUpdates:     1000,
		MaxConcurrentReplays: 4,
		ReplayTimeout:        time.Second,
		WriteTimeout:         time.Second,
		MaxMessageBytes:      4096,
		MessagesPerSecond:    100,
		MessageBurst:         100,
		MaxConnections:       100,
		DrainDelay:           10 * time.Millisecond,
		DrainPeriod:          20 * time.Millisecond,
	}
}

func alice() push.Auth {
	return push.Auth{User: "alice", ExpiresAt: time.Now().Add(time.Hour)}
}

func bob() push.Auth {
	return push.Auth{User: "bob", ExpiresAt: time.Now().Add(time.Hour)}
}

func cardUpdate(topic string, n int) push.Update {
	return push.Update{
		Topic:    topic,
		Key:      strconv.Itoa(n),
		Position: position(n),
		Data:     json.RawMessage(`{}`),
	}
}

// position pads the number, so that positions sort as text in the order of the numbers.
func position(n int) string {
	return fmt.Sprintf("%04d", n)
}
