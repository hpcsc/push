// Command server runs a push server with in-memory counter topics, for the end-to-end tests of the browser client.
// It prints "listening on <url>" when it accepts connections.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/hpcsc/push"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	settings := push.DefaultSettings()
	settings.Instance = "e2e"
	flag.StringVar(&settings.Build, "build", "", "the build in the welcome message")
	flag.DurationVar(&settings.HeartbeatInterval, "heartbeat", time.Second, "the interval of the client pings")
	flag.DurationVar(&settings.MaxAge, "max-age", time.Hour, "the age at which the server closes a connection")
	flag.IntVar(&settings.MaxReplayUpdates, "max-replay-updates", 50, "the largest replay")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	counters := newCounters()
	server, err := push.NewServer(counters, access{}, settings, logger)
	if err != nil {
		return err
	}
	counters.publish = server.Publish

	mux := http.NewServeMux()
	mux.Handle("GET /ws", server.SocketHandler(push.Bearer(verify)))
	mux.Handle("GET /cookie/ws", server.SocketHandler(push.Cookie("session", verify)))
	mux.HandleFunc("GET /topics/{topic}", counters.showSnapshot)
	mux.HandleFunc("POST /topics/{topic}/updates", counters.addUpdates)
	mux.HandleFunc("POST /users/{user}/revoke", func(w http.ResponseWriter, r *http.Request) {
		server.RevokeAuth(r.PathValue("user"))
		w.WriteHeader(http.StatusNoContent)
	})

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	fmt.Printf("listening on http://%s\n", listener.Addr())

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	httpServer := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		_ = httpServer.Close()
	}()

	if err := httpServer.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// verify takes the token or the session as the name of the user, so that a test can sign in as anyone. It refuses
// the credential "revoked".
func verify(_ context.Context, credential string) (push.Auth, error) {
	if credential == "revoked" {
		return push.Auth{}, push.ErrUnauthenticated
	}

	return push.Auth{User: credential}, nil
}

type access struct{}

func (access) CanSubscribe(_, topic string) bool {
	return !strings.HasPrefix(topic, "secret:")
}

// counters holds one counter for each topic. Each update adds 1 to the counter of its topic, and its data is the new count.
type counters struct {
	publish func(push.Update)

	mu       sync.Mutex
	position int
	counts   map[string]int
	updates  map[string][]push.Update
}

func newCounters() *counters {
	return &counters{counts: make(map[string]int), updates: make(map[string][]push.Update)}
}

func (c *counters) UpdatesAfter(_ context.Context, topic, after string, limit int) ([]push.Update, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	var found []push.Update
	for _, u := range c.updates[topic] {
		if u.Position > after {
			found = append(found, u)
		}
	}

	if len(found) > limit {
		return nil, push.ErrReplayUnavailable
	}

	return found, nil
}

func (c *counters) showSnapshot(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("topic")

	c.mu.Lock()
	snapshot := map[string]any{"position": positionText(c.position), "count": c.counts[topic]}
	c.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(snapshot)
}

func (c *counters) addUpdates(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("topic")
	count, err := strconv.Atoi(r.URL.Query().Get("count"))
	if err != nil || count < 1 {
		http.Error(w, "count must be a number of 1 or more", http.StatusBadRequest)
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	// the lock stays held during Publish, so that the updates of a topic reach the server in position order
	for range count {
		c.position++
		c.counts[topic]++

		data, err := json.Marshal(map[string]int{"count": c.counts[topic]})
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		u := push.Update{Topic: topic, Position: positionText(c.position), CreatedAt: time.Now(), Data: data}
		c.updates[topic] = append(c.updates[topic], u)
		c.publish(u)
	}

	w.WriteHeader(http.StatusNoContent)
}

func positionText(position int) string {
	return fmt.Sprintf("%020d", position)
}
