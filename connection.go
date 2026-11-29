package push

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/hpcsc/push/internal/send"
	"golang.org/x/time/rate"
)

const (
	CloseMaxAge          websocket.StatusCode = 4000
	CloseAuthExpired     websocket.StatusCode = 4001
	CloseSendQueueFull   websocket.StatusCode = 4002
	CloseHeartbeatMissed websocket.StatusCode = 4003
	CloseUnauthenticated websocket.StatusCode = 4004
	CloseAuthRevoked     websocket.StatusCode = 4005
)

type connection struct {
	id     string
	server *Server
	ws     *websocket.Conn
	client client
	maxAge time.Duration

	authExpiresAt time.Time
	queue         *send.Queue[frame]
	limiter       *rate.Limiter

	lastSeen atomic.Int64

	ctx     context.Context
	cancel  context.CancelFunc
	endOnce sync.Once

	mu            sync.Mutex
	subscriptions map[string]*subscription
}

func newConnection(ctx context.Context, server *Server, ws *websocket.Conn, client client) *connection {
	ctx, cancel := context.WithCancel(ctx)
	settings := server.settings

	authExpiresAt := time.Now().Add(settings.AuthTTL)
	if !client.auth.ExpiresAt.IsZero() && client.auth.ExpiresAt.Before(authExpiresAt) {
		authExpiresAt = client.auth.ExpiresAt
	}

	c := &connection{
		id:            cryptorand.Text()[:10],
		server:        server,
		ws:            ws,
		client:        client,
		authExpiresAt: authExpiresAt,
		maxAge:        settings.MaxAge - rand.N(settings.MaxAge/5+1),
		queue:         send.NewQueue[frame](settings.SendQueueSize),
		limiter:       rate.NewLimiter(rate.Limit(settings.MessagesPerSecond), settings.MessageBurst),
		ctx:           ctx,
		cancel:        cancel,
		subscriptions: make(map[string]*subscription),
	}
	c.lastSeen.Store(time.Now().UnixNano())

	return c
}

func (c *connection) run() {
	c.send("", serverMessage{
		Type:          "welcome",
		Instance:      c.server.settings.Instance,
		Build:         c.server.settings.Build,
		Connection:    c.id,
		HeartbeatMS:   c.server.settings.HeartbeatInterval.Milliseconds(),
		AuthExpiresAt: &c.authExpiresAt,
	})

	var wg sync.WaitGroup
	wg.Go(c.writeLoop)
	wg.Go(c.watch)

	err := c.readLoop()
	if code := websocket.CloseStatus(err); code != -1 {
		c.end(fmt.Sprintf("client_%d", code), err)
	} else {
		c.end("read_failed", err)
	}

	wg.Wait()
	_ = c.ws.CloseNow()
}

func (c *connection) deliver(d delivery) {
	c.mu.Lock()
	s := c.subscriptions[d.update.Topic]
	c.mu.Unlock()

	if s != nil {
		s.deliver(d)
	}
}

func (c *connection) subscribedTopics() []string {
	c.mu.Lock()
	defer c.mu.Unlock()

	return slices.Collect(maps.Keys(c.subscriptions))
}

func (c *connection) close(code websocket.StatusCode, reason string) {
	c.endOnce.Do(func() {
		c.server.metrics.connectionClosed(fmt.Sprintf("server_%d", code))
		c.server.logger.Info("connection closes", "connection", c.id, "user", c.client.auth.User, "code", int(code), "reason", reason)
		c.cancel()
		// topics.publish calls close with the lock of the topics held, and Close can wait 10 s for the client
		go c.ws.Close(code, reason)
	})
}

func (c *connection) end(cause string, err error) {
	c.endOnce.Do(func() {
		c.server.metrics.connectionClosed(cause)
		c.server.logger.Info("connection ended", "connection", c.id, "user", c.client.auth.User, "cause", cause, "error", err)
		c.cancel()
	})
}

func (c *connection) readLoop() error {
	for {
		// a canceled read context makes the library close with 1008, before the close code from close goes out
		_, data, err := c.ws.Read(context.Background())
		if err != nil {
			return err
		}

		c.lastSeen.Store(time.Now().UnixNano())

		if c.ctx.Err() != nil {
			continue
		}

		if !c.limiter.Allow() {
			c.close(websocket.StatusPolicyViolation, "too many messages")
			continue
		}

		c.handle(data)
	}
}

func (c *connection) handle(data []byte) {
	var msg clientMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		c.send("", serverMessage{Type: "error", Code: "bad_message"})
		return
	}

	switch msg.Type {
	case "ping":
		c.send("", serverMessage{Type: "pong", ID: msg.ID})
	case "subscribe":
		if msg.After == nil {
			c.send("", serverMessage{Type: "error", Topic: msg.Topic, Code: "missing_after"})
			return
		}
		c.subscribe(msg.Topic, *msg.After)
	case "unsubscribe":
		c.unsubscribe(msg.Topic)
		c.send("", serverMessage{Type: "unsubscribed", Topic: msg.Topic})
	default:
		c.send("", serverMessage{Type: "error", Code: "unknown_type"})
	}
}

func (c *connection) subscribe(topic string, after string) {
	if !c.server.access.CanSubscribe(c.client.auth.User, topic) {
		c.send("", serverMessage{Type: "error", Topic: topic, Code: "forbidden"})
		return
	}

	s := newSubscription(after, func(d delivery) error {
		// an update with no key holds a change, so it must never replace another update
		if d.update.Key == "" {
			return c.sendFrame("", d.frame)
		}
		return c.sendFrame(topic+" "+d.update.Key, d.frame)
	})

	c.mu.Lock()
	c.subscriptions[topic] = s
	c.mu.Unlock()

	replayed, err := c.server.topics.subscribe(c.ctx, c, topic, after)
	switch {
	case errors.Is(err, errReplayBusy):
		c.close(websocket.StatusTryAgainLater, "too many replays")
	case errors.Is(err, ErrReplayUnavailable):
		c.deleteSubscription(topic)
		c.server.metrics.resyncSent()
		c.send("", serverMessage{Type: "resync", Topic: topic})
	case err != nil:
		c.server.logger.Error("replay failed", "connection", c.id, "topic", topic, "error", err)
		c.deleteSubscription(topic)
		c.send("", serverMessage{Type: "error", Topic: topic, Code: "replay_failed"})
	default:
		count := len(replayed)
		if c.send("", serverMessage{Type: "subscribed", Topic: topic, Replayed: &count}) != nil {
			return
		}
		s.finishReplay(replayed)
	}
}

func (c *connection) unsubscribe(topic string) {
	c.server.topics.unsubscribe(c, topic)
	c.deleteSubscription(topic)
}

func (c *connection) deleteSubscription(topic string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	delete(c.subscriptions, topic)
}

func (c *connection) send(key string, msg serverMessage) error {
	f, err := encode(msg)
	if err != nil {
		return err
	}

	return c.sendFrame(key, f)
}

func (c *connection) sendFrame(key string, f frame) error {
	replaced, err := c.queue.Push(key, f)
	if replaced {
		c.server.metrics.messageReplaced()
	}

	if err != nil {
		c.close(CloseSendQueueFull, "send queue is full")
		return err
	}

	return nil
}

func (c *connection) writeLoop() {
	for {
		f, err := c.queue.Pop(c.ctx)
		if err != nil {
			return
		}

		if c.client.writeDelay > 0 {
			select {
			case <-c.ctx.Done():
				return
			case <-time.After(c.client.writeDelay):
			}
		}

		if err := c.write(f); err != nil {
			c.end("write_failed", err)
			_ = c.ws.CloseNow()
			return
		}
	}
}

func (c *connection) write(f frame) error {
	ctx, cancel := context.WithTimeout(context.Background(), c.server.settings.WriteTimeout)
	defer cancel()

	if err := c.ws.Write(ctx, websocket.MessageText, f.data); err != nil {
		return err
	}

	c.server.metrics.messageSent(f.createdAt)
	return nil
}

func (c *connection) watch() {
	interval := c.server.settings.HeartbeatInterval

	heartbeat := time.NewTicker(interval)
	defer heartbeat.Stop()

	authExpiry := time.NewTimer(time.Until(c.authExpiresAt))
	defer authExpiry.Stop()

	maxAgeReached := time.NewTimer(c.maxAge)
	defer maxAgeReached.Stop()

	for {
		select {
		case <-c.ctx.Done():
			return
		case <-heartbeat.C:
			if time.Since(time.Unix(0, c.lastSeen.Load())) > 2*interval {
				c.close(CloseHeartbeatMissed, "no ping from the client")
			}
		case <-authExpiry.C:
			c.close(CloseAuthExpired, "auth expired")
		case <-maxAgeReached.C:
			c.close(CloseMaxAge, "connection reached its maximum age")
		}
	}
}
