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
	"golang.org/x/time/rate"
)

const (
	CloseTooOld          websocket.StatusCode = 4000
	CloseAuthExpired     websocket.StatusCode = 4001
	CloseSendQueueFull   websocket.StatusCode = 4002
	CloseHeartbeatMissed websocket.StatusCode = 4003
)

type connection struct {
	id     string
	hub    *Hub
	ws     *websocket.Conn
	client Client
	maxAge time.Duration

	authExpiresAt time.Time
	queue         *SendQueue[frame]
	limiter       *rate.Limiter

	lastSeen atomic.Int64

	ctx      context.Context
	cancel   context.CancelFunc
	stopOnce sync.Once

	mu            sync.Mutex
	subscriptions map[string]*subscription
}

func newConnection(ctx context.Context, hub *Hub, ws *websocket.Conn, client Client, authExpiresAt time.Time) *connection {
	ctx, cancel := context.WithCancel(ctx)
	settings := hub.settings

	c := &connection{
		id:            cryptorand.Text()[:10],
		hub:           hub,
		ws:            ws,
		client:        client,
		authExpiresAt: authExpiresAt,
		maxAge:        settings.MaxAge - rand.N(settings.MaxAge/5+1),
		queue:         NewSendQueue[frame](settings.SendQueueSize),
		limiter:       rate.NewLimiter(rate.Limit(settings.MessagesPerSecond), settings.MessageBurst),
		ctx:           ctx,
		cancel:        cancel,
		subscriptions: make(map[string]*subscription),
	}
	c.lastSeen.Store(time.Now().UnixNano())

	return c
}

func (c *connection) run() {
	c.send("", outbound{
		Type:          "welcome",
		Instance:      c.hub.settings.Instance,
		Connection:    c.id,
		HeartbeatMS:   c.hub.settings.HeartbeatInterval.Milliseconds(),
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
	s := c.subscriptions[d.event.Topic]
	c.mu.Unlock()

	if s != nil {
		s.deliver(d)
	}
}

func (c *connection) topics() []string {
	c.mu.Lock()
	defer c.mu.Unlock()

	return slices.Collect(maps.Keys(c.subscriptions))
}

func (c *connection) stop(code websocket.StatusCode, reason string) {
	c.stopOnce.Do(func() {
		c.hub.metrics.connectionClosed(fmt.Sprintf("server_%d", code))
		c.hub.logger.Info("connection closes", "connection", c.id, "user", c.client.Auth.User, "code", int(code), "reason", reason)
		c.cancel()
		// Publish calls stop with the hub lock held, and Close can wait 10 s for the client
		go c.ws.Close(code, reason)
	})
}

func (c *connection) end(cause string, err error) {
	c.stopOnce.Do(func() {
		c.hub.metrics.connectionClosed(cause)
		c.hub.logger.Info("connection ended", "connection", c.id, "user", c.client.Auth.User, "cause", cause, "error", err)
		c.cancel()
	})
}

func (c *connection) readLoop() error {
	for {
		// a canceled read context makes the library close with 1008, before the close code from stop goes out
		_, data, err := c.ws.Read(context.Background())
		if err != nil {
			return err
		}

		c.lastSeen.Store(time.Now().UnixNano())

		if c.ctx.Err() != nil {
			continue
		}

		if !c.limiter.Allow() {
			c.stop(websocket.StatusPolicyViolation, "too many messages")
			continue
		}

		c.handle(data)
	}
}

func (c *connection) handle(data []byte) {
	var msg inbound
	if err := json.Unmarshal(data, &msg); err != nil {
		c.send("", outbound{Type: "error", Code: "bad_message"})
		return
	}

	switch msg.Type {
	case "ping":
		c.send("", outbound{Type: "pong", ID: msg.ID})
	case "subscribe":
		if msg.After == nil {
			c.send("", outbound{Type: "error", Topic: msg.Topic, Code: "missing_after"})
			return
		}
		c.subscribe(msg.Topic, *msg.After)
	case "unsubscribe":
		c.unsubscribe(msg.Topic)
		c.send("", outbound{Type: "unsubscribed", Topic: msg.Topic})
	default:
		c.send("", outbound{Type: "error", Code: "unknown_type"})
	}
}

func (c *connection) subscribe(topic string, after string) {
	if !c.hub.access.CanSubscribe(c.client.Auth.User, topic) {
		c.send("", outbound{Type: "error", Topic: topic, Code: "forbidden"})
		return
	}

	s := newSubscription(after, func(d delivery) error {
		return c.sendFrame(topic+" "+d.event.Key, d.frame)
	})

	c.mu.Lock()
	c.subscriptions[topic] = s
	c.mu.Unlock()
	c.hub.join(topic, c)

	ctx, cancel := context.WithTimeout(c.ctx, 5*time.Second)
	defer cancel()

	events, err := c.hub.history.EventsAfter(ctx, topic, after, c.hub.settings.ReplayLimit)
	switch {
	case errors.Is(err, ErrReplayUnavailable):
		c.unsubscribe(topic)
		c.hub.metrics.resyncSent()
		c.send("", outbound{Type: "resync", Topic: topic})
	case err != nil:
		c.hub.logger.Error("replay failed", "connection", c.id, "topic", topic, "error", err)
		c.unsubscribe(topic)
		c.send("", outbound{Type: "error", Topic: topic, Code: "replay_failed"})
	default:
		replayed := len(events)
		if c.send("", outbound{Type: "subscribed", Topic: topic, Replayed: &replayed}) != nil {
			return
		}
		c.hub.metrics.eventsReplayed(replayed)
		s.finishReplay(c.deliveries(events))
	}
}

func (c *connection) unsubscribe(topic string) {
	c.hub.leave(topic, c)

	c.mu.Lock()
	delete(c.subscriptions, topic)
	c.mu.Unlock()
}

func (c *connection) send(key string, msg outbound) error {
	f, err := encode(msg)
	if err != nil {
		return err
	}

	return c.sendFrame(key, f)
}

func (c *connection) sendFrame(key string, f frame) error {
	replaced, err := c.queue.Push(key, f)
	if replaced {
		c.hub.metrics.messageReplaced()
	}

	if err != nil {
		c.stop(CloseSendQueueFull, "send queue is full")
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

		if c.client.WriteDelay > 0 {
			select {
			case <-c.ctx.Done():
				return
			case <-time.After(c.client.WriteDelay):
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
	ctx, cancel := context.WithTimeout(context.Background(), c.hub.settings.WriteTimeout)
	defer cancel()

	if err := c.ws.Write(ctx, websocket.MessageText, f.data); err != nil {
		return err
	}

	c.hub.metrics.messageSent(f.createdAt)
	return nil
}

func (c *connection) deliveries(events []Event) []delivery {
	result := make([]delivery, 0, len(events))
	for _, e := range events {
		d, err := newDelivery(e)
		if err != nil {
			c.hub.logger.Error("encode event", "topic", e.Topic, "position", e.Position, "error", err)
			continue
		}
		result = append(result, d)
	}

	return result
}

func (c *connection) watch() {
	interval := c.hub.settings.HeartbeatInterval

	heartbeat := time.NewTicker(interval)
	defer heartbeat.Stop()

	authExpiry := time.NewTimer(time.Until(c.authExpiresAt))
	defer authExpiry.Stop()

	tooOld := time.NewTimer(c.maxAge)
	defer tooOld.Stop()

	for {
		select {
		case <-c.ctx.Done():
			return
		case <-heartbeat.C:
			if time.Since(time.Unix(0, c.lastSeen.Load())) > 2*interval {
				c.stop(CloseHeartbeatMissed, "no ping from the client")
			}
		case <-authExpiry.C:
			c.stop(CloseAuthExpired, "auth expired")
		case <-tooOld.C:
			c.stop(CloseTooOld, "connection is too old")
		}
	}
}
