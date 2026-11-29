package push

import (
	"errors"
	"fmt"
	"time"
)

type Settings struct {
	Instance          string
	Build             string
	HeartbeatInterval time.Duration
	AuthTTL           time.Duration
	MaxAge            time.Duration
	SendQueueSize     int
	MaxReplayUpdates  int
	// MaxRecentUpdates is the number of published updates, over all topics, that the server keeps for replays. 0 keeps none.
	MaxRecentUpdates     int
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
		MaxReplayUpdates:     200,
		MaxRecentUpdates:     10_000,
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
		{"MaxReplayUpdates", float64(s.MaxReplayUpdates)},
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

	if s.MaxRecentUpdates < 0 {
		problems = append(problems, errors.New("MaxRecentUpdates must not be less than 0"))
	}

	if s.MaxConnections < 0 {
		problems = append(problems, errors.New("MaxConnections must not be less than 0"))
	}

	if s.MaxReplayUpdates >= s.SendQueueSize {
		problems = append(problems, fmt.Errorf(
			"MaxReplayUpdates (%d) must be smaller than SendQueueSize (%d): a replay goes into the send queue at once",
			s.MaxReplayUpdates, s.SendQueueSize))
	}

	return errors.Join(problems...)
}
