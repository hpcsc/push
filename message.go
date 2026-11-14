package push

import (
	"encoding/json"
	"time"
)

type clientMessage struct {
	Type  string  `json:"type"`
	ID    int64   `json:"id"`
	Topic string  `json:"topic"`
	After *string `json:"after"`
}

type serverMessage struct {
	Type          string          `json:"type"`
	ID            int64           `json:"id,omitempty"`
	Topic         string          `json:"topic,omitempty"`
	Position      string          `json:"position,omitempty"`
	Data          json.RawMessage `json:"data,omitempty"`
	Replayed      *int            `json:"replayed,omitempty"`
	Code          string          `json:"code,omitempty"`
	Instance      string          `json:"instance,omitempty"`
	Connection    string          `json:"connection,omitempty"`
	HeartbeatMS   int64           `json:"heartbeat_ms,omitempty"`
	AuthExpiresAt *time.Time      `json:"auth_expires_at,omitempty"`

	createdAt time.Time
}

func eventMessage(e Event) serverMessage {
	return serverMessage{
		Type:      "event",
		Topic:     e.Topic,
		Position:  e.Position,
		Data:      e.Data,
		createdAt: e.CreatedAt,
	}
}

// frame is an encoded message. One frame of an event goes to every connection on its topic.
type frame struct {
	data      []byte
	createdAt time.Time
}

func encode(msg serverMessage) (frame, error) {
	data, err := json.Marshal(msg)

	return frame{data: data, createdAt: msg.createdAt}, err
}

type delivery struct {
	event Event
	frame frame
}

func newDelivery(e Event) (delivery, error) {
	f, err := encode(eventMessage(e))

	return delivery{event: e, frame: f}, err
}
