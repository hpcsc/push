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

func updateMessage(u Update) serverMessage {
	return serverMessage{
		Type:      "update",
		Topic:     u.Topic,
		Position:  u.Position,
		Data:      u.Data,
		createdAt: u.CreatedAt,
	}
}

// frame is an encoded message. One frame of an update goes to every connection on its topic.
type frame struct {
	data      []byte
	createdAt time.Time
}

func encode(msg serverMessage) (frame, error) {
	data, err := json.Marshal(msg)

	return frame{data: data, createdAt: msg.createdAt}, err
}
