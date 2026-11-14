package push

import (
	"encoding/json"
	"time"
)

type Update struct {
	Topic string
	Key   string
	// Position must sort as text in the order of the updates of its topic: the server and the client compare it as text.
	Position  string
	CreatedAt time.Time
	Data      json.RawMessage
}
