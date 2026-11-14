package push

import "time"

type client struct {
	auth       Auth
	reconnect  bool
	writeDelay time.Duration
}
