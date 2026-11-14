package store_test

import (
	"testing"
	"time"

	"github.com/hpcsc/push/ticket"
	"github.com/hpcsc/push/ticket/store"
)

func TestMemory(t *testing.T) {
	testStore(t, func(_ *testing.T, ttl time.Duration) ticket.Store {
		return store.NewMemory(ttl)
	})
}
