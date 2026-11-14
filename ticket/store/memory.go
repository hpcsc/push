package store

import (
	"context"
	"crypto/rand"
	"sync"
	"time"

	"github.com/hpcsc/push"
	"github.com/hpcsc/push/ticket"
)

type memoryTicket struct {
	auth      push.Auth
	expiresAt time.Time
}

type memory struct {
	ttl time.Duration

	mu      sync.Mutex
	tickets map[string]memoryTicket
}

// NewMemory keeps the tickets in the memory of one process. With more than one instance, a ticket from
// one instance does not open a socket on another: use a store that all instances share.
func NewMemory(ttl time.Duration) ticket.Store {
	return &memory{ttl: ttl, tickets: make(map[string]memoryTicket)}
}

func (m *memory) Issue(_ context.Context, auth push.Auth) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now()
	for id, issued := range m.tickets {
		if !now.Before(issued.expiresAt) {
			delete(m.tickets, id)
		}
	}

	id := rand.Text()
	m.tickets[id] = memoryTicket{auth: auth, expiresAt: now.Add(m.ttl)}

	return id, nil
}

func (m *memory) Redeem(_ context.Context, id string) (push.Auth, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	issued, ok := m.tickets[id]
	delete(m.tickets, id)

	if !ok || !time.Now().Before(issued.expiresAt) {
		return push.Auth{}, ticket.ErrInvalid
	}

	return issued.auth, nil
}
