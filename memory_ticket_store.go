package push

import (
	"context"
	"crypto/rand"
	"sync"
	"time"
)

type memoryTicket struct {
	auth      Auth
	expiresAt time.Time
}

type MemoryTicketStore struct {
	ttl time.Duration

	mu      sync.Mutex
	tickets map[string]memoryTicket
}

// NewMemoryTicketStore keeps the tickets in the memory of one process. With more than one instance, a
// ticket from one instance does not open a socket on another: use a store that all instances share.
func NewMemoryTicketStore(ttl time.Duration) *MemoryTicketStore {
	return &MemoryTicketStore{ttl: ttl, tickets: make(map[string]memoryTicket)}
}

func (s *MemoryTicketStore) Issue(_ context.Context, auth Auth) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	for id, ticket := range s.tickets {
		if !now.Before(ticket.expiresAt) {
			delete(s.tickets, id)
		}
	}

	id := rand.Text()
	s.tickets[id] = memoryTicket{auth: auth, expiresAt: now.Add(s.ttl)}

	return id, nil
}

func (s *MemoryTicketStore) Redeem(_ context.Context, id string) (Auth, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	ticket, ok := s.tickets[id]
	delete(s.tickets, id)

	if !ok || !time.Now().Before(ticket.expiresAt) {
		return Auth{}, ErrTicketInvalid
	}

	return ticket.auth, nil
}
