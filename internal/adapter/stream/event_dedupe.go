package stream

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/TekkenSteve/GoAgent/internal/pkg/redis"
)

const (
	// DefaultEventStoreTTL is the TTL for event dedupe keys.
	DefaultEventStoreTTL = 2 * time.Hour
)

// EventDedupeStore stores event idempotency keys for external AgentOS event ingest.
type EventDedupeStore struct {
	rdb *redis.Redis
}

// NewEventDedupeStore creates a Redis-backed dedupe store.
func NewEventDedupeStore(rdb *redis.Redis) *EventDedupeStore {
	return &EventDedupeStore{rdb: rdb}
}

// ClaimEvent returns true when the event ID has not been seen for the run.
func (s *EventDedupeStore) ClaimEvent(ctx context.Context, runID, eventID string) (bool, error) {
	key := fmt.Sprintf("agent:event_dedupe:%s:%s", runID, eventID)

	claimed, err := s.rdb.SetNX(ctx, key, "1", DefaultEventStoreTTL)
	if err != nil {
		return false, fmt.Errorf("event_dedupe: claim: %w", err)
	}

	return claimed, nil
}

// MemoryEventDedupeStore stores event idempotency keys in memory for
// single-process deployments without Redis.
type MemoryEventDedupeStore struct {
	mu      sync.Mutex
	ttl     time.Duration
	now     func() time.Time
	entries map[string]time.Time
}

// NewMemoryEventDedupeStore creates an in-process event dedupe store with DefaultEventStoreTTL.
func NewMemoryEventDedupeStore() *MemoryEventDedupeStore {
	return &MemoryEventDedupeStore{
		ttl:     DefaultEventStoreTTL,
		now:     time.Now,
		entries: make(map[string]time.Time),
	}
}

// ClaimEvent returns true when the event ID has not been seen for the run within the TTL.
func (s *MemoryEventDedupeStore) ClaimEvent(_ context.Context, runID, eventID string) (bool, error) {
	key := fmt.Sprintf("agent:event_dedupe:%s:%s", runID, eventID)
	now := s.now()

	s.mu.Lock()
	defer s.mu.Unlock()

	for k, exp := range s.entries {
		if !now.Before(exp) {
			delete(s.entries, k)
		}
	}

	if exp, ok := s.entries[key]; ok && now.Before(exp) {
		return false, nil
	}

	s.entries[key] = now.Add(s.ttl)

	return true, nil
}
