package stream

import (
	"testing"
	"time"
)

func TestMemoryEventDedupeStore(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)

	store := NewMemoryEventDedupeStore()
	store.ttl = time.Minute
	store.now = func() time.Time { return now }

	claimed, err := store.ClaimEvent(t.Context(), "run-1", "evt-1")
	if err != nil {
		t.Fatalf("first claim: %v", err)
	}

	if !claimed {
		t.Fatal("expected first claim to succeed")
	}

	claimed, err = store.ClaimEvent(t.Context(), "run-1", "evt-1")
	if err != nil {
		t.Fatalf("duplicate claim: %v", err)
	}

	if claimed {
		t.Fatal("expected duplicate claim within TTL to be rejected")
	}

	claimed, err = store.ClaimEvent(t.Context(), "run-1", "evt-2")
	if err != nil {
		t.Fatalf("distinct event claim: %v", err)
	}

	if !claimed {
		t.Fatal("expected distinct event to succeed")
	}

	now = now.Add(2 * time.Minute)

	claimed, err = store.ClaimEvent(t.Context(), "run-1", "evt-1")
	if err != nil {
		t.Fatalf("post-TTL claim: %v", err)
	}

	if !claimed {
		t.Fatal("expected claim after TTL expiry to succeed")
	}
}
