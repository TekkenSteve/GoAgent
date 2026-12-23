package channel

import (
	"context"
	"errors"
	"testing"
	"time"
)

type fakeFixedWindowCounter struct {
	allow   bool
	err     error
	lastKey string
	lastLim int
	lastWin time.Duration
}

func (f *fakeFixedWindowCounter) AllowFixedWindow(_ context.Context, key string, limit int, window time.Duration) (bool, error) {
	f.lastKey = key
	f.lastLim = limit
	f.lastWin = window

	return f.allow, f.err
}

func TestMemoryRateLimiterEnforcesWindowAndResets(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	limiter := NewMemoryRateLimiter()
	limiter.now = func() time.Time { return now }

	for range 2 {
		ok, err := limiter.Allow(context.Background(), "acct-1:inst-1", 2)
		if err != nil || !ok {
			t.Fatalf("expected allow, got (%v, %v)", ok, err)
		}
	}

	if ok, err := limiter.Allow(context.Background(), "acct-1:inst-1", 2); err != nil || ok {
		t.Fatalf("expected deny on 3rd request, got (%v, %v)", ok, err)
	}

	now = now.Add(61 * time.Second)

	if ok, err := limiter.Allow(context.Background(), "acct-1:inst-1", 2); err != nil || !ok {
		t.Fatalf("expected allow after window expiry, got (%v, %v)", ok, err)
	}
}

func TestValkeyRateLimiterDelegatesAndPropagatesErrors(t *testing.T) {
	t.Parallel()

	counter := &fakeFixedWindowCounter{allow: true}
	limiter := NewValkeyRateLimiter(counter)

	ok, err := limiter.Allow(context.Background(), "acct-1:inst-1", 30)
	if err != nil || !ok {
		t.Fatalf("Allow() = (%v, %v), want (true, nil)", ok, err)
	}

	if counter.lastKey != "agentos:channel:rpm:acct-1:inst-1" || counter.lastLim != 30 || counter.lastWin != time.Minute {
		t.Fatalf("unexpected counter call: %+v", counter)
	}

	sentinel := context.DeadlineExceeded
	counter.allow = false
	counter.err = sentinel

	ok, err = limiter.Allow(context.Background(), "acct-1:inst-1", 30)
	if ok || !errors.Is(err, sentinel) {
		t.Fatalf("Allow() on backend failure = (%v, %v), want (false, sentinel)", ok, err)
	}
}
