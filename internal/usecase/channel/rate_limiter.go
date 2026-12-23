package channel

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"
)

const (
	_rateLimitWindow    = time.Minute
	_rateLimitKeyPrefix = "agentos:channel:rpm:"
)

// FixedWindowCounter is the narrow distributed counter port satisfied by
// internal/pkg/redis.Redis (compatible with Valkey and Redis).
type FixedWindowCounter interface {
	AllowFixedWindow(ctx context.Context, key string, limit int, window time.Duration) (bool, error)
}

// MemoryRateLimiter is a single-process sliding-window RPM limiter used when no
// shared Valkey/Redis store is configured.
type MemoryRateLimiter struct {
	mu      sync.Mutex
	now     func() time.Time
	buckets map[string][]time.Time
}

// NewMemoryRateLimiter constructs an in-process RPM rate limiter.
func NewMemoryRateLimiter() *MemoryRateLimiter {
	return &MemoryRateLimiter{
		now:     func() time.Time { return time.Now().UTC() },
		buckets: make(map[string][]time.Time),
	}
}

// Allow reports whether key is within limitRPM over the trailing minute.
func (l *MemoryRateLimiter) Allow(_ context.Context, key string, limitRPM int) (bool, error) {
	if limitRPM <= 0 {
		return true, nil
	}

	now := l.now()
	cutoff := now.Add(-_rateLimitWindow)

	l.mu.Lock()
	defer l.mu.Unlock()

	stamps := l.buckets[key]
	kept := stamps[:0]

	for _, ts := range stamps {
		if ts.After(cutoff) {
			kept = append(kept, ts)
		}
	}

	if len(kept) >= limitRPM {
		l.buckets[key] = kept

		return false, nil
	}

	l.buckets[key] = append(kept, now)

	return true, nil
}

// ValkeyRateLimiter enforces cross-replica per-instance RPM limits via a shared
// Valkey/Redis fixed-window counter.
type ValkeyRateLimiter struct {
	counter FixedWindowCounter
}

// NewValkeyRateLimiter constructs a distributed RPM limiter backed by counter.
func NewValkeyRateLimiter(counter FixedWindowCounter) *ValkeyRateLimiter {
	return &ValkeyRateLimiter{counter: counter}
}

// Allow checks and increments the shared counter for key.
func (l *ValkeyRateLimiter) Allow(ctx context.Context, key string, limitRPM int) (bool, error) {
	if limitRPM <= 0 || l == nil || l.counter == nil {
		return true, nil
	}

	allowed, err := l.counter.AllowFixedWindow(ctx, _rateLimitKeyPrefix+strings.TrimSpace(key), limitRPM, _rateLimitWindow)
	if err != nil {
		return false, fmt.Errorf("channel rate limiter: %w", err)
	}

	return allowed, nil
}
