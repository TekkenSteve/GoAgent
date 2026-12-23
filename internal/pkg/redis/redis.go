// Package redis implements a minimal, timeout-protected RESP client compatible
// with both Valkey and Redis.
package redis

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

const (
	_defaultPoolSize          = 64
	_defaultOpTimeout         = 5 * time.Second
	_defaultSocketTimeout     = 10 * time.Second
	_defaultConnectTimeout    = 5 * time.Second
	_defaultConnAttempts      = 10
	_defaultConnRetryInterval = time.Second
	_defaultMaxRetries        = 3
	_defaultPoolTimeout       = 30 * time.Second
	_defaultConnMaxLifetime   = 30 * time.Minute
	_defaultConnMaxIdleTime   = 10 * time.Minute
	_defaultMinRetryBackoff   = 100 * time.Millisecond
	_defaultMaxRetryBackoff   = 2 * time.Second
)

// ErrRedisConnectExhausted is returned when all connection attempts fail.
var ErrRedisConnectExhausted = errors.New("redis connection exhausted")

// Config configures the RESP client.
type Config struct {
	URL            string
	PoolSize       int
	OpTimeout      time.Duration
	SocketTimeout  time.Duration
	ConnectTimeout time.Duration
	MaxRetries     int
}

// Redis is a concurrency-safe Valkey/Redis client with per-operation timeouts.
type Redis struct {
	client    *goredis.Client
	opTimeout time.Duration

	opCount    atomic.Int64
	timeoutCnt atomic.Int64
	errorCnt   atomic.Int64
}

// ClientStats reports basic client counters.
type ClientStats struct {
	OpCount      int64 `json:"op_count"`
	TimeoutCount int64 `json:"timeout_count"`
	ErrorCount   int64 `json:"error_count"`
}

// New connects to the Valkey/Redis server at rawURL with retry.
func New(ctx context.Context, rawURL string, opts ...Option) (*Redis, error) {
	clientOpts, opTimeout, err := parseRedisConfig(rawURL, opts...)
	if err != nil {
		return nil, err
	}

	client, err := connectWithRetry(ctx, clientOpts)
	if err != nil {
		return nil, fmt.Errorf("redis - New: %w", err)
	}

	return &Redis{
		client:    client,
		opTimeout: opTimeout,
	}, nil
}

func parseRedisConfig(rawURL string, opts ...Option) (clientOpts *goredis.Options, opTimeout time.Duration, err error) {
	cfg := &Config{
		URL:            rawURL,
		PoolSize:       _defaultPoolSize,
		OpTimeout:      _defaultOpTimeout,
		SocketTimeout:  _defaultSocketTimeout,
		ConnectTimeout: _defaultConnectTimeout,
		MaxRetries:     _defaultMaxRetries,
	}

	for _, opt := range opts {
		opt(cfg)
	}

	parsed, err := goredis.ParseURL(cfg.URL)
	if err != nil {
		return nil, 0, fmt.Errorf("redis - New - ParseURL: %w", err)
	}

	parsed.PoolSize = cfg.PoolSize
	parsed.DialTimeout = cfg.ConnectTimeout
	parsed.ReadTimeout = cfg.SocketTimeout
	parsed.WriteTimeout = cfg.SocketTimeout
	parsed.MaxRetries = cfg.MaxRetries
	parsed.MinRetryBackoff = _defaultMinRetryBackoff
	parsed.MaxRetryBackoff = _defaultMaxRetryBackoff
	parsed.PoolTimeout = _defaultPoolTimeout
	parsed.ConnMaxLifetime = _defaultConnMaxLifetime
	parsed.ConnMaxIdleTime = _defaultConnMaxIdleTime

	return parsed, cfg.OpTimeout, nil
}

func connectWithRetry(ctx context.Context, opts *goredis.Options) (*goredis.Client, error) {
	var closeErrs []error

	for attempt := range _defaultConnAttempts {
		client := goredis.NewClient(opts)
		pingCtx, cancel := context.WithTimeout(ctx, opts.DialTimeout)
		err := client.Ping(pingCtx).Err()

		cancel()

		if err == nil {
			return client, nil
		}

		closeErrs = append(closeErrs, client.Close())

		if attempt < _defaultConnAttempts-1 {
			if err := sleepContext(ctx, _defaultConnRetryInterval); err != nil {
				return nil, errors.Join(fmt.Errorf("redis - connectWithRetry: %w", err), errors.Join(closeErrs...))
			}
		}
	}

	errs := append([]error{fmt.Errorf("redis - connectWithRetry - %w: %d", ErrRedisConnectExhausted, _defaultConnAttempts)}, closeErrs...)

	return nil, errors.Join(errs...)
}

func sleepContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// Close closes the underlying connection pool. Safe to call multiple times.
func (r *Redis) Close() error {
	if r == nil || r.client == nil {
		return nil
	}

	if err := r.client.Close(); err != nil {
		return fmt.Errorf("redis - Close: %w", err)
	}

	return nil
}

// SetNX sets key to value with expiration only when key does not already exist.
func (r *Redis) SetNX(ctx context.Context, key string, value any, expiration time.Duration) (bool, error) {
	return execVal(ctx, r, func(ctx context.Context) (bool, error) {
		return r.client.SetNX(ctx, key, value, expiration).Result()
	})
}

// AllowFixedWindow atomically increments a fixed-window counter and returns
// true when the incremented count is within limit.
func (r *Redis) AllowFixedWindow(ctx context.Context, key string, limit int, window time.Duration) (bool, error) {
	if limit <= 0 {
		return true, nil
	}

	return execVal(ctx, r, func(ctx context.Context) (bool, error) {
		const script = `
local current = redis.call("INCR", KEYS[1])
if current == 1 then
  redis.call("PEXPIRE", KEYS[1], ARGV[1])
end
return current
`

		res, err := r.client.Eval(ctx, script, []string{key}, window.Milliseconds()).Int64()
		if err != nil {
			return false, err
		}

		return res <= int64(limit), nil
	})
}

// Ping verifies server reachability.
func (r *Redis) Ping(ctx context.Context) error {
	return r.exec(ctx, func(ctx context.Context) error {
		return r.client.Ping(ctx).Err()
	})
}

// Stats returns client operation metrics.
func (r *Redis) Stats() ClientStats {
	return ClientStats{
		OpCount:      r.opCount.Load(),
		TimeoutCount: r.timeoutCnt.Load(),
		ErrorCount:   r.errorCnt.Load(),
	}
}

func (r *Redis) exec(ctx context.Context, fn func(context.Context) error) error {
	r.opCount.Add(1)

	timeoutCtx, cancel := context.WithTimeout(ctx, r.opTimeout)
	defer cancel()

	err := fn(timeoutCtx)
	if err != nil {
		r.recordError(err)
	}

	return err
}

func execVal[T any](ctx context.Context, r *Redis, fn func(context.Context) (T, error)) (T, error) {
	r.opCount.Add(1)

	timeoutCtx, cancel := context.WithTimeout(ctx, r.opTimeout)
	defer cancel()

	val, err := fn(timeoutCtx)
	if err != nil {
		r.recordError(err)
	}

	return val, err
}

func (r *Redis) recordError(err error) {
	if errors.Is(err, context.DeadlineExceeded) {
		r.timeoutCnt.Add(1)
	} else {
		r.errorCnt.Add(1)
	}
}
