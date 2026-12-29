package redis

import "time"

// Option configures a Redis/Valkey client.
type Option func(*Config)

// WithPoolSize sets the connection pool size.
func WithPoolSize(n int) Option {
	return func(c *Config) { c.PoolSize = n }
}

// WithOpTimeout sets the timeout for individual operations.
func WithOpTimeout(d time.Duration) Option {
	return func(c *Config) { c.OpTimeout = d }
}

// WithSocketTimeout sets the socket read/write timeout.
func WithSocketTimeout(d time.Duration) Option {
	return func(c *Config) { c.SocketTimeout = d }
}

// WithConnectTimeout sets the connection dial timeout.
func WithConnectTimeout(d time.Duration) Option {
	return func(c *Config) { c.ConnectTimeout = d }
}
