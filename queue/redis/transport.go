package redis

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/gomodule/redigo/redis"
)

// Options configures an isolated Redis queue namespace and connection limits.
type Options struct {
	URL                  string
	Prefix               string
	Timeout              time.Duration
	MaximumCommands      int
	MaximumBlockingWaits int
}

// Driver shares db3 Redis queue records with applications using the same queue protocol.
type Driver struct {
	endpoint string
	prefix   string
	timeout  time.Duration
	pool     *redis.Pool
	waits    chan struct{}
	ctx      context.Context
	cancel   context.CancelFunc
	close    sync.Once
	closeErr error
}

// Open validates the queue namespace and verifies connectivity before serving jobs.
func Open(ctx context.Context, options Options) (*Driver, error) {
	endpoint, err := url.Parse(strings.TrimSpace(options.URL))
	if err != nil || !validLabel(options.Prefix) || (endpoint.Scheme != "redis" && endpoint.Scheme != "rediss") ||
		endpoint.Hostname() == "" || endpoint.RawQuery != "" || endpoint.ForceQuery || endpoint.Fragment != "" {
		return nil, errors.New("Redis queue requires a connection URL and an application prefix")
	}
	if options.Timeout == 0 {
		options.Timeout = 2 * time.Second
	}
	if options.MaximumCommands == 0 {
		options.MaximumCommands = 8
	}
	if options.MaximumBlockingWaits == 0 {
		options.MaximumBlockingWaits = 8
	}
	if options.Timeout < 0 || options.MaximumCommands < 1 || options.MaximumBlockingWaits < 1 {
		return nil, errors.New("invalid Redis queue connection bounds")
	}
	lifetime, cancel := context.WithCancel(context.Background())
	driver := &Driver{
		endpoint: endpoint.String(), prefix: options.Prefix, timeout: options.Timeout,
		waits: make(chan struct{}, options.MaximumBlockingWaits), ctx: lifetime, cancel: cancel,
	}
	driver.pool = &redis.Pool{
		MaxIdle: min(4, options.MaximumCommands), MaxActive: options.MaximumCommands, Wait: true, IdleTimeout: 30 * time.Second,
		DialContext: func(ctx context.Context) (redis.Conn, error) { return driver.dial(ctx, driver.timeout) },
	}
	if _, err := driver.command(ctx, "PING"); err != nil {
		_ = driver.Close()
		return nil, err
	}
	return driver, nil
}

// Close cancels blocking readers and shuts down ordinary pooled connections.
func (driver *Driver) Close() error {
	driver.close.Do(func() {
		driver.cancel()
		if err := driver.pool.Close(); err != nil {
			driver.closeErr = ErrUnavailable
		}
	})
	return driver.closeErr
}

// dial uses the same authentication and TLS options for commands and isolated waits.
func (driver *Driver) dial(ctx context.Context, readTimeout time.Duration) (redis.Conn, error) {
	return redis.DialURLContext(ctx, driver.endpoint, redis.DialConnectTimeout(driver.timeout),
		redis.DialTLSHandshakeTimeout(driver.timeout), redis.DialReadTimeout(readTimeout), redis.DialWriteTimeout(driver.timeout))
}

// command runs Redis I/O on an ordinary pooled command connection.
func (driver *Driver) command(ctx context.Context, name string, args ...any) (any, error) {
	return driver.withCommand(ctx, func(ctx context.Context, conn redis.Conn) (any, error) {
		return redis.DoContext(conn, ctx, name, args...)
	})
}

// script executes an atomic transition, reloading its source after a Redis restart.
func (driver *Driver) script(ctx context.Context, operation *redis.Script, args ...any) (any, error) {
	return driver.withCommand(ctx, func(ctx context.Context, conn redis.Conn) (any, error) {
		return operation.DoContext(ctx, conn, args...)
	})
}

// withCommand bounds checkout and I/O together and redacts provider errors.
func (driver *Driver) withCommand(parent context.Context, run func(context.Context, redis.Conn) (any, error)) (any, error) {
	if driver.ctx.Err() != nil {
		return nil, ErrClosed
	}
	ctx, cancel := context.WithTimeout(parent, driver.timeout)
	defer cancel()
	stop := context.AfterFunc(driver.ctx, cancel)
	defer stop()
	conn, err := driver.pool.GetContext(ctx)
	if err != nil {
		return nil, driver.transportError(parent)
	}
	defer conn.Close()
	reply, err := run(ctx, conn)
	if err != nil {
		return nil, driver.transportError(parent)
	}
	return reply, nil
}

// transportError preserves caller cancellation without exposing connection details.
func (driver *Driver) transportError(ctx context.Context) error {
	if driver.ctx.Err() != nil {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return ErrUnavailable
}
