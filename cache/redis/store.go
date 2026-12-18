// Package redis provides an opt-in, namespaced Redis or Valkey cache store.
package redis

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/db3ai/framework-go/cache"
	"github.com/db3ai/framework-go/internal/ecmascript"
	"github.com/gomodule/redigo/redis"
)

// ErrUnavailable indicates a connection, command or stored payload failure.
// Provider error text can include connection details and stays inside the store.
var ErrUnavailable = errors.New("Redis cache is unavailable")

// Options sets the connection, ownership and resource bounds for a shared store.
type Options struct {
	URL         string
	Namespace   string
	DefaultTTL  time.Duration
	Timeout     time.Duration
	LoadTimeout time.Duration
	// MaxValueBytes caps each encoded JSON value when positive.
	MaxValueBytes  int
	MaxLoads       int
	MaxConns       int
	ClearBatchSize int
	// Failures opts into lazy connection with configurable write errors.
	Failures *cache.RedisFailurePolicy
	// AllowInFlightWrites lets accepted factories publish after invalidation or replacement.
	AllowInFlightWrites bool
}

// Store shares values and invalidation with processes using the same namespace.
// Loaders are coalesced within each process and use store-owned cancellation.
type Store struct {
	pool   *redis.Pool
	prefix string
	opts   Options
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	mu     sync.Mutex
	loads  map[loadKey]*load
}

// loadKey identifies one process-local factory by reservation or operation kind.
type loadKey struct {
	key      string
	revision string
	refresh  bool
}

type load struct {
	done  chan struct{}
	value json.RawMessage
	err   error
}

var _ cache.Store = (*Store)(nil)

// OpenConfigured supplies the optional adapter to the application's named store resolver.
func OpenConfigured(ctx context.Context, options cache.RedisOptions) (cache.Store, error) {
	return Open(ctx, Options{
		URL: options.URL, Namespace: options.Namespace, DefaultTTL: options.DefaultTTL,
		Timeout: options.ConnectTimeout, ClearBatchSize: options.ClearBatchSize, Failures: options.Failures,
		MaxValueBytes: options.MaxValueBytes, AllowInFlightWrites: options.AllowInFlightWrites,
	})
}

// Open validates the store and verifies the connection for callers using the
// existing eager policy. Explicit failure settings connect on demand.
// Supported URLs use redis:// or rediss:// and may select an ACL user and DB.
func Open(ctx context.Context, options Options) (*Store, error) {
	endpoint, err := url.Parse(ecmascript.TrimSpace(options.URL))
	namespace := ecmascript.TrimSpace(options.Namespace)
	if err != nil || (endpoint.Scheme != "redis" && endpoint.Scheme != "rediss") || endpoint.Hostname() == "" ||
		endpoint.RawQuery != "" || endpoint.ForceQuery || endpoint.Fragment != "" || namespace == "" {
		return nil, errors.New("Redis cache requires a valid connection URL and a namespace")
	}
	if options.Timeout == 0 {
		options.Timeout = 2 * time.Second
	}
	if options.LoadTimeout == 0 {
		options.LoadTimeout = 30 * time.Second
	}
	if options.MaxValueBytes == 0 {
		options.MaxValueBytes = math.MaxInt
	}
	if options.MaxLoads == 0 {
		options.MaxLoads = 32
	}
	if options.MaxConns == 0 {
		options.MaxConns = 8
	}
	if options.ClearBatchSize == 0 {
		options.ClearBatchSize = 128
	}
	if options.DefaultTTL < 0 || options.Timeout < 0 || options.LoadTimeout < 0 ||
		options.MaxValueBytes < 1 || options.MaxLoads < 1 || options.MaxConns < 1 || options.ClearBatchSize < 1 {
		return nil, errors.New("invalid Redis cache resource bounds")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	pool := &redis.Pool{
		MaxIdle: min(4, options.MaxConns), MaxActive: options.MaxConns, IdleTimeout: 30 * time.Second, Wait: true,
		// DialContext bounds and authenticates each pooled connection.
		DialContext: func(ctx context.Context) (redis.Conn, error) {
			return redis.DialURLContext(ctx, endpoint.String(), redis.DialConnectTimeout(options.Timeout),
				redis.DialReadTimeout(options.Timeout), redis.DialWriteTimeout(options.Timeout), redis.DialTLSHandshakeTimeout(options.Timeout))
		},
	}
	lifetime, cancel := context.WithCancel(context.Background())
	store := &Store{
		pool: pool, prefix: fmt.Sprintf("db3:go:cache:v1:%x:", sha256.Sum256([]byte(namespace))),
		opts: options, ctx: lifetime, cancel: cancel, done: make(chan struct{}), loads: make(map[loadKey]*load),
	}
	if options.Failures != nil {
		policy := *options.Failures
		store.opts.Failures = &policy
		return store, nil
	}
	if _, err := store.command(ctx, "PING"); err != nil {
		cancel()
		_ = pool.Close()
		return nil, err
	}
	return store, nil
}

// Get reads a detached JSON value. A revision reserved by a loader is a miss.
func (store *Store) Get(key string) (json.RawMessage, bool, error) {
	key, err := store.key(key)
	if err != nil {
		return nil, false, err
	}
	return store.getKey(key)
}

// GetStored reads an exact logical key supplied by trusted retained metadata.
func (store *Store) GetStored(key string) (json.RawMessage, bool, error) {
	key, err := store.storedKey(key)
	if err != nil {
		return nil, false, err
	}
	return store.getKey(key)
}

// getKey reads an encoded key scoped to this store and distinguishes JSON null from a miss.
func (store *Store) getKey(key string) (json.RawMessage, bool, error) {
	reply, err := store.command(context.Background(), "GET", key)
	if err != nil || reply == nil {
		if store.readMiss(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	value, err := store.decode(reply)
	if store.readMiss(err) {
		return nil, false, nil
	}
	return value, value != nil, err
}

// Set atomically replaces a value and its revision, fencing any earlier loader.
func (store *Store) Set(key string, value json.RawMessage, requestedTTL *time.Duration) error {
	key, err := store.key(key)
	if err != nil {
		return err
	}
	ttl, err := store.ttl(requestedTTL)
	if err != nil {
		return err
	}
	if err := store.validate(value); err != nil {
		return err
	}
	return store.writeError(store.setKey(context.Background(), key, value, ttl))
}

// GetOrSet returns a hit immediately or starts a bounded loader for the current
// entry. Another process may compute concurrently. By default only a current
// revision can publish. AllowInFlightWrites selects ordinary cache publication.
func (store *Store) GetOrSet(ctx context.Context, key string, loader cache.Loader, options cache.LoadOptions) (json.RawMessage, error) {
	key, err := store.key(key)
	if err != nil {
		return nil, err
	}
	ttl, err := store.ttl(options.TTL)
	if err != nil {
		return nil, err
	}
	if loader == nil || options.RefreshThreshold < 0 {
		return nil, errors.New("invalid cache load options")
	}
	entry, remaining, unavailable := store.reserve(ctx, key)
	var value json.RawMessage
	var token string
	if unavailable == nil && entry != nil {
		value, unavailable = store.decode(entry)
		if len(entry) >= revisionSize && validHex(string(entry[:revisionSize])) {
			token = string(entry[:revisionSize])
		}
	}
	if unavailable != nil && !store.readMiss(unavailable) {
		return nil, unavailable
	}
	if value != nil {
		threshold := options.ResolveRefreshThreshold(value)
		if threshold <= 0 || remaining < 0 || remaining >= milliseconds(threshold) {
			return value, nil
		}
	}
	flight := loadKey{key: key, revision: token}
	if store.opts.AllowInFlightWrites {
		flight = loadKey{key: key, refresh: value != nil}
	}
	current, err := store.start(flight, loader, ttl, options, unavailable)
	if value != nil {
		return value, nil
	}
	if err != nil {
		return nil, err
	}
	select {
	case <-current.done:
		return bytes.Clone(current.value), current.err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-store.ctx.Done():
		return nil, cache.ErrClosed
	}
}

// Forget deletes the key and any reservation. The load policy governs writeback.
func (store *Store) Forget(key string) error {
	key, err := store.key(key)
	if err != nil {
		return err
	}
	return store.forgetKey(key)
}

// ForgetStored acknowledges invalidation of an exact logical key from trusted retained metadata.
func (store *Store) ForgetStored(key string) (bool, error) {
	key, err := store.storedKey(key)
	if err != nil {
		return false, err
	}
	err = store.forgetKey(key)
	return err == nil, err
}

// forgetKey applies the configured failure policy to deletion of an encoded key.
func (store *Store) forgetKey(key string) error {
	command := "DEL"
	if store.opts.AllowInFlightWrites {
		command = "UNLINK"
	}
	_, err := store.command(context.Background(), command, key)
	return store.writeError(err)
}

// Clear unlinks only this namespace's encoded keys in bounded batches. A
// timeout can interrupt a large clear. Retrying it is safe.
func (store *Store) Clear() error {
	err := store.clear()
	if store.readMiss(err) || (store.opts.Failures != nil && errors.Is(err, context.DeadlineExceeded)) {
		return nil
	}
	return err
}

// clear bounds the complete scan, including the removal of all matched batches.
func (store *Store) clear() error {
	ctx, cancel := context.WithTimeout(context.Background(), store.opts.Timeout)
	defer cancel()
	batch := store.opts.ClearBatchSize
	cursor := "0"
	for {
		scan, err := redis.Values(store.command(ctx, "SCAN", cursor, "MATCH", store.prefix+"*", "COUNT", batch))
		if err != nil {
			return err
		}
		var keys []string
		if _, err := redis.Scan(scan, &cursor, &keys); err != nil {
			return ErrUnavailable
		}
		for offset := 0; offset < len(keys); {
			end := offset + min(batch, len(keys)-offset)
			args := make([]any, 0, end-offset)
			for _, key := range keys[offset:end] {
				if suffix, ok := strings.CutPrefix(key, store.prefix); ok && validHex(suffix) {
					args = append(args, key)
				}
			}
			offset = end
			if len(args) > 0 {
				if _, err := store.command(ctx, "UNLINK", args...); err != nil {
					return err
				}
			}
		}
		if cursor == "0" {
			return nil
		}
	}
}

// Close releases idle connections, cancels commands and loaders, and waits for
// admitted loaders up to the caller's deadline. It can be retried safely.
func (store *Store) Close(ctx context.Context) error {
	store.mu.Lock()
	if store.ctx.Err() == nil {
		store.cancel()
		_ = store.pool.Close()
		if len(store.loads) == 0 {
			close(store.done)
		}
	}
	store.mu.Unlock()
	select {
	case <-store.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// start joins this process's loader for the observed revision or admits one.
func (store *Store) start(key loadKey, loader cache.Loader, ttl time.Duration, options cache.LoadOptions, unavailable error) (*load, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.ctx.Err() != nil {
		return nil, cache.ErrClosed
	}
	if current := store.loads[key]; current != nil {
		return current, nil
	}
	if len(store.loads) >= store.opts.MaxLoads {
		return nil, cache.ErrBusy
	}
	current := &load{done: make(chan struct{}), err: errors.New("cache loader stopped")}
	store.loads[key] = current
	go store.run(key, loader, ttl, options, unavailable, current)
	return current, nil
}

// run completes the shared load, publishes conditionally and releases capacity.
func (store *Store) run(key loadKey, loader cache.Loader, ttl time.Duration, options cache.LoadOptions, unavailable error, current *load) {
	ctx, cancel := context.WithTimeout(store.ctx, store.opts.LoadTimeout)
	defer cancel()
	defer func() {
		if recover() != nil {
			current.value, current.err = nil, errors.New("cache loader panicked")
		}
		store.mu.Lock()
		defer store.mu.Unlock()
		delete(store.loads, key)
		close(current.done)
		if len(store.loads) == 0 && store.ctx.Err() != nil {
			close(store.done)
		}
	}()
	// The earlier read can race a completed load before this goroutine is
	// admitted. Reuse that newer hit without doing the same source work again.
	if key.revision != "" {
		reply, err := store.command(ctx, "GET", key.key)
		if err != nil && !store.readMiss(err) {
			current.err = err
			return
		}
		if entry, ok := reply.([]byte); ok && len(entry) >= revisionSize && string(entry[:revisionSize]) != key.revision {
			value, err := store.decode(entry)
			if value != nil || (err != nil && !store.readMiss(err)) {
				current.value, current.err = value, err
				return
			}
		}
	}
	value, err := loader(ctx)
	if err == nil {
		err = store.validate(value)
	}
	if err == nil {
		ttl, err = options.ResolveTTL(value, ttl)
	}
	if err == nil {
		// A failed reservation gives the factory no authority to publish after
		// reconnect, because another process may have invalidated the key.
		switch {
		case store.opts.AllowInFlightWrites:
			err = store.setKey(ctx, key.key, value, ttl)
		case key.revision == "":
			err = ctx.Err()
			if err == nil {
				err = unavailable
			}
		default:
			_, err = store.command(ctx, "EVAL", writeCurrent, 1, key.key, key.revision, append([]byte(revision()), value...), milliseconds(ttl))
		}
		err = store.writeError(err)
	}
	if err == nil {
		current.value = bytes.Clone(value)
	}
	current.err = err
}
