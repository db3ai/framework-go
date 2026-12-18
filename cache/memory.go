// Package cache stores disposable application values with explicit TTLs.
package cache

import (
	"bytes"
	"container/list"
	"context"
	"encoding/json"
	"errors"
	"math"
	"sync"
	"time"
)

// ErrClosed is returned after the application has closed its cache.
var ErrClosed = errors.New("cache is closed")

// ErrBusy means the cache is already executing the configured number of loaders.
var ErrBusy = errors.New("cache loader capacity is exhausted")

// MemoryOptions controls the memory and lifetime of one local cache.
type MemoryOptions struct {
	DefaultTTL time.Duration
	MaxEntries int
	// MaxValueBytes caps each encoded JSON value when positive.
	MaxValueBytes int
	MaxLoads      int
	// ShareValues enables shared handles within this process. JSON methods still return copies.
	ShareValues bool
	// AllowInFlightWrites lets accepted factories publish after invalidation or replacement.
	AllowInFlightWrites bool
}

// Loader computes a portable JSON value. Null is a value and nil is rejected.
// The context belongs to the cache so one cancelled waiter cannot affect others.
type Loader func(context.Context) (json.RawMessage, error)

type entry struct {
	key     string
	value   memoryValue
	expires time.Time
}

type load struct {
	done  chan struct{}
	value memoryValue
	err   error
}

// memoryValue contains either immutable JSON bytes or a shared value slot.
type memoryValue struct {
	data   json.RawMessage
	shared *SharedValue
}

// contents returns immutable bytes for the store's copy and lifetime operations.
func (value memoryValue) contents() json.RawMessage {
	if value.shared != nil {
		return value.shared.contents()
	}
	return value.data
}

// memoryLoader prepares a validated value for publication by the cache.
type memoryLoader func(context.Context) (memoryValue, error)

// memoryLoadKey lets a foreground miss run independently of a background refresh.
type memoryLoadKey struct {
	name    string
	refresh bool
}

// Memory is a bounded least-recently-used JSON store. Cache keys belong to
// the application. Authorize access before constructing any private key.
type Memory struct {
	mu     sync.Mutex
	items  map[string]*list.Element
	order  list.List
	loads  map[memoryLoadKey]*load
	active int
	opts   MemoryOptions
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	now    func() time.Time
}

// NewMemory creates a cache with no periodic work. Reads expire stale entries.
func NewMemory(options MemoryOptions) (*Memory, error) {
	if options.MaxEntries == 0 {
		options.MaxEntries = 1000
	}
	if options.MaxValueBytes == 0 {
		options.MaxValueBytes = math.MaxInt
	}
	if options.MaxLoads == 0 {
		options.MaxLoads = 32
	}
	if options.MaxEntries < 1 || options.MaxValueBytes < 1 || options.MaxLoads < 1 || options.DefaultTTL < 0 {
		return nil, errors.New("invalid memory cache options")
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Memory{
		items: make(map[string]*list.Element), loads: make(map[memoryLoadKey]*load),
		opts: options, ctx: ctx, cancel: cancel, done: make(chan struct{}), now: time.Now,
	}, nil
}

// Get returns a detached value and a hit flag. A stored JSON null is a hit.
func (cache *Memory) Get(key string) (json.RawMessage, bool, error) {
	value, hit, err := cache.get(key)
	return bytes.Clone(value.contents()), hit, err
}

// get reads one current entry without locking a shared value under the cache lock.
func (cache *Memory) get(key string) (memoryValue, bool, error) {
	key, err := NormalizeKey(key)
	if err != nil {
		return memoryValue{}, false, err
	}
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.ctx.Err() != nil {
		return memoryValue{}, false, ErrClosed
	}
	item := cache.read(key)
	if item == nil {
		return memoryValue{}, false, nil
	}
	return item.value, true, nil
}

// Set stores a detached JSON value and supersedes any pending load for its key.
// A nil TTL selects the store default. An explicit zero disables expiry.
func (cache *Memory) Set(key string, value json.RawMessage, requestedTTL *time.Duration) error {
	stored, err := cache.prepare(value)
	if err != nil {
		return err
	}
	return cache.set(key, stored, requestedTTL)
}

// set publishes a prepared value with the regular invalidation and LRU rules.
func (cache *Memory) set(key string, value memoryValue, requestedTTL *time.Duration) error {
	key, err := NormalizeKey(key)
	if err != nil {
		return err
	}
	ttl, err := cache.ttl(requestedTTL)
	if err != nil {
		return err
	}
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.ctx.Err() != nil {
		return ErrClosed
	}
	if !cache.opts.AllowInFlightWrites {
		delete(cache.loads, memoryLoadKey{name: key})
	}
	cache.write(key, value, ttl)
	return nil
}

// GetOrSet coalesces misses for one key. A near-expiry hit returns its current
// value while at most one refresh is running. The caller's context only governs
// waiting for the result.
func (cache *Memory) GetOrSet(ctx context.Context, key string, loader Loader, options LoadOptions) (json.RawMessage, error) {
	if loader == nil {
		return nil, errors.New("invalid cache load options")
	}
	value, err := cache.getOrSet(ctx, key, func(ctx context.Context) (memoryValue, error) {
		data, err := loader(ctx)
		if err != nil {
			return memoryValue{data: data}, err
		}
		return cache.prepare(data)
	}, options)
	return bytes.Clone(value.contents()), err
}

// getOrSet coordinates shared and snapshot callers through the same owned flight.
func (cache *Memory) getOrSet(ctx context.Context, key string, loader memoryLoader, options LoadOptions) (memoryValue, error) {
	key, err := NormalizeKey(key)
	if err != nil {
		return memoryValue{}, err
	}
	ttl, err := cache.ttl(options.TTL)
	if err != nil {
		return memoryValue{}, err
	}
	if options.RefreshThreshold < 0 {
		return memoryValue{}, errors.New("invalid cache load options")
	}
	if err := ctx.Err(); err != nil {
		return memoryValue{}, err
	}
	cache.mu.Lock()
	if cache.ctx.Err() != nil {
		cache.mu.Unlock()
		return memoryValue{}, ErrClosed
	}
	if item := cache.read(key); item != nil {
		refreshKey := memoryLoadKey{name: key, refresh: cache.opts.AllowInFlightWrites}
		refreshing := cache.loads[refreshKey] != nil
		cache.mu.Unlock()
		threshold := options.RefreshThreshold
		if options.RefreshThresholdForValue != nil {
			threshold = options.ResolveRefreshThreshold(item.value.contents())
		}
		if !refreshing && threshold > 0 && !item.expires.IsZero() && item.expires.Sub(cache.now()) < threshold {
			cache.refresh(refreshKey, item, loader, ttl, options)
		}
		return item.value, nil
	}
	loadKey := memoryLoadKey{name: key}
	current := cache.loads[loadKey]
	if current == nil {
		if cache.active >= cache.opts.MaxLoads {
			cache.mu.Unlock()
			return memoryValue{}, ErrBusy
		}
		current = cache.start(loadKey, loader, ttl, options)
	}
	cache.mu.Unlock()
	select {
	case <-current.done:
		return current.value, current.err
	case <-ctx.Done():
		return memoryValue{}, ctx.Err()
	case <-cache.ctx.Done():
		return memoryValue{}, ErrClosed
	}
}

// Forget invalidates a value and applies the configured policy to any pending load.
func (cache *Memory) Forget(key string) error {
	key, err := NormalizeKey(key)
	if err != nil {
		return err
	}
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.ctx.Err() != nil {
		return ErrClosed
	}
	if !cache.opts.AllowInFlightWrites {
		delete(cache.loads, memoryLoadKey{name: key})
	}
	if item := cache.items[key]; item != nil {
		cache.order.Remove(item)
		delete(cache.items, key)
	}
	return nil
}

// Clear invalidates all values and applies the configured policy to pending loads.
func (cache *Memory) Clear() error {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.ctx.Err() != nil {
		return ErrClosed
	}
	if !cache.opts.AllowInFlightWrites {
		clear(cache.loads)
	}
	cache.clearValues()
	return nil
}

// Close cancels active loaders and waits up to the caller's deadline.
// Subsequent calls wait for the same shutdown.
func (cache *Memory) Close(ctx context.Context) error {
	cache.mu.Lock()
	if cache.ctx.Err() == nil {
		cache.cancel()
		clear(cache.loads)
		cache.clearValues()
		if cache.active == 0 {
			close(cache.done)
		}
	}
	cache.mu.Unlock()
	select {
	case <-cache.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// clearValues removes published values while the cache lock is held.
func (cache *Memory) clearValues() {
	clear(cache.items)
	cache.order.Init()
}

// read expires an entry or promotes a hit while the cache lock is held.
func (cache *Memory) read(key string) *entry {
	element := cache.items[key]
	if element == nil {
		return nil
	}
	item := element.Value.(*entry)
	if !item.expires.IsZero() && !cache.now().Before(item.expires) {
		cache.order.Remove(element)
		delete(cache.items, key)
		return nil
	}
	cache.order.MoveToFront(element)
	return item
}

// write retains a checked value and evicts the least recently used entry.
// The cache lock protects ordering and expiry together.
func (cache *Memory) write(key string, value memoryValue, ttl time.Duration) {
	item := &entry{key: key, value: value}
	if ttl > 0 {
		item.expires = cache.now().Add(ttl)
	}
	if element := cache.items[key]; element != nil {
		element.Value = item
		cache.order.MoveToFront(element)
		return
	}
	cache.items[key] = cache.order.PushFront(item)
	if cache.order.Len() > cache.opts.MaxEntries {
		last := cache.order.Back()
		delete(cache.items, last.Value.(*entry).key)
		cache.order.Remove(last)
	}
}

// refresh admits an owned loader only while the original hit is still current.
// A policy may take time to evaluate, during which another operation can replace the hit.
func (cache *Memory) refresh(key memoryLoadKey, item *entry, loader memoryLoader, ttl time.Duration, options LoadOptions) {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if current := cache.items[item.key]; current != nil && current.Value == item &&
		cache.ctx.Err() == nil && cache.loads[key] == nil && cache.active < cache.opts.MaxLoads {
		cache.start(key, loader, ttl, options)
	}
}

// start attaches one load while the lock is held. Application callbacks run
// outside the lock so unrelated keys and invalidation can make progress.
func (cache *Memory) start(key memoryLoadKey, loader memoryLoader, ttl time.Duration, options LoadOptions) *load {
	current := &load{done: make(chan struct{})}
	cache.loads[key] = current
	cache.active++
	go func() {
		var value memoryValue
		err := errors.New("cache loader stopped")
		defer func() {
			if recover() != nil {
				value, err = memoryValue{}, errors.New("cache loader panicked")
			}
			cache.mu.Lock()
			defer cache.mu.Unlock()
			if cache.loads[key] == current {
				delete(cache.loads, key)
				if err == nil {
					cache.write(key.name, value, ttl)
				}
			}
			current.value, current.err = value, err
			close(current.done)
			cache.active--
			if cache.active == 0 && cache.ctx.Err() != nil {
				close(cache.done)
			}
		}()
		value, err = loader(cache.ctx)
		if err == nil && options.TTLForValue != nil {
			ttl, err = options.ResolveTTL(value.contents(), ttl)
		}
	}()
	return current
}

// ttl validates the requested numeric expiry or selects the store default.
func (cache *Memory) ttl(requested *time.Duration) (time.Duration, error) {
	if requested == nil {
		return cache.opts.DefaultTTL, nil
	}
	if *requested < 0 {
		return 0, errors.New("cache TTL must be non-negative")
	}
	return *requested, nil
}

// prepare keeps ordinary JSON input detached and creates a shared slot when configured.
func (cache *Memory) prepare(value json.RawMessage) (memoryValue, error) {
	data, err := copyJSON(value, cache.opts.MaxValueBytes)
	if err != nil {
		return memoryValue{}, err
	}
	if cache.opts.ShareValues {
		return memoryValue{shared: &SharedValue{data: data, limit: cache.opts.MaxValueBytes}}, nil
	}
	return memoryValue{data: data}, nil
}

// copyJSON validates the byte bound and detaches retained bytes from caller memory.
func copyJSON(value json.RawMessage, limit int) (json.RawMessage, error) {
	if len(value) > limit || !json.Valid(value) {
		return nil, errors.New("cache value must be JSON within the configured size limit")
	}
	return bytes.Clone(value), nil
}
