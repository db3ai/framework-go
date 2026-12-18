package cache

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"
)

// ErrSharingDisabled means the memory store was opened with snapshot values.
var ErrSharingDisabled = errors.New("shared cache values are disabled")

// SharedValue is an exclusively edited JSON value that multiple readers can retain.
// Use its pointer returned by NewSharedValue without copying the handle itself.
type SharedValue struct {
	mu    sync.RWMutex
	data  json.RawMessage
	limit int
}

// Snapshot copies the current data so the returned bytes can be edited independently.
func (value *SharedValue) Snapshot() json.RawMessage {
	return bytes.Clone(value.contents())
}

// Update serializes edits on this handle. A failed edit or invalid replacement
// preserves the previous value. The callback must return promptly and must not
// call methods on this handle while its edit is running.
func (value *SharedValue) Update(edit func(json.RawMessage) (json.RawMessage, error)) error {
	if edit == nil || value.limit == 0 {
		return errors.New("invalid cache value edit")
	}
	value.mu.Lock()
	defer value.mu.Unlock()
	data, err := edit(bytes.Clone(value.data))
	if err != nil {
		return err
	}
	data, err = copyJSON(data, value.limit)
	if err != nil {
		return err
	}
	value.data = data
	return nil
}

// contents returns the immutable slice currently referenced by the handle.
// Updates replace the backing bytes and never modify a previously read slice.
func (value *SharedValue) contents() json.RawMessage {
	value.mu.RLock()
	defer value.mu.RUnlock()
	return value.data
}

// SharedLoader supplies a handle within the originating memory store's byte limit.
type SharedLoader func(context.Context) (*SharedValue, error)

// SharesValues reports whether this store accepts shared-value operations.
func (cache *Memory) SharesValues() bool {
	return cache.opts.ShareValues
}

// NewSharedValue creates a validated value within this store's byte limit.
// A handle remains usable by its owners after the cache forgets or evicts its key.
func (cache *Memory) NewSharedValue(data json.RawMessage) (*SharedValue, error) {
	if !cache.SharesValues() {
		return nil, ErrSharingDisabled
	}
	value, err := cache.prepare(data)
	return value.shared, err
}

// GetShared returns the current handle, or a false hit after expiration or eviction.
func (cache *Memory) GetShared(key string) (*SharedValue, bool, error) {
	if !cache.SharesValues() {
		return nil, false, ErrSharingDisabled
	}
	value, hit, err := cache.get(key)
	return value.shared, hit, err
}

// SetShared retains the supplied handle and supersedes older writeback for the key.
func (cache *Memory) SetShared(key string, value *SharedValue, ttl *time.Duration) error {
	stored, err := cache.prepareShared(value)
	if err != nil {
		return err
	}
	return cache.set(key, stored, ttl)
}

// GetOrSetShared returns one handle to same-key callers, including on a shared miss.
// A refresh retains a replacement handle and leaves previous owners with the old one.
func (cache *Memory) GetOrSetShared(ctx context.Context, key string, loader SharedLoader, options LoadOptions) (*SharedValue, error) {
	if !cache.SharesValues() {
		return nil, ErrSharingDisabled
	}
	if loader == nil {
		return nil, errors.New("invalid cache load options")
	}
	value, err := cache.getOrSet(ctx, key, func(ctx context.Context) (memoryValue, error) {
		shared, err := loader(ctx)
		if err != nil {
			return memoryValue{}, err
		}
		return cache.prepareShared(shared)
	}, options)
	return value.shared, err
}

// prepareShared rejects values whose future edits could exceed this store's bound.
func (cache *Memory) prepareShared(value *SharedValue) (memoryValue, error) {
	if !cache.SharesValues() {
		return memoryValue{}, ErrSharingDisabled
	}
	if value == nil || value.limit < 1 || value.limit > cache.opts.MaxValueBytes {
		return memoryValue{}, errors.New("cache value has an incompatible size limit")
	}
	return memoryValue{shared: value}, nil
}
