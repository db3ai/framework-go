package cache

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/db3ai/framework-go/internal/ecmascript"
)

// DurationPolicy derives a duration from a detached JSON value. Implementations
// should return promptly and support concurrent calls for different keys.
type DurationPolicy func(json.RawMessage) time.Duration

// LoadOptions selects a write TTL and an optional background refresh threshold.
// The value policies override their corresponding fixed durations. A nil TTL
// uses the store default and a zero TTL disables expiry. A non-positive value
// threshold disables refresh.
type LoadOptions struct {
	TTL                      *time.Duration
	RefreshThreshold         time.Duration
	TTLForValue              DurationPolicy
	RefreshThresholdForValue DurationPolicy
}

// ResolveTTL returns the lifetime of a successful load using the value policy
// or the validated fixed or default TTL supplied by the store.
func (options LoadOptions) ResolveTTL(value json.RawMessage, fallback time.Duration) (time.Duration, error) {
	if options.TTLForValue == nil {
		return fallback, nil
	}
	ttl := options.TTLForValue(bytes.Clone(value))
	if ttl < 0 {
		return 0, errors.New("cache TTL must be non-negative")
	}
	return ttl, nil
}

// ResolveRefreshThreshold computes the threshold from a detached existing hit
// or returns the configured fixed threshold if no policy is supplied.
func (options LoadOptions) ResolveRefreshThreshold(value json.RawMessage) time.Duration {
	if options.RefreshThresholdForValue != nil {
		return options.RefreshThresholdForValue(bytes.Clone(value))
	}
	return options.RefreshThreshold
}

// Store retains disposable JSON values under app-owned keys. Authorize the
// operation before constructing a key for private data.
type Store interface {
	// Get distinguishes a missing entry from a stored JSON null.
	Get(key string) (json.RawMessage, bool, error)
	// Set replaces the value. Nil uses the default TTL and zero disables expiry.
	Set(key string, value json.RawMessage, ttl *time.Duration) error
	// GetOrSet reads a hit or shares an owned loader for the current key.
	GetOrSet(ctx context.Context, key string, loader Loader, options LoadOptions) (json.RawMessage, error)
	// Forget invalidates a key. The store's load policy governs pending publications.
	Forget(key string) error
	// Clear removes this store's entries.
	Clear() error
	// Close releases owned resources and bounds the caller's wait for shutdown.
	Close(ctx context.Context) error
}

// NormalizeKey applies the portable ECMAScript trim rule and rejects empty keys.
// Stores and callers validating a key before opening a provider use the same rule.
func NormalizeKey(key string) (string, error) {
	key = ecmascript.TrimSpace(key)
	if key == "" {
		return "", errors.New("cache keys must be non-empty strings")
	}
	return key, nil
}

// Forget acknowledges a key invalidation accepted under the store's failure policy.
// The result is true for an already absent key and after a bypassed provider failure.
func Forget(store Store, key string) (bool, error) {
	err := store.Forget(key)
	return err == nil, err
}

var _ Store = (*Memory)(nil)
