package cache

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/db3ai/framework-go/internal/ecmascript"
)

// Config selects the named store owned by one application process.
// An omitted store map supplies a bounded memory store named "memory".
type Config struct {
	Default string
	Stores  map[string]StoreConfig
}

// StoreConfig defines one memory or Redis store. Only the selected definition is opened.
type StoreConfig struct {
	Memory *MemoryOptions
	Redis  *RedisOptions
}

// RedisOptions carries application settings to the optional Redis adapter.
type RedisOptions struct {
	URL            string
	Namespace      string
	DefaultTTL     time.Duration
	ConnectTimeout time.Duration
	ClearBatchSize int
	// MaxValueBytes caps each encoded JSON value when positive.
	MaxValueBytes int
	// Failures opts into lazy connection and the portable Redis failure contract.
	Failures *RedisFailurePolicy
	// AllowInFlightWrites lets accepted factories publish after invalidation or replacement.
	AllowInFlightWrites bool
}

// RedisFailurePolicy controls which unavailable Redis writes return an error.
// Reads can miss and scope-clears remain best effort. A command policy also
// reports a failed connection, since the write could not be sent.
type RedisFailurePolicy struct {
	ThrowOnConnectError bool
	ThrowOnErrors       bool
}

// RedisOpener opens the selected Redis store and transfers ownership to the caller.
type RedisOpener func(context.Context, RedisOptions) (Store, error)

// Open resolves and opens one configured store. The caller closes the returned
// store when the application drains. Unselected stores never open connections.
func Open(ctx context.Context, config Config, openRedis RedisOpener) (Store, error) {
	name := ecmascript.TrimSpace(config.Default)
	if config.Default == "" {
		name = "memory"
	}
	if name == "" {
		return nil, errors.New("cache default store must be a nonempty string")
	}
	if config.Stores == nil && name == "memory" {
		return NewMemory(MemoryOptions{})
	}
	store, ok := config.Stores[name]
	if !ok {
		return nil, fmt.Errorf("cache store %q is not configured", name)
	}
	switch {
	case store.Memory != nil && store.Redis == nil:
		return NewMemory(*store.Memory)
	case store.Redis != nil && store.Memory == nil:
		if openRedis == nil {
			return nil, errors.New("the application was built without the Redis cache adapter")
		}
		return openRedis(ctx, *store.Redis)
	default:
		return nil, fmt.Errorf("cache store %q must define exactly one driver", name)
	}
}
