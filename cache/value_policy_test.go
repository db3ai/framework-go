package cache_test

import (
	"context"
	"testing"
	"time"

	"github.com/db3ai/framework-go/cache"
	"github.com/db3ai/framework-go/cache/internal/cachetest"
)

// TestSharedMemoryValuePolicy runs the shared fixture through the public memory store.
func TestSharedMemoryValuePolicy(t *testing.T) {
	cachetest.ValuePolicy(t, func(ttl time.Duration) cache.Store {
		store, err := cache.NewMemory(cache.MemoryOptions{DefaultTTL: ttl})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if err := store.Close(ctx); err != nil {
				t.Error(err)
			}
		})
		return store
	})
}
