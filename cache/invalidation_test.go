package cache_test

import (
	"context"
	"os"
	"testing"

	"github.com/db3ai/framework-go/cache"
	"github.com/db3ai/framework-go/cache/internal/cachetest"
)

// TestSharedMemoryCacheInvalidation exercises the configured memory cache through the public store.
func TestSharedMemoryCacheInvalidation(t *testing.T) {
	if os.Getenv("DB3_CONTRACTS_DIR") == "" {
		t.Skip("set DB3_CONTRACTS_DIR to the shared contracts")
	}
	store, err := cache.NewMemory(cache.MemoryOptions{AllowInFlightWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close(context.Background()) })
	cachetest.Invalidation(t, store, store)
}
