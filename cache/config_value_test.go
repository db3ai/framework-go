package cache_test

import (
	"context"
	"testing"
	"time"

	"github.com/db3ai/framework-go/cache"
	"github.com/db3ai/framework-go/cache/internal/cachetest"
)

// TestConfiguredMemoryValueSizes covers larger JSON through the application cache resolver.
func TestConfiguredMemoryValueSizes(t *testing.T) {
	t.Run("default", func(t *testing.T) {
		store := openMemory(t, cache.Config{})
		cachetest.VerifyLargeValue(t, store, store)
	})
	t.Run("explicit limit", func(t *testing.T) {
		_, _, limit := cachetest.LargeValue(t)
		store := openMemory(t, cache.Config{Default: "bounded", Stores: map[string]cache.StoreConfig{
			"bounded": {Memory: &cache.MemoryOptions{MaxValueBytes: limit}},
		}})
		cachetest.VerifyValueLimit(t, store)
	})
}

// openMemory opens the configured store for one test and closes it before the test exits.
func openMemory(t *testing.T, config cache.Config) cache.Store {
	t.Helper()
	store, err := cache.Open(t.Context(), config, nil)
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
}
