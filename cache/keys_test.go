package cache_test

import (
	"context"
	"testing"

	"github.com/db3ai/framework-go/cache"
	"github.com/db3ai/framework-go/cache/internal/cachetest"
)

// TestSharedMemoryPortableCacheKeys exercises portable key identity in memory.
func TestSharedMemoryPortableCacheKeys(t *testing.T) {
	fixture := cachetest.ReadKeyCases(t)
	store, err := cache.NewMemory(cache.MemoryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	cachetest.PortableKeys(t, store, fixture)
}
