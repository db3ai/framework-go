package redis

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"

	"github.com/db3ai/framework-go/cache"
	"github.com/db3ai/framework-go/cache/internal/cachetest"
)

// TestSharedRedisPortableCacheKeys checks key identity and earlier stored entries.
func TestSharedRedisPortableCacheKeys(t *testing.T) {
	namespace := os.Getenv("DB3_PORTABLE_CACHE_NAMESPACE")
	if namespace == "" {
		t.Skip("use the portable cache key runner to seed earlier Redis entries")
	}
	fixture := cachetest.ReadKeyCases(t)
	store := openFixture(t, fixtureURL(t), namespace)
	cachetest.PortableKeys(t, store, fixture)
	legacy := fixture.Legacy
	expect := func(read func(string) (json.RawMessage, bool, error), key string, expected json.RawMessage) {
		t.Helper()
		value, hit, err := read(key)
		if err != nil || hit != (expected != nil) || !bytes.Equal(value, expected) {
			t.Fatalf("read %q: %s, hit %t, error %v, want %s", key, value, hit, err, expected)
		}
	}
	forget := func(remove func(string) (bool, error), key string) {
		t.Helper()
		if accepted, err := remove(key); !accepted || err != nil {
			t.Fatalf("forget %q: %t, %v", key, accepted, err)
		}
	}
	portableForget := func(key string) (bool, error) { return cache.Forget(store, key) }
	expect(store.Get, legacy.Alias, legacy.Value)
	expect(store.Get, legacy.Separate, nil)
	expect(store.GetStored, legacy.Alias, legacy.AliasValue)
	expect(store.GetStored, legacy.Blank, legacy.BlankValue)
	if _, hit, err := store.Get(legacy.Blank); hit || err == nil {
		t.Fatal("the portable read accepted an empty normalized key")
	}
	forget(portableForget, legacy.Separate)
	expect(store.Get, legacy.Key, legacy.Value)
	forget(portableForget, legacy.Alias)
	expect(store.Get, legacy.Alias, nil)
	expect(store.GetStored, legacy.Alias, legacy.AliasValue)
	if err := store.Set(legacy.Key, legacy.Value, nil); err != nil {
		t.Fatal(err)
	}
	forget(store.ForgetStored, legacy.Alias)
	expect(store.Get, legacy.Alias, legacy.Value)
	expect(store.GetStored, legacy.Alias, nil)
	forget(store.ForgetStored, legacy.Blank)
	expect(store.GetStored, legacy.Blank, nil)
	if _, hit, err := store.GetStored(""); hit || err == nil {
		t.Fatal("the exact read accepted an empty key")
	}
	if accepted, err := store.ForgetStored(""); accepted || err == nil {
		t.Fatal("the exact invalidation accepted an empty key")
	}
}
