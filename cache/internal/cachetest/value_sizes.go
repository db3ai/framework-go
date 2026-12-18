package cachetest

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/db3ai/framework-go/cache"
)

// LargeValue creates the shared JSON payload with a known encoded size above 64 KiB.
func LargeValue(t *testing.T) (key string, value json.RawMessage, explicitLimit int) {
	t.Helper()
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		t.Skip("Run the shared edition checker to supply DB3_CONTRACTS_DIR.")
	}
	content, err := os.ReadFile(filepath.Join(root, "fixtures", "cache-value-sizes-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Version, Repetitions, ExplicitLimitBytes int
		Key, Segment                             string
	}
	if err := json.Unmarshal(content, &fixture); err != nil {
		t.Fatal(err)
	}
	if fixture.Version != 1 || fixture.Repetitions <= 0 || fixture.ExplicitLimitBytes <= 0 {
		t.Fatal("invalid cache value size fixture")
	}
	value, err = json.Marshal(map[string]string{"body": strings.Repeat(fixture.Segment, fixture.Repetitions)})
	if err != nil || len(value) <= fixture.ExplicitLimitBytes {
		t.Fatalf("value size %d does not exceed %d: %v", len(value), fixture.ExplicitLimitBytes, err)
	}
	return fixture.Key, value, fixture.ExplicitLimitBytes
}

// VerifyLargeValue checks larger direct writes and factory results through public methods.
func VerifyLargeValue(t *testing.T, store, peer cache.Store) {
	t.Helper()
	key, large, _ := LargeValue(t)
	if err := store.Set(key, large, nil); err != nil {
		t.Fatalf("direct write of %d bytes: %v", len(large), err)
	}
	checkValue(t, peer, key, large)
	if err := store.Forget(key); err != nil {
		t.Fatal(err)
	}
	load := func(context.Context) (json.RawMessage, error) { return large, nil }
	value, err := store.GetOrSet(t.Context(), key, load, cache.LoadOptions{})
	if err != nil || !bytes.Equal(value, large) {
		t.Fatalf("factory result length: got %d, want %d: %v", len(value), len(large), err)
	}
	checkValue(t, peer, key, large)
}

// VerifyValueLimit verifies an opt-in cap without overwriting a hit or publishing a failed load.
func VerifyValueLimit(t *testing.T, store cache.Store) {
	t.Helper()
	key, large, _ := LargeValue(t)
	small := json.RawMessage(`{"body":"prior value"}`)
	if err := store.Set(key, small, nil); err != nil {
		t.Fatal(err)
	}
	if err := store.Set(key, large, nil); err == nil {
		t.Fatal("direct write exceeded the configured limit")
	}
	checkValue(t, store, key, small)
	if err := store.Forget(key); err != nil {
		t.Fatal(err)
	}
	load := func(context.Context) (json.RawMessage, error) { return large, nil }
	if _, err := store.GetOrSet(t.Context(), key, load, cache.LoadOptions{}); err == nil {
		t.Fatal("factory exceeded the configured limit")
	}
	if _, hit, err := store.Get(key); err != nil || hit {
		t.Fatalf("failed factory published a value: hit=%v, error=%v", hit, err)
	}
}

// checkValue reads the value from the store without including the payload in failures.
func checkValue(t *testing.T, store cache.Store, key string, expected json.RawMessage) {
	t.Helper()
	value, hit, err := store.Get(key)
	if err != nil || !hit || !bytes.Equal(value, expected) {
		t.Fatalf("stored value length: got %d, want %d, hit=%v, error=%v", len(value), len(expected), hit, err)
	}
}
