// Package cachetest exercises the portable fixture through any configured cache store.
package cachetest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/db3ai/framework-go/cache"
)

type policy struct {
	Key         string
	Value       json.RawMessage
	TTLMS       time.Duration
	ThresholdMS time.Duration
}

// ValuePolicy reads the same value, expiry and refresh cases as TypeScript and Rust.
func ValuePolicy(t *testing.T, open func(defaultTTL time.Duration) cache.Store) {
	t.Helper()
	directory := os.Getenv("DB3_CONTRACTS_DIR")
	if directory == "" {
		t.Skip("Run the shared edition checker to supply DB3_CONTRACTS_DIR.")
	}
	source, err := os.ReadFile(filepath.Join(directory, "fixtures", "cache-value-policy-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		DefaultTTLMS, ExpirationCheckMS, RetentionCheckMS, TimeoutMS time.Duration
		Expiring, Steady, Stale, Replacement                         policy
	}
	if err := json.Unmarshal(source, &fixture); err != nil {
		t.Fatal(err)
	}
	store := open(fixture.DefaultTTLMS * time.Millisecond)
	ctx, cancel := context.WithTimeout(t.Context(), fixture.TimeoutMS*time.Millisecond)
	defer cancel()
	policies := make(map[string]policy, 4)
	for _, entry := range []policy{fixture.Expiring, fixture.Steady, fixture.Stale, fixture.Replacement} {
		policies[string(entry.Value)] = entry
	}
	options := cache.LoadOptions{
		TTLForValue: func(value json.RawMessage) time.Duration {
			return policies[string(value)].TTLMS * time.Millisecond
		},
		RefreshThresholdForValue: func(value json.RawMessage) time.Duration {
			return policies[string(value)].ThresholdMS * time.Millisecond
		},
	}
	for _, entry := range []policy{fixture.Expiring, fixture.Steady, fixture.Stale} {
		value, err := store.GetOrSet(ctx, entry.Key, func(context.Context) (json.RawMessage, error) {
			return entry.Value, nil
		}, options)
		if err != nil || !bytes.Equal(value, entry.Value) {
			t.Fatalf("seed %s: %s, %v", entry.Key, value, err)
		}
	}
	time.Sleep(fixture.ExpirationCheckMS * time.Millisecond)
	if _, hit, err := store.Get(fixture.Expiring.Key); hit || err != nil {
		t.Fatalf("computed short TTL did not expire: hit=%t, err=%v", hit, err)
	}
	var unexpectedLoads atomic.Int64
	unexpected := func(context.Context) (json.RawMessage, error) {
		unexpectedLoads.Add(1)
		return nil, errors.New("cache hit must not start this loader")
	}
	checkLoad(t, ctx, store, fixture.Steady.Key, fixture.Steady.Value, unexpected, options)
	started, release := make(chan struct{}), make(chan struct{})
	finish := sync.OnceFunc(func() { close(release) })
	defer finish()
	checkLoad(t, ctx, store, fixture.Stale.Key, fixture.Stale.Value, func(ctx context.Context) (json.RawMessage, error) {
		close(started)
		select {
		case <-release:
			return fixture.Replacement.Value, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}, options)
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("a stale hit did not start a background refresh")
	}
	checkLoad(t, ctx, store, fixture.Stale.Key, fixture.Stale.Value, unexpected, options)
	finish()
	time.Sleep(fixture.RetentionCheckMS * time.Millisecond)
	for key, expected := range map[string]json.RawMessage{
		fixture.Steady.Key: fixture.Steady.Value,
		fixture.Stale.Key:  fixture.Replacement.Value,
	} {
		value, hit, err := store.Get(key)
		if !hit || err != nil || !bytes.Equal(value, expected) {
			t.Fatalf("get %s: %s, %t, %v", key, value, hit, err)
		}
	}
	checkLoad(t, ctx, store, fixture.Stale.Key, fixture.Replacement.Value, unexpected, options)
	if count := unexpectedLoads.Load(); count != 0 {
		t.Fatalf("unexpected factories ran %d times", count)
	}
}

// checkLoad asserts the stale or current value through the normal cache-through operation.
func checkLoad(t *testing.T, ctx context.Context, store cache.Store, key string, expected json.RawMessage, loader cache.Loader, options cache.LoadOptions) {
	t.Helper()
	if value, err := store.GetOrSet(ctx, key, loader, options); err != nil || !bytes.Equal(value, expected) {
		t.Fatalf("load %s: got %s, %v; want %s", key, value, err, expected)
	}
}
