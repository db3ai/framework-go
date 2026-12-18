package cachetest

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/db3ai/framework-go/cache"
)

// Invalidation verifies the portable acknowledgement and publication behavior of a configured store.
func Invalidation(t *testing.T, primary, peer cache.Store) {
	t.Helper()
	source, err := os.ReadFile(filepath.Join(os.Getenv("DB3_CONTRACTS_DIR"), "fixtures", "cache-invalidation-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Key          string
		Value        json.RawMessage
		Acknowledged bool
		TimeoutMs    int64
		Loads        []struct {
			Key, Operation         string
			Replacement, Published json.RawMessage
		}
		Refresh struct {
			Key                            string
			Cached, Replacement, Published json.RawMessage
			TTLms, ThresholdMs             int64
		}
	}
	if err := json.Unmarshal(source, &fixture); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Duration(fixture.TimeoutMs)*time.Millisecond)
	defer cancel()
	forget := func(key string) {
		t.Helper()
		if accepted, err := cache.Forget(peer, key); err != nil || accepted != fixture.Acknowledged {
			t.Fatalf("forget %q: %t, %v", key, accepted, err)
		}
	}
	forget(fixture.Key)
	if err := primary.Set(fixture.Key, fixture.Value, nil); err != nil {
		t.Fatal(err)
	}
	expectValue(t, peer, fixture.Key, fixture.Value)
	forget(fixture.Key)
	expectValue(t, primary, fixture.Key, nil)
	forget(fixture.Key)
	if accepted, err := cache.Forget(peer, " "); accepted || err == nil {
		t.Fatalf("invalid key: acknowledged %t, error %v", accepted, err)
	}
	for _, step := range fixture.Loads {
		started, release := make(chan struct{}), make(chan struct{})
		finished := make(chan error, 1)
		go func() {
			value, err := primary.GetOrSet(ctx, step.Key, blockedValue(ctx, started, release, step.Published), cache.LoadOptions{})
			if err == nil && !bytes.Equal(value, step.Published) {
				t.Errorf("interrupted factory returned %s instead of %s", value, step.Published)
			}
			finished <- err
		}()
		awaitStart(t, ctx, started)
		switch step.Operation {
		case "forget":
			forget(step.Key)
		case "clear":
			if err := peer.Clear(); err != nil {
				t.Fatal(err)
			}
		case "set":
			if err := peer.Set(step.Key, step.Replacement, nil); err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatalf("unknown fixture operation %q", step.Operation)
		}
		expectValue(t, peer, step.Key, step.Replacement)
		close(release)
		if err := <-finished; err != nil {
			t.Fatal(err)
		}
		expectValue(t, peer, step.Key, step.Published)
	}
	refresh := fixture.Refresh
	ttl := time.Duration(refresh.TTLms) * time.Millisecond
	if err := primary.Set(refresh.Key, refresh.Cached, &ttl); err != nil {
		t.Fatal(err)
	}
	started, release := make(chan struct{}), make(chan struct{})
	options := cache.LoadOptions{TTL: &ttl, RefreshThreshold: time.Duration(refresh.ThresholdMs) * time.Millisecond}
	if value, err := primary.GetOrSet(ctx, refresh.Key, blockedValue(ctx, started, release, refresh.Published), options); err != nil || !bytes.Equal(value, refresh.Cached) {
		t.Fatalf("stale hit: %s, %v", value, err)
	}
	awaitStart(t, ctx, started)
	forget(refresh.Key)
	expectValue(t, peer, refresh.Key, nil)
	replace := func(context.Context) (json.RawMessage, error) { return refresh.Replacement, nil }
	if value, err := primary.GetOrSet(ctx, refresh.Key, replace, cache.LoadOptions{}); err != nil || !bytes.Equal(value, refresh.Replacement) {
		t.Fatalf("new miss must load independently: %s, %v", value, err)
	}
	expectValue(t, peer, refresh.Key, refresh.Replacement)
	close(release)
	waitForPublication(t, ctx, peer, refresh.Key, refresh.Published)
}

// blockedValue holds an accepted factory until the test mutates the cache.
func blockedValue(ctx context.Context, started chan<- struct{}, release <-chan struct{}, value json.RawMessage) cache.Loader {
	return func(context.Context) (json.RawMessage, error) {
		close(started)
		select {
		case <-release:
			return value, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// awaitStart distinguishes a blocked factory from an incorrectly reused hit.
func awaitStart(t *testing.T, ctx context.Context, started <-chan struct{}) {
	t.Helper()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("the cache never admitted the fixture factory")
	}
}

// expectValue compares the cache's hit state as well as its JSON value.
func expectValue(t *testing.T, store cache.Store, key string, expected json.RawMessage) {
	t.Helper()
	value, hit, err := store.Get(key)
	if err != nil || hit != (expected != nil) || !bytes.Equal(value, expected) {
		t.Fatalf("read %q: %s, hit %t, error %v, expected %s", key, value, hit, err, expected)
	}
}

// waitForPublication observes the public store after the independent refresh is released.
func waitForPublication(t *testing.T, ctx context.Context, store cache.Store, key string, expected json.RawMessage) {
	t.Helper()
	timer := time.NewTicker(10 * time.Millisecond)
	defer timer.Stop()
	for {
		value, hit, err := store.Get(key)
		if err != nil {
			t.Fatal(err)
		}
		if hit && bytes.Equal(value, expected) {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("the earlier refresh did not publish %s", expected)
		case <-timer.C:
		}
	}
}
