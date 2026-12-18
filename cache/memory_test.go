package cache

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"
)

// TestCacheMemoryContract runs the same operations as the other editions.
func TestCacheMemoryContract(t *testing.T) {
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		t.Skip("Run the shared edition checker to supply DB3_CONTRACTS_DIR.")
	}
	source, err := os.ReadFile(filepath.Join(root, "fixtures", "cache-memory-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		MaxEntries     int
		SelectedStore  string
		RequestedStore string
		RejectedStore  string
		InactiveStore  string
		MissingStore   string
		Operations     []struct {
			Op    string
			Key   string
			Hit   bool
			Value json.RawMessage
		}
	}
	if err := json.Unmarshal(source, &fixture); err != nil {
		t.Fatal(err)
	}
	config := Config{Default: fixture.MissingStore, Stores: map[string]StoreConfig{
		fixture.SelectedStore: {Memory: &MemoryOptions{MaxEntries: fixture.MaxEntries}},
		fixture.InactiveStore: {Redis: &RedisOptions{}},
	}}
	if _, err := Open(t.Context(), config, nil); err == nil {
		t.Fatal("an undeclared default store was accepted")
	}
	config.Default = fixture.RejectedStore
	if unexpected, err := Open(t.Context(), config, nil); err == nil {
		_ = unexpected.Close(t.Context())
		t.Error("a significant Unicode character was removed from the store name")
	}
	config.Default = fixture.RequestedStore
	cache, err := Open(t.Context(), config, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := cache.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	for _, step := range fixture.Operations {
		var err error
		switch step.Op {
		case "set":
			err = cache.Set(step.Key, step.Value, nil)
		case "get":
			value, hit, err := cache.Get(step.Key)
			if err != nil || hit != step.Hit || hit && !equalJSON(value, step.Value) {
				t.Fatalf("%s: got (%s, %v, %v), want (%s, %v)", step.Key, value, hit, err, step.Value, step.Hit)
			}
		case "forget":
			err = cache.Forget(step.Key)
		case "clear":
			err = cache.Clear()
		default:
			t.Fatalf("unexpected fixture operation %s", step.Op)
		}
		if err != nil {
			t.Fatalf("operation %s failed: %v", step.Op, err)
		}
	}
}

// TestDetachedCompletion checks shared work, cancellation and late invalidation.
func TestDetachedCompletion(t *testing.T) {
	cache := testMemory(t, MemoryOptions{})
	started, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	loader := func(ctx context.Context) (json.RawMessage, error) {
		if calls.Add(1) == 1 {
			close(started)
		}
		select {
		case <-release:
			return json.RawMessage(`"first"`), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cancelled := make(chan error, 1)
	go func() {
		_, err := cache.GetOrSet(ctx, "note", loader, LoadOptions{})
		cancelled <- err
	}()
	<-started
	cache.mu.Lock()
	active := cache.loads[memoryLoadKey{name: "note"}]
	cache.mu.Unlock()
	cancel()
	if err := <-cancelled; !errors.Is(err, context.Canceled) {
		t.Fatalf("waiter error = %v", err)
	}
	if err := cache.Set("note", json.RawMessage(`"replacement"`), nil); err != nil {
		t.Fatal(err)
	}
	close(release)
	<-active.done
	value, hit, err := cache.Get("note")
	if err != nil || !hit || string(value) != `"replacement"` || calls.Load() != 1 {
		t.Fatalf("late loader changed the newer value: %s, %v, %v", value, hit, err)
	}
}

// TestConcurrentCacheMisses shares an active computation and retries a failed key.
func TestConcurrentCacheMisses(t *testing.T) {
	cache := testMemory(t, MemoryOptions{})
	started, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	loader := func(ctx context.Context) (json.RawMessage, error) {
		if calls.Add(1) == 1 {
			close(started)
		}
		select {
		case <-release:
			return json.RawMessage(`false`), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	const readers = 12
	result := make(chan error, readers)
	for range readers {
		go func() {
			value, err := cache.GetOrSet(t.Context(), "owned:summary", loader, LoadOptions{})
			if err == nil && string(value) != "false" {
				err = errors.New("wrong loaded value")
			}
			result <- err
		}()
	}
	<-started
	close(release)
	for range readers {
		if err := <-result; err != nil {
			t.Fatal(err)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("ran %d loaders for one key", calls.Load())
	}
	unavailable := errors.New("unavailable")
	if _, err := cache.GetOrSet(t.Context(), "retry", func(context.Context) (json.RawMessage, error) {
		return nil, unavailable
	}, LoadOptions{}); !errors.Is(err, unavailable) {
		t.Fatalf("failed load returned %v", err)
	}
	if value, err := cache.GetOrSet(t.Context(), "retry", loader, LoadOptions{}); err != nil || string(value) != "false" {
		t.Fatalf("retry returned %s, %v", value, err)
	}
}

// TestRefreshWithoutBlocking advances a test clock and retains the old value
// until its replacement loader has completed.
func TestRefreshWithoutBlocking(t *testing.T) {
	cache := testMemory(t, MemoryOptions{DefaultTTL: time.Minute})
	var elapsed atomic.Int64
	cache.now = func() time.Time { return time.Unix(0, elapsed.Load()) }
	key := "owner:note"
	initial := json.RawMessage(`{"count":1}`)
	if err := cache.Set(key, initial, nil); err != nil {
		t.Fatal(err)
	}
	initial[0] = 'x'
	elapsed.Store(int64(time.Minute - time.Second))
	release := make(chan struct{})
	loader := func(ctx context.Context) (json.RawMessage, error) {
		select {
		case <-release:
			return json.RawMessage(`{"count":2}`), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	value, err := cache.GetOrSet(t.Context(), key, loader, LoadOptions{RefreshThreshold: 2 * time.Second})
	if err != nil || string(value) != `{"count":1}` {
		t.Fatalf("expected a detached stale value during refresh: %s %v", value, err)
	}
	cache.mu.Lock()
	current := cache.loads[memoryLoadKey{name: key}]
	cache.mu.Unlock()
	if current == nil {
		t.Fatal("no refresh started")
	}
	close(release)
	<-current.done
	value, hit, err := cache.Get(key)
	if err != nil || !hit || string(value) != `{"count":2}` {
		t.Fatalf("expected replacement: %s %v %v", value, hit, err)
	}
	elapsed.Add(int64(time.Minute))
	if _, hit, err := cache.Get(key); err != nil || hit {
		t.Fatalf("expected expiry: %v %v", hit, err)
	}
	noExpiry := time.Duration(0)
	if err := cache.Set(key, json.RawMessage(`{"count":3}`), &noExpiry); err != nil {
		t.Fatal(err)
	}
	elapsed.Add(int64(time.Minute))
	if _, hit, err := cache.Get(key); err != nil || !hit {
		t.Fatalf("explicit zero TTL expired: %v %v", hit, err)
	}
}

// TestRefreshPolicyMayInvalidateItsHit verifies that a policy runs outside the
// store lock and cannot later schedule a stale refresher for the invalidated entry.
func TestRefreshPolicyMayInvalidateItsHit(t *testing.T) {
	store := testMemory(t, MemoryOptions{DefaultTTL: time.Minute})
	key := "policy:replace"
	if err := store.Set(key, json.RawMessage(`1`), nil); err != nil {
		t.Fatal(err)
	}
	var replaceErr error
	value, err := store.GetOrSet(t.Context(), key, func(context.Context) (json.RawMessage, error) {
		return json.RawMessage(`3`), nil
	}, LoadOptions{RefreshThresholdForValue: func(value json.RawMessage) time.Duration {
		value[0] = '4'
		replaceErr = store.Set(key, json.RawMessage(`2`), nil)
		return 2 * time.Minute
	}})
	if err != nil || replaceErr != nil || string(value) != "1" {
		t.Fatalf("hit changed while the policy was running: %s, %v, %v", value, err, replaceErr)
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.active != 0 || string(store.read(key).value.contents()) != "2" {
		t.Fatal("the old hit scheduled a refresh after replacement")
	}
}

// testMemory binds cache cleanup to the unit test even after a callback failure.
func testMemory(t *testing.T, options MemoryOptions) *Memory {
	t.Helper()
	memory, err := NewMemory(options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := memory.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	return memory
}

// equalJSON compares values while allowing native formatting differences.
func equalJSON(left, right json.RawMessage) bool {
	var a, b any
	return json.Unmarshal(left, &a) == nil && json.Unmarshal(right, &b) == nil && reflect.DeepEqual(a, b)
}
