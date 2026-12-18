package redis

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/db3ai/framework-go/cache"
	"github.com/db3ai/framework-go/cache/internal/cachetest"
)

// TestSharedRedisCacheInvalidation checks acknowledgement and publication across two stores.
func TestSharedRedisCacheInvalidation(t *testing.T) {
	options := cache.RedisOptions{URL: fixtureURL(t), Namespace: "db3_invalidation_" + revision(), AllowInFlightWrites: true}
	primary, err := OpenConfigured(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	ownFixture(t, primary)
	peer, err := OpenConfigured(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	ownFixture(t, peer)
	cachetest.Invalidation(t, primary, peer)
}

// TestSharedRedisValuePolicy exercises the public Redis store with the portable cache policy.
func TestSharedRedisValuePolicy(t *testing.T) {
	endpoint := fixtureURL(t)
	cachetest.ValuePolicy(t, func(ttl time.Duration) cache.Store {
		store, err := Open(t.Context(), Options{URL: endpoint, Namespace: "db3_policy_" + revision(), DefaultTTL: ttl})
		if err != nil {
			t.Fatal(err)
		}
		ownFixture(t, store)
		return store
	})
}

// TestSharedRedisCache runs the portable Redis cache cases against real infrastructure.
func TestSharedRedisCache(t *testing.T) {
	endpoint := fixtureURL(t)
	directory := os.Getenv("DB3_CONTRACTS_DIR")
	if directory == "" {
		t.Fatal("set DB3_CONTRACTS_DIR to the shared contract fixtures directory")
	}
	content, err := os.ReadFile(filepath.Join(directory, "fixtures", "cache-redis-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Operations []struct {
			Op         string
			Store      string
			Key        string
			Value      json.RawMessage
			Hit        bool
			TTLMS      *int64
			DurationMS int64
		}
	}
	if err := json.Unmarshal(content, &fixture); err != nil {
		t.Fatal(err)
	}
	namespace := "db3_test_" + revision()
	stores := make(map[string]cache.Store, 3)
	for name, prefix := range map[string]string{"primary": namespace, "peer": namespace, "other": namespace + "_other"} {
		options := cache.RedisOptions{URL: endpoint, Namespace: prefix, ClearBatchSize: 1}
		if name == "primary" {
			options.URL = "\ufeff" + endpoint + "\u2029"
			options.Namespace = "\ufeff" + prefix + "\u2029"
		}
		store, err := cache.Open(t.Context(), cache.Config{Default: "shared", Stores: map[string]cache.StoreConfig{
			"shared": {Redis: &options},
		}}, OpenConfigured)
		if err != nil {
			t.Fatal(err)
		}
		ownFixture(t, store)
		stores[name] = store
	}
	for _, operation := range fixture.Operations {
		store := stores[operation.Store]
		switch operation.Op {
		case "wait":
			time.Sleep(time.Duration(operation.DurationMS) * time.Millisecond)
		case "set":
			var ttl *time.Duration
			if operation.TTLMS != nil {
				duration := time.Duration(*operation.TTLMS) * time.Millisecond
				ttl = &duration
			}
			if err := store.Set(operation.Key, operation.Value, ttl); err != nil {
				t.Fatal(err)
			}
		case "get":
			value, hit, err := store.Get(operation.Key)
			if err != nil || hit != operation.Hit || !bytes.Equal(value, operation.Value) {
				t.Fatalf("%s/%s = %s, %t, %v", operation.Store, operation.Key, value, hit, err)
			}
		case "forget":
			if err := store.Forget(operation.Key); err != nil {
				t.Fatal(err)
			}
		case "clear":
			if err := store.Clear(); err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatalf("unknown cache operation %q", operation.Op)
		}
	}
	cachetest.VerifyLargeValue(t, stores["primary"], stores["peer"])
}

// TestConfiguredRedisValueLimit preserves an application's explicit byte limit through the named adapter.
func TestConfiguredRedisValueLimit(t *testing.T) {
	endpoint := fixtureURL(t)
	_, _, limit := cachetest.LargeValue(t)
	options := cache.RedisOptions{URL: endpoint, Namespace: "db3_limit_" + revision(), MaxValueBytes: limit}
	store, err := cache.Open(t.Context(), cache.Config{Default: "shared", Stores: map[string]cache.StoreConfig{
		"shared": {Redis: &options},
	}}, OpenConfigured)
	if err != nil {
		t.Fatal(err)
	}
	ownFixture(t, store)
	cachetest.VerifyValueLimit(t, store)
}

// TestSharedRedisFailurePolicy compares connection and command errors using the portable cases.
func TestSharedRedisFailurePolicy(t *testing.T) {
	if os.Getenv("DB3_TEST_CACHE_DISCONNECTED_URL") == "" {
		t.Skip("use the shared Redis failure-policy test runner")
	}
	content, err := os.ReadFile(filepath.Join(os.Getenv("DB3_CONTRACTS_DIR"), "fixtures", "cache-redis-failures-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Key                 string
		Value               json.RawMessage
		ConnectionTimeoutMS int
		Policies            []struct {
			Name              string
			Connect           bool
			Commands          bool
			ConnectionRejects bool
			CommandRejects    bool
		}
	}
	if err := json.Unmarshal(content, &fixture); err != nil {
		t.Fatal(err)
	}
	for _, endpoint := range []struct {
		name, environment string
	}{{"connection", "DB3_TEST_CACHE_DISCONNECTED_URL"}, {"command", "DB3_TEST_CACHE_FORBIDDEN_URL"}} {
		value := os.Getenv(endpoint.environment)
		parsed, err := url.Parse(value)
		if err != nil || parsed.Scheme != "redis" || (parsed.Hostname() != "localhost" && !net.ParseIP(parsed.Hostname()).IsLoopback()) {
			t.Fatal("the fixture requires a disposable loopback endpoint")
		}
		for _, policy := range fixture.Policies {
			t.Run(endpoint.name+"/"+policy.Name, func(t *testing.T) {
				reject := policy.CommandRejects
				if endpoint.name == "connection" {
					reject = policy.ConnectionRejects
				}
				store, err := cache.Open(t.Context(), cache.Config{Default: "shared", Stores: map[string]cache.StoreConfig{
					"shared": {Redis: &cache.RedisOptions{URL: value, Namespace: "db3_policy_" + revision(),
						ConnectTimeout:      time.Duration(fixture.ConnectionTimeoutMS) * time.Millisecond,
						Failures:            &cache.RedisFailurePolicy{ThrowOnConnectError: policy.Connect, ThrowOnErrors: policy.Commands},
						AllowInFlightWrites: true}},
				}}, OpenConfigured)
				if err != nil {
					t.Fatal(err)
				}
				ownFixture(t, store)
				if _, hit, err := store.Get(fixture.Key); hit || err != nil {
					t.Fatalf("failed read must yield a miss: hit=%t error=%v", hit, err)
				}
				if err := store.Set(fixture.Key, fixture.Value, nil); (err != nil) != reject {
					t.Fatalf("unexpected write result: %v", err)
				}
				calls := 0
				got, err := store.GetOrSet(t.Context(), fixture.Key, func(context.Context) (json.RawMessage, error) {
					calls++
					return fixture.Value, nil
				}, cache.LoadOptions{})
				if calls != 1 || (err != nil) != reject || (!reject && !bytes.Equal(got, fixture.Value)) {
					t.Fatalf("unexpected cache-through result: calls=%d value=%q error=%v", calls, got, err)
				}
				if acknowledged, err := cache.Forget(store, fixture.Key); acknowledged != !reject || (err != nil) != reject {
					t.Fatalf("unexpected forget result: %t, %v", acknowledged, err)
				}
				sourceErr := errors.New("fixture source error")
				if _, err := store.GetOrSet(t.Context(), fixture.Key, func(context.Context) (json.RawMessage, error) {
					return nil, sourceErr
				}, cache.LoadOptions{}); !errors.Is(err, sourceErr) {
					t.Fatalf("source error was lost: %v", err)
				}
				if err := store.Set(fixture.Key, json.RawMessage("invalid JSON"), nil); err == nil {
					t.Fatal("the failure policy suppressed local validation")
				}
				if err := store.Clear(); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

// TestConcurrentMissesKeepAnOwnedLoader verifies that a cancelled caller leaves
// the shared load running and another caller can observe its eventual result.
func TestConcurrentMissesKeepAnOwnedLoader(t *testing.T) {
	store := openFixture(t, fixtureURL(t), "db3_test_"+revision())
	first, cancelFirst := context.WithCancel(t.Context())
	defer cancelFirst()
	started, release, result := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		_, err := store.GetOrSet(first, "count", func(ctx context.Context) (json.RawMessage, error) {
			close(started)
			select {
			case <-release:
				return json.RawMessage(`1`), nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}, cache.LoadOptions{})
		result <- err
	}()
	select {
	case <-started:
	case err := <-result:
		t.Fatalf("loader did not start: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("loader did not start")
	}
	cancelFirst()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("first waiter returned %v", err)
	}
	// A joined wait expires while the original loader is still running.
	unexpectedLoader := func(context.Context) (json.RawMessage, error) {
		return nil, errors.New("the shared loader was called twice")
	}
	second, cancelSecond := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancelSecond()
	if _, err := store.GetOrSet(second, "count", unexpectedLoader, cache.LoadOptions{}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second waiter returned %v", err)
	}
	close(release)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	value, err := store.GetOrSet(ctx, "count", unexpectedLoader, cache.LoadOptions{})
	if err != nil || string(value) != "1" {
		t.Fatalf("shared loader returned %s, %v", value, err)
	}
}

// TestRemoteInvalidationFencesLoad proves another process's mutation detaches
// existing loaders and resists stale writeback even after a key is recreated.
func TestRemoteInvalidationFencesLoad(t *testing.T) {
	endpoint := fixtureURL(t)
	for _, mutation := range []string{"forget", "clear", "replace"} {
		t.Run(mutation, func(t *testing.T) {
			namespace := "db3_test_" + revision()
			primary := openFixture(t, endpoint, namespace)
			peer := openFixture(t, endpoint, namespace)
			other := openFixture(t, endpoint, namespace+":nested")
			if err := other.Set("count", json.RawMessage(`"keep"`), nil); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			started, release := make(chan struct{}), make(chan struct{})
			finished := make(chan error, 1)
			go func() {
				value, err := primary.GetOrSet(ctx, "count", func(ctx context.Context) (json.RawMessage, error) {
					close(started)
					select {
					case <-release:
						return json.RawMessage(`1`), nil
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}, cache.LoadOptions{})
				if err == nil && string(value) != "1" {
					err = errors.New("the original waiter did not get its own result")
				}
				finished <- err
			}()
			select {
			case <-started:
			case err := <-finished:
				t.Fatalf("loader did not start: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			var err error
			switch mutation {
			case "forget":
				err = peer.Forget("count")
			case "clear":
				err = peer.Clear()
			case "replace":
				err = peer.Set("count", json.RawMessage(`2`), nil)
			}
			if err != nil {
				t.Fatal(err)
			}
			value, err := primary.GetOrSet(ctx, "count", func(context.Context) (json.RawMessage, error) {
				return json.RawMessage(`2`), nil
			}, cache.LoadOptions{})
			if err != nil || string(value) != "2" {
				t.Fatalf("new caller received %s, %v", value, err)
			}
			close(release)
			if err := <-finished; err != nil {
				t.Fatal(err)
			}
			value, hit, err := peer.Get("count")
			if err != nil || !hit || string(value) != "2" {
				t.Fatalf("older load replaced %s, %t, %v", value, hit, err)
			}
			value, hit, err = other.Get("count")
			if err != nil || !hit || string(value) != `"keep"` {
				t.Fatalf("nested namespace changed: %s, %t, %v", value, hit, err)
			}
		})
	}
}

// fixtureURL only accepts an explicitly selected loopback test service.
func fixtureURL(t *testing.T) string {
	t.Helper()
	value := os.Getenv("DB3_TEST_REDIS_URL")
	if value == "" {
		t.Skip("set DB3_TEST_REDIS_URL to test against disposable Redis or Valkey")
	}
	endpoint, err := url.Parse(value)
	if err != nil || endpoint.Scheme != "redis" || (endpoint.Hostname() != "localhost" && !net.ParseIP(endpoint.Hostname()).IsLoopback()) {
		t.Fatal("the fixture requires a disposable loopback Redis or Valkey URL")
	}
	return value
}

// openFixture owns namespace cleanup and releases the pool after each test.
func openFixture(t *testing.T, url, namespace string) *Store {
	t.Helper()
	store, err := Open(t.Context(), Options{URL: url, Namespace: namespace})
	if err != nil {
		t.Fatal(err)
	}
	ownFixture(t, store)
	return store
}

// ownFixture clears the disposable namespace and closes its connections.
func ownFixture(t *testing.T, store cache.Store) {
	t.Helper()
	t.Cleanup(func() {
		if err := store.Clear(); err != nil {
			t.Error(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := store.Close(ctx); err != nil {
			t.Error(err)
		}
	})
}
