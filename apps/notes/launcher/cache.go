package launcher

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/db3ai/framework-go/cache"
)

// RedisCacheFactory opens the optional shared cache configured for Notes.
type RedisCacheFactory func(ctx context.Context, url, namespace string) (cache.Store, error)

// openCountCache resolves the app-owned store selection without opening dormant providers.
func openCountCache(ctx context.Context, factory RedisCacheFactory) (cache.Store, error) {
	endpoint := strings.TrimSpace(os.Getenv("DB3_NOTES_CACHE_URL"))
	namespace := strings.TrimSpace(os.Getenv("DB3_NOTES_CACHE_NAMESPACE"))
	selected := strings.TrimSpace(os.Getenv("DB3_NOTES_CACHE_STORE"))
	if selected == "" {
		selected = "memory"
		if endpoint != "" || namespace != "" {
			selected = "shared"
		}
	}
	config := cache.Config{Default: selected, Stores: make(map[string]cache.StoreConfig, 1)}
	if selected == "memory" {
		clone := strings.TrimSpace(os.Getenv("DB3_NOTES_CACHE_CLONE"))
		if clone != "" && clone != "true" && clone != "false" {
			return nil, errors.New("DB3_NOTES_CACHE_CLONE must be true or false")
		}
		config.Stores["memory"] = cache.StoreConfig{Memory: &cache.MemoryOptions{
			DefaultTTL: 30 * time.Second, MaxValueBytes: 64, ShareValues: clone == "false",
			AllowInFlightWrites: true,
		}}
		return cache.Open(ctx, config, nil)
	}
	if selected != "shared" {
		return nil, errors.New("DB3_NOTES_CACHE_STORE must be memory or shared")
	}
	if endpoint == "" || !validCacheNamespace(namespace) {
		return nil, errors.New("the Notes cache requires a URL and a namespace of 1 to 200 letters, digits, underscores or hyphens")
	}
	parsed, err := url.Parse(endpoint)
	if err != nil || (parsed.Scheme != "redis" && parsed.Scheme != "rediss") ||
		parsed.Hostname() == "" || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" {
		return nil, errors.New("the Notes cache requires a Redis connection URL")
	}
	config.Stores["shared"] = cache.StoreConfig{Redis: &cache.RedisOptions{
		URL: endpoint, Namespace: namespace, DefaultTTL: 30 * time.Second, ConnectTimeout: 2 * time.Second,
	}}
	var openRedis cache.RedisOpener
	if factory != nil {
		openRedis = func(ctx context.Context, options cache.RedisOptions) (cache.Store, error) {
			return factory(ctx, options.URL, options.Namespace)
		}
	}
	return cache.Open(ctx, config, openRedis)
}

// forgetConsoleCache acknowledges removal of one key from the selected Notes store.
func forgetConsoleCache(ctx context.Context, factory RedisCacheFactory, data json.RawMessage) (_ any, operationErr error) {
	var key string
	if err := json.Unmarshal(data, &key); err != nil {
		return nil, errors.New("a nonempty cache key is required")
	}
	key, err := cache.NormalizeKey(key)
	if err != nil {
		return nil, errors.New("a nonempty cache key is required")
	}
	store, err := openCountCache(ctx, factory)
	if err != nil {
		return nil, err
	}
	defer func() {
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		operationErr = errors.Join(operationErr, store.Close(shutdown))
	}()
	return cache.Forget(store, key)
}

// validCacheNamespace selects the same unambiguous Redis ownership label in every edition.
func validCacheNamespace(value string) bool {
	if value == "" || len(value) > 200 {
		return false
	}
	for _, character := range value {
		if !strings.ContainsRune("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-", character) {
			return false
		}
	}
	return true
}
