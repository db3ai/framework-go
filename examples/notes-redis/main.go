// The Redis-enabled executable runs Notes with shared caching and preview workers.
package main

import (
	"context"
	"errors"
	"log"
	"os"
	"strings"
	"time"

	"github.com/db3ai/framework-go/apps/notes/launcher"
	"github.com/db3ai/framework-go/cache"
	"github.com/db3ai/framework-go/cache/redis"
)

// main starts the existing Notes app with its additional Redis providers.
func main() {
	if err := launcher.RunWithDrivers(launcher.Drivers{RedisCache: openRedis, RedisPreview: openPreviews}); err != nil {
		log.Fatal(err)
	}
}

// openRedis chooses the same projection TTL and size budget as local Notes.
func openRedis(ctx context.Context, url, namespace string) (cache.Store, error) {
	options := redis.Options{URL: url, Namespace: namespace, DefaultTTL: 30 * time.Second, MaxValueBytes: 64, AllowInFlightWrites: true}
	switch strings.TrimSpace(os.Getenv("DB3_NOTES_CACHE_FAILURE")) {
	case "":
	case "bypass":
		options.Failures = &cache.RedisFailurePolicy{}
	case "strict":
		options.Failures = &cache.RedisFailurePolicy{ThrowOnConnectError: true, ThrowOnErrors: true}
	default:
		return nil, errors.New("DB3_NOTES_CACHE_FAILURE must be bypass or strict")
	}
	return redis.Open(ctx, options)
}
