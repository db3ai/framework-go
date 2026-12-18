# Go Redis cache

Use the optional `github.com/db3ai/framework-go/cache/redis` module for a
shared `cache.Store`. Open it against a single Redis or Valkey primary with a
`redis://` or `rediss://` URL and an application-owned namespace. Supply the
URL through application secrets when it includes credentials.

```go
counts, err := redis.Open(ctx, redis.Options{
	URL:           redisURL,
	Namespace:     "notes-prod",
	DefaultTTL:    30 * time.Second,
	MaxValueBytes: 64,
})
```

Pass the store to the application after checking `err`. Authorize access
before looking up a private key. After a source write commits, call `Forget`
for that key. `Get` distinguishes JSON null from a miss. `Set` and `GetOrSet`
accept an explicit zero TTL for persistent entries. Use a short TTL for
derived data. `LoadOptions.TTLForValue` can resolve TTL from a factory result.
`RefreshThresholdForValue` can resolve the refresh threshold from a hit.
`GetOrSet` coalesces loads per process. The default checks revisions to
fence pending publications across processes. Set `AllowInFlightWrites` to
let accepted loads publish after invalidation, clearing or replacement.
`cache.Forget(counts, key)` acknowledges an absent key too. Call `Close`
after draining requests to cancel loads and return connections.

Keys trim ECMAScript whitespace before encoding. If earlier versions stored
an entry under a literal U+FEFF edge, `GetStored` and `ForgetStored` on
`*redis.Store` access its exact logical spelling in the same namespace.
Use the previously stored spelling from trusted application metadata.
[Portable key cases](../../contracts/README.md#use-portable-cache-keys)

Use `OpenConfigured` as the Redis opener for `cache.Open` with named
application settings. The URL and namespace trim ECMAScript whitespace.
Set `ClearBatchSize` to bound each clear command and a positive
`MaxValueBytes` to cap the encoded size of each JSON value.

Set `RedisOptions.Failures` to `&cache.RedisFailurePolicy{}` to connect on
demand and compute from the source during Redis failures. Set
`ThrowOnConnectError` or `ThrowOnErrors` to report failed writes according
to the [portable policy](../../contracts/README.md#redis-cache-failure-policies).
The default publication policy requires a current reservation before a
factory result can enter Redis. `AllowInFlightWrites` publishes through an
ordinary cache write and the selected failure policy.

The adapter defaults to eight pooled connections, 32 active loaders, a
two-second operation timeout and a 30-second loader deadline. Configure
server-side eviction for shared memory bounds. The
connection needs `PING`, `GET`, `SET`, `PTTL`, `EVAL`, `DEL`, `SCAN` and
`UNLINK`. The namespace owns encoded keys and the temporary revisions used
for pending loads. `Clear` incrementally unlinks only those keys.

The Redis transport compiles one external Go module for the protocol,
connection pool and TLS. The core module retains the standard-library memory
cache. [Redigo package](https://pkg.go.dev/github.com/gomodule/redigo/redis)
[Notes Redis launcher](../../examples/notes-redis/) ·
[Shared Redis cache contract](../../contracts/README.md#shared-redis-cache)
