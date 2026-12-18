package redis

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/db3ai/framework-go/cache"
	"github.com/gomodule/redigo/redis"
)

const revisionSize = 32

var errConnection = fmt.Errorf("%w: connection failed", ErrUnavailable)

// A Redis entry is an opaque revision followed by JSON. A bare revision is a
// short-lived reserved miss. Expiry, deletion, replacement and eviction each
// make a prior revision ineligible for writeback.
const readOrReserve = `
local entry = redis.call('GET', KEYS[1])
if not entry and ARGV[1] then
	entry = ARGV[1]
	redis.call('SET', KEYS[1], entry, 'PX', ARGV[2])
end
return {entry or false, redis.call('PTTL', KEYS[1])}
`

const writeCurrent = `
local entry = redis.call('GET', KEYS[1])
if not entry or string.sub(entry, 1, 32) ~= ARGV[1] then
	return 0
end
if tonumber(ARGV[3]) > 0 then
	redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])
else
	redis.call('SET', KEYS[1], ARGV[2])
end
return 1
`

// command bounds pool checkout and I/O, and redacts provider error details.
func (store *Store) command(parent context.Context, name string, args ...any) (any, error) {
	if store.ctx.Err() != nil {
		return nil, cache.ErrClosed
	}
	ctx, cancel := context.WithTimeout(parent, store.opts.Timeout)
	defer cancel()
	stop := context.AfterFunc(store.ctx, cancel)
	defer stop()
	conn, err := store.pool.GetContext(ctx)
	connected := err == nil
	if connected {
		defer conn.Close()
		var result any
		result, err = redis.DoContext(conn, ctx, name, args...)
		if err == nil {
			return result, nil
		}
	}
	if store.ctx.Err() != nil {
		return nil, cache.ErrClosed
	}
	if err := parent.Err(); err != nil {
		return nil, err
	}
	if store.opts.Failures == nil {
		return nil, ErrUnavailable
	}
	var response redis.Error
	if connected && errors.As(err, &response) {
		return nil, ErrUnavailable
	}
	return nil, errConnection
}

// readMiss applies the portable miss behavior only to Redis failures.
func (store *Store) readMiss(err error) bool {
	return store.opts.Failures != nil && errors.Is(err, ErrUnavailable)
}

// writeError preserves validation, cancellation and closed-store errors.
func (store *Store) writeError(err error) error {
	if policy := store.opts.Failures; policy != nil && errors.Is(err, ErrUnavailable) &&
		!policy.ThrowOnErrors && !(policy.ThrowOnConnectError && errors.Is(err, errConnection)) {
		return nil
	}
	return err
}

// reserve reads an entry and, in fenced mode, claims a short-lived revision for a miss.
func (store *Store) reserve(ctx context.Context, key string) ([]byte, int64, error) {
	args := []any{readOrReserve, 1, key}
	if !store.opts.AllowInFlightWrites {
		reservation := milliseconds(store.opts.LoadTimeout) + milliseconds(store.opts.Timeout)
		args = append(args, revision(), reservation)
	}
	snapshot, err := redis.Values(store.command(ctx, "EVAL", args...))
	if err != nil {
		return nil, 0, err
	}
	var entry []byte
	var remaining int64
	if _, err := redis.Scan(snapshot, &entry, &remaining); err != nil {
		return nil, 0, ErrUnavailable
	}
	return entry, remaining, nil
}

// setKey publishes validated JSON with a fresh revision and an optional expiry.
func (store *Store) setKey(ctx context.Context, key string, value json.RawMessage, ttl time.Duration) error {
	args := []any{key, append([]byte(revision()), value...)}
	if ttl > 0 {
		args = append(args, "PX", milliseconds(ttl))
	}
	_, err := store.command(ctx, "SET", args...)
	return err
}

// key applies the framework's portable key rules to an application input.
func (store *Store) key(key string) (string, error) {
	key, err := cache.NormalizeKey(key)
	if err != nil {
		return "", err
	}
	return store.storedKey(key)
}

// storedKey scopes an exact logical identity to this store's encoded namespace.
func (store *Store) storedKey(key string) (string, error) {
	if key == "" {
		return "", errors.New("cache keys must be non-empty strings")
	}
	return store.prefix + hex.EncodeToString([]byte(key)), nil
}

// decode recognizes a reserved miss and returns locally owned JSON on a hit.
func (store *Store) decode(reply any) (json.RawMessage, error) {
	entry, err := redis.Bytes(reply, nil)
	if err != nil || len(entry) < revisionSize || !validHex(string(entry[:revisionSize])) {
		return nil, ErrUnavailable
	}
	if len(entry) == revisionSize {
		return nil, nil
	}
	value := entry[revisionSize:]
	if err := store.validate(value); err != nil {
		return nil, ErrUnavailable
	}
	return value, nil
}

// validate allows valid JSON values, including null, within the configured cap.
func (store *Store) validate(value json.RawMessage) error {
	if len(value) > store.opts.MaxValueBytes || !json.Valid(value) {
		return errors.New("cache value must be JSON within the configured size limit")
	}
	return nil
}

// ttl resolves an explicit expiry or the store default before running a loader.
func (store *Store) ttl(requested *time.Duration) (time.Duration, error) {
	if requested == nil {
		return store.opts.DefaultTTL, nil
	}
	if *requested < 0 {
		return 0, errors.New("cache TTL must be non-negative")
	}
	return *requested, nil
}

// milliseconds rounds a positive duration up to Redis' millisecond precision.
func milliseconds(duration time.Duration) int64 {
	rounded := duration.Milliseconds()
	if duration%time.Millisecond != 0 {
		rounded++
	}
	return rounded
}

// revision returns a new opaque token even if Redis evicts or expires a key.
func revision() string {
	var token [revisionSize / 2]byte
	rand.Read(token[:])
	return hex.EncodeToString(token[:])
}

// validHex matches the nonempty lowercase shape used for namespace-owned keys.
func validHex(value string) bool {
	if len(value) == 0 || len(value)%2 != 0 {
		return false
	}
	for _, character := range []byte(value) {
		if (character < '0' || character > '9') && (character < 'a' || character > 'f') {
			return false
		}
	}
	return true
}
