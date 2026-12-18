package ai

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/db3ai/framework-go/db"
)

const providerWindowSchema = `CREATE TABLE IF NOT EXISTS db3_ai_provider_windows (
	bucket_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
	capacity TEXT CHARACTER SET utf8mb4 NULL
) ENGINE=InnoDB`

const providerLeaseSchema = `CREATE TABLE IF NOT EXISTS db3_ai_provider_leases (
	id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
	bucket_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
	estimated_tokens BIGINT UNSIGNED NOT NULL,
	expires_at_ms BIGINT UNSIGNED NOT NULL,
	KEY provider_lease_expiry (bucket_key,expires_at_ms)
) ENGINE=InnoDB`

// ProviderRateLimiter coordinates HTTP capacity across processes sharing the same
// MariaDB schema and application-defined provider account scope.
type ProviderRateLimiter struct {
	pool  *sql.DB
	scope string
}

// NewProviderRateLimiter selects a stable, non-secret provider account scope.
// The host installs Migrations before using the limiter. Different accounts
// sharing a database require distinct scopes.
func NewProviderRateLimiter(pool *sql.DB, scope string) (*ProviderRateLimiter, error) {
	scope = strings.TrimSpace(scope)
	if pool == nil || len(scope) == 0 || len(scope) > 255 || strings.ContainsRune(scope, 0) {
		return nil, errors.New("AI provider rate limits require a database and a bounded account scope")
	}
	return &ProviderRateLimiter{pool: pool, scope: scope}, nil
}

// ProviderCapacityDeferred means this attempt was held locally before HTTP dispatch.
// RetryAfter is a database-clock delay suitable for queue deferral.
type ProviderCapacityDeferred struct {
	RetryAfter time.Duration
}

// Error supplies a request-safe diagnostic without account or model details.
func (*ProviderCapacityDeferred) Error() string {
	return "AI provider capacity is temporarily reserved"
}

// providerWindow stores one request, token or project token dimension.
type providerWindow struct {
	Limit     *uint64 `json:"limit"`
	Remaining *uint64 `json:"remaining"`
	ResetAt   *uint64 `json:"resetAt"`
	// DefaultSource is stored on the requests dimension of buckets with a local policy.
	DefaultSource string `json:"defaultSource,omitempty"`
}

// available uses a reported maximum only after its provider reset has elapsed.
func (window providerWindow) available(now uint64) *uint64 {
	if window.Remaining != nil && window.Limit != nil && window.ResetAt != nil && *window.ResetAt <= now {
		return window.Limit
	}
	return window.Remaining
}

// wait returns the provider reset rounded up to seconds, with a fallback for omitted reset headers.
func (window providerWindow) wait(now uint64) time.Duration {
	if window.ResetAt == nil {
		return time.Minute
	}
	if *window.ResetAt <= now {
		return time.Second
	}
	const maxWholeSeconds = uint64((1<<63 - 1) / time.Second)
	return time.Duration(min((*window.ResetAt-now-1)/1000+1, maxWholeSeconds)) * time.Second
}

// providerCapacity keeps the wire order shared by the native editions.
type providerCapacity [3]providerWindow

// delay returns the latest blocking dimension. An empty bucket learns from one call at a time.
func (capacity providerCapacity) delay(now, requests, reserved, estimated uint64) time.Duration {
	var delay time.Duration
	if capacity[0].Remaining == nil && requests > 0 {
		delay = time.Second
	}
	for index, projected := range [...]uint64{requests + 1, reserved + estimated, reserved + estimated} {
		available := capacity[index].available(now)
		if (index == 0 || estimated > 0) && available != nil && projected > *available {
			delay = max(delay, capacity[index].wait(now))
		}
	}
	return delay
}

// providerTextTokens estimates capacity from dialogue and tool arguments. Image
// bytes and provider file contents are accounted for by the provider's observed limits.
func providerTextTokens(request Request) uint64 {
	var length uint64
	if request.OutputSchema != nil {
		length += uint64(len(request.OutputSchema.Schema))
	}
	for _, message := range request.Messages {
		length += uint64(len(message.Text))
		for _, part := range message.Parts {
			length += uint64(len(part.Text))
		}
		for _, call := range message.Calls {
			length += uint64(len(call.Argument))
		}
	}
	return max(1, (length+3)/4)
}

// providerLease retains the policy and token estimate for one reservation.
type providerLease struct {
	limiter *ProviderRateLimiter
	key     string
	id      string
	policy  providerCapacityDefault
	tokens  uint64
}

// acquire makes admission and its reservation atomic under the bucket row lock.
func (limiter *ProviderRateLimiter) acquire(ctx context.Context, provider, endpoint, model string, estimated uint64) (*providerLease, error) {
	digest := sha256.Sum256([]byte(limiter.scope + "\x00" + endpoint + "\x00" + model))
	key := hex.EncodeToString(digest[:])
	tx, err := limiter.pool.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `INSERT INTO db3_ai_provider_windows (bucket_key) VALUES (?)
		ON DUPLICATE KEY UPDATE bucket_key=bucket_key`, key); err != nil {
		return nil, err
	}
	capacity, now, err := lockProviderWindow(ctx, tx, key)
	if err != nil {
		return nil, err
	}
	policy := defaultProviderCapacity(provider, endpoint, model)
	if capacity.applyDefaults(policy, now) {
		if err := saveProviderWindow(ctx, tx, key, capacity); err != nil {
			return nil, err
		}
	}
	var requests, reserved uint64
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*),COALESCE(SUM(estimated_tokens),0)
		FROM db3_ai_provider_leases WHERE bucket_key=? AND expires_at_ms>?`, key, now).Scan(&requests, &reserved); err != nil {
		return nil, err
	}
	if delay := capacity.delay(now, requests, reserved, estimated); delay > 0 {
		return nil, &ProviderCapacityDeferred{RetryAfter: delay}
	}
	id, err := db.NewID()
	if err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO db3_ai_provider_leases (id,bucket_key,estimated_tokens,expires_at_ms)
		VALUES (?,?,?,?)`, id, key, estimated, now+600_000); err != nil {
		return nil, err
	}
	return &providerLease{limiter: limiter, key: key, id: id, policy: policy, tokens: estimated}, tx.Commit()
}

// providerCapacityDefault is the versioned local policy for one provider endpoint and model.
type providerCapacityDefault struct {
	source string
	limits [2]uint64
}

// defaultProviderCapacity matches the image quotas supported by the TypeScript edition.
func defaultProviderCapacity(provider, endpoint, model string) providerCapacityDefault {
	if provider == "openai" && endpoint == "images" {
		switch {
		case model == "gpt-image-2.5-flare" || strings.HasPrefix(model, "gpt-image-2.5-flare-"):
			return providerCapacityDefault{source: "local:gpt-image-2.5-flare:100-per-minute", limits: [2]uint64{100, 0}}
		case model == "gpt-image-2" || strings.HasPrefix(model, "gpt-image-2-"):
			return providerCapacityDefault{source: "openai:gpt-image-2:tier-1", limits: [2]uint64{5, 100_000}}
		}
	}
	return providerCapacityDefault{}
}

// applyDefaults initializes unknown quota fields and retires values from older local policy versions.
func (capacity *providerCapacity) applyDefaults(policy providerCapacityDefault, now uint64) bool {
	if policy.source == "" {
		return false
	}
	previous := capacity[0].DefaultSource
	policyChanged := previous != policy.source
	changed := policyChanged
	for index, limit := range policy.limits {
		if limit == 0 {
			continue
		}
		window := &capacity[index]
		if previous != "" && policyChanged {
			*window = providerWindow{}
		}
		if window.Limit == nil {
			window.Limit, changed = &limit, true
		}
		if window.Remaining == nil {
			window.Remaining, changed = &limit, true
		}
		if window.ResetAt == nil {
			reset := now + 60_000
			window.ResetAt, changed = &reset, true
		}
	}
	capacity[0].DefaultSource = policy.source
	return changed
}

// saveProviderWindow replaces the shared bucket while its row lock is held.
func saveProviderWindow(ctx context.Context, tx *sql.Tx, key string, capacity providerCapacity) error {
	raw, err := json.Marshal(capacity)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, "UPDATE db3_ai_provider_windows SET capacity=? WHERE bucket_key=?", raw, key)
	return err
}

// lockProviderWindow reads state and database time under the bucket's exclusive lock.
func lockProviderWindow(ctx context.Context, tx *sql.Tx, key string) (providerCapacity, uint64, error) {
	var raw []byte
	var now uint64
	var capacity providerCapacity
	err := tx.QueryRowContext(ctx, `SELECT capacity,CAST(FLOOR(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000) AS UNSIGNED)
		FROM db3_ai_provider_windows WHERE bucket_key=? FOR UPDATE`, key).Scan(&raw, &now)
	if err == nil && raw != nil {
		err = json.Unmarshal(raw, &capacity)
	}
	return capacity, now, err
}

// observe settles at response headers, before stream consumption or a nested tool call.
// A bounded cleanup context also releases capacity after caller cancellation.
func (lease *providerLease) observe(ctx context.Context, responseReceived bool, observation *providerRateLimitObservation) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	if err := lease.settle(cleanup, responseReceived, observation); err != nil {
		slog.WarnContext(cleanup, "AI provider rate-limit bookkeeping did not settle")
	}
}

// settle commits the observed capacity and lease release together so another process sees neither or both.
func (lease *providerLease) settle(ctx context.Context, responseReceived bool, observation *providerRateLimitObservation) error {
	tx, err := lease.limiter.pool.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	capacity, now, err := lockProviderWindow(ctx, tx, lease.key)
	if err != nil {
		return err
	}
	removed, err := tx.ExecContext(ctx, "DELETE FROM db3_ai_provider_leases WHERE id=? AND bucket_key=? AND expires_at_ms>?", lease.id, lease.key, now)
	if err != nil {
		return err
	}
	count, err := removed.RowsAffected()
	if err != nil {
		return err
	}
	if count == 1 && responseReceived && capacity.observe(observation, lease.policy, lease.tokens, now) {
		if err := saveProviderWindow(ctx, tx, lease.key, capacity); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM db3_ai_provider_leases WHERE bucket_key=? AND expires_at_ms<=?", lease.key, now); err != nil {
		return err
	}
	return tx.Commit()
}

// observe merges reported fields and consumes local capacity for omitted remaining counts.
func (capacity *providerCapacity) observe(observation *providerRateLimitObservation, policy providerCapacityDefault, estimated, now uint64) bool {
	changed := capacity.applyDefaults(policy, now)
	for index := range capacity {
		window := &capacity[index]
		var quota providerQuotaObservation
		if observation != nil {
			quota = observation.dimensions[index]
		}
		if quota.limit != nil {
			window.Limit, changed = quota.limit, true
		}
		if quota.reset != nil {
			reset := now + *quota.reset
			window.ResetAt, changed = &reset, true
		}
		if quota.remaining != nil {
			window.Remaining, changed = quota.remaining, true
		} else if index < len(policy.limits) && policy.limits[index] != 0 {
			needed := [...]uint64{1, estimated}[index]
			if needed > 0 {
				available := *window.available(now)
				remaining := available - min(available, needed)
				window.Remaining, changed = &remaining, true
				if *window.ResetAt <= now {
					reset := now + 60_000
					window.ResetAt = &reset
				}
			}
		}
	}
	return changed
}

// capacityCount treats missing, negative and malformed quota counts as unreported.
func capacityCount(raw string) *uint64 {
	value, err := strconv.ParseUint(strings.TrimSpace(raw), 10, 64)
	if err != nil {
		return nil
	}
	return &value
}
