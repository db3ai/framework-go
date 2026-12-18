// Package redis provides the opt-in db3 Redis and Valkey durable queue driver.
package redis

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/gomodule/redigo/redis"
)

// ErrClosed indicates the driver has been closed by its host.
var ErrClosed = errors.New("Redis queue is closed")

// ErrUnavailable indicates that the driver could not complete a Redis operation.
var ErrUnavailable = errors.New("Redis queue is unavailable")

const maxJobBytes = 256 << 10

var (
	pushOperation           = redis.NewScript(5, pushScript)
	claimOperation          = redis.NewScript(5, claimScript)
	touchOperation          = redis.NewScript(2, touchScript)
	releaseOperation        = redis.NewScript(4, releaseScript)
	settleOperation         = redis.NewScript(6, settleScript)
	settleChainOperation    = redis.NewScript(9, settleScript)
	cancelOperation         = redis.NewScript(5, cancelScript)
	cancelRecordedOperation = redis.NewScript(6, cancelRecordedScript)
	inspectOperation        = redis.NewScript(2, inspectScript)
)

// Push stores a job and signals blocked workers on the same Redis operation.
// CreatedAt permits an explicit schedule origin. A zero value uses the current time.
func (driver *Driver) Push(ctx context.Context, name string, payload Envelope, delay time.Duration, createdAt time.Time) (string, error) {
	stored, availableAt, err := dispatchRecord(name, payload, delay, createdAt)
	if err != nil {
		return "", err
	}
	return redis.String(driver.script(ctx, pushOperation, driver.key("ids"), driver.key("jobs"),
		driver.queueKey(name, "ready"), driver.queueKey(name, "delayed"), driver.key("wake"),
		stored, delay.Seconds(), availableAt, name))
}

// dispatchRecord prepares the same stored envelope for dispatch and chain promotion.
func dispatchRecord(name string, payload Envelope, delay time.Duration, createdAt time.Time) ([]byte, float64, error) {
	if !validLabel(name) || !validLabel(payload.Job) || delay < 0 || delay > 365*24*time.Hour {
		return nil, 0, errors.New("invalid Redis queue dispatch")
	}
	if payload.DisplayName == "" {
		payload.DisplayName = payload.Job
	}
	if payload.UUID == "" {
		payload.UUID = queueUUID()
	}
	if payload.MaxTries == 0 {
		payload.MaxTries = 3
	}
	if payload.MaxTries < 1 {
		return nil, 0, errors.New("invalid Redis queue attempt limit")
	}
	if payload.Data == nil {
		payload.Data = json.RawMessage(`{}`)
	}
	if createdAt.IsZero() {
		createdAt = time.Now()
	}
	seconds := float64(createdAt.UnixMilli()) / 1000
	encoded, err := json.Marshal(payload)
	if err != nil || len(encoded) > maxJobBytes {
		return nil, 0, errors.New("Redis queue payload must be JSON within its size limit")
	}
	availableAt := seconds + delay.Seconds()
	stored, err := json.Marshal(record{Queue: name, Payload: encoded, CreatedAt: seconds, AvailableAt: availableAt})
	if err != nil {
		return nil, 0, errors.New("invalid Redis queue scheduling data")
	}
	return stored, availableAt, nil
}

// Claim leases one ready or expired job atomically. A nil result means no work was available.
func (driver *Driver) Claim(ctx context.Context, name string, duration time.Duration) (*Job, error) {
	if !validLabel(name) || duration <= 0 || duration > 24*time.Hour {
		return nil, errors.New("invalid Redis queue claim")
	}
	token := rand.Text()
	reply, err := redis.Values(driver.script(ctx, claimOperation,
		driver.queueKey(name, "ready"), driver.queueKey(name, "delayed"), driver.queueKey(name, "reserved"),
		driver.key("jobs"), driver.key("claims"), token, duration.Seconds()))
	if errors.Is(err, redis.ErrNil) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var job Job
	var raw []byte
	if _, err := redis.Scan(reply, &job.ID, &raw, &job.Attempts); err != nil || job.ID == "" || job.Attempts <= 0 {
		return nil, ErrUnavailable
	}
	var stored record
	if json.Unmarshal(raw, &stored) != nil || stored.Queue != name || json.Unmarshal(stored.Payload, &job.Payload) != nil || job.Payload.Job == "" {
		return nil, errors.New("stored Redis queue job is invalid")
	}
	job.Queue = name
	job.lease = lease{id: job.ID, queue: name, token: token, payload: stored.Payload}
	return &job, nil
}

// Renew extends a live reservation and reports whether the caller still owns it.
func (driver *Driver) Renew(ctx context.Context, job Job, duration time.Duration) (bool, error) {
	if duration <= 0 || duration > 24*time.Hour {
		return false, errors.New("invalid Redis queue lease duration")
	}
	return driver.transition(ctx, job.lease, touchOperation, nil, duration.Seconds())
}

// Release schedules another attempt without refunding the attempt just made.
func (driver *Driver) Release(ctx context.Context, job Job, delay time.Duration) (bool, error) {
	return driver.reschedule(ctx, job.lease, delay, 0)
}

// Defer returns a job to the queue without charging the current attempt.
func (driver *Driver) Defer(ctx context.Context, job Job, delay time.Duration) (bool, error) {
	return driver.reschedule(ctx, job.lease, delay, 1)
}

// Complete consumes a job whose reservation is still owned by this attempt.
func (driver *Driver) Complete(ctx context.Context, job Job) (bool, error) {
	return driver.settle(ctx, job.lease, "", nil, 0, nil)
}

// CompleteWithResult publishes a bounded JSON receipt only while the same attempt owns the job.
func (driver *Driver) CompleteWithResult(ctx context.Context, job Job, result json.RawMessage, ttl time.Duration) (bool, error) {
	if result == nil {
		return false, errors.New("a Redis job result requires bounded JSON and a positive lifetime")
	}
	return driver.completeDelivery(ctx, job, nil, Result{Value: result, TTL: ttl})
}

// completeDelivery commits the retained result and the prepared successor under the parent's lease.
func (driver *Driver) completeDelivery(ctx context.Context, job Job, successor []byte, result Result) (bool, error) {
	if result.Value != nil && (len(result.Value) > maxJobBytes || !json.Valid(result.Value) || result.TTL < time.Millisecond) {
		return false, errors.New("a Redis job result requires bounded JSON and a positive lifetime")
	}
	return driver.settle(ctx, job.lease, "", result.Value, result.TTL, successor)
}

// Fail stores a terminal exception and the original submitted payload.
func (driver *Driver) Fail(ctx context.Context, job Job, reason string) (bool, error) {
	if job.lease.token == "" {
		return false, nil
	}
	failure := struct {
		ID         string          `json:"id"`
		Connection string          `json:"connection"`
		Queue      string          `json:"queue"`
		Payload    json.RawMessage `json:"payload"`
		Exception  string          `json:"exception"`
		FailedAt   time.Time       `json:"failedAt"`
	}{job.lease.id, "redis", job.lease.queue, job.lease.payload, reason, time.Now().UTC()}
	encoded, err := json.Marshal(failure)
	if err != nil {
		return false, errors.New("invalid Redis queue failure record")
	}
	return driver.settle(ctx, job.lease, string(encoded), nil, 0, nil)
}

// settle applies one terminal transition, including any result and eligible successor.
func (driver *Driver) settle(ctx context.Context, claim lease, failure string, result json.RawMessage, ttl time.Duration, successor []byte) (bool, error) {
	keys := []any{driver.key("jobs"), driver.key("failed"), driver.key("result:" + claim.id), driver.key("results")}
	if successor == nil {
		return driver.transition(ctx, claim, settleOperation, keys, failure, string(result), ttl.Milliseconds())
	}
	keys = append(keys, driver.key("ids"), driver.queueKey(claim.queue, "ready"), driver.key("wake"))
	reply, err := driver.transitionReply(ctx, claim, settleChainOperation, keys,
		failure, string(result), ttl.Milliseconds(), successor, claim.queue)
	if err != nil || reply == int64(0) {
		return false, err
	}
	id, err := redis.String(reply, nil)
	return id != "", err
}

// reschedule writes the future score and wake hint as one transition of the same lease.
func (driver *Driver) reschedule(ctx context.Context, claim lease, delay time.Duration, credit int) (bool, error) {
	if delay < 0 || delay > 365*24*time.Hour {
		return false, errors.New("invalid Redis queue retry delay")
	}
	return driver.transition(ctx, claim, releaseOperation,
		[]any{driver.queueKey(claim.queue, "delayed"), driver.key("wake")}, delay.Seconds(), credit, claim.queue)
}

// transition ties all side effects to the original queue, ID and live token.
func (driver *Driver) transition(ctx context.Context, claim lease, operation *redis.Script, keys []any, args ...any) (bool, error) {
	return redis.Bool(driver.transitionReply(ctx, claim, operation, keys, args...))
}

// transitionReply binds a script to the original lease and returns its protocol reply.
func (driver *Driver) transitionReply(ctx context.Context, claim lease, operation *redis.Script, keys []any, args ...any) (any, error) {
	if claim.token == "" {
		return int64(0), nil
	}
	params := []any{driver.key("claims"), driver.queueKey(claim.queue, "reserved")}
	params = append(params, keys...)
	params = append(params, claim.id, claim.token)
	return driver.script(ctx, operation, append(params, args...)...)
}

// key prefixes namespace-global queue keys consistently with the TypeScript driver.
func (driver *Driver) key(suffix string) string { return driver.prefix + ":" + suffix }

// queueKey addresses one named queue inside the driver's selected namespace.
func (driver *Driver) queueKey(name, state string) string {
	return driver.prefix + ":queues:" + name + ":" + state
}

// validLabel rejects malformed names before building a Redis key or job envelope.
func validLabel(value string) bool {
	return value != "" && len(value) <= 240 && strings.TrimSpace(value) == value && !strings.ContainsRune(value, 0)
}

// queueUUID creates the same opaque UUID shape used for TypeScript dispatches.
func queueUUID() string {
	var id [16]byte
	rand.Read(id[:])
	id[6] = id[6]&0x0f | 0x40
	id[8] = id[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", id[:4], id[4:6], id[6:8], id[8:10], id[10:])
}
