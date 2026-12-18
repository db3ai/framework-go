// Package queue stores and processes durable, versioned jobs in MariaDB.
package queue

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/db3ai/framework-go/db"
	"github.com/go-sql-driver/mysql"
)

// ErrLeaseLost indicates that an attempt can no longer change the stored job.
var ErrLeaseLost = errors.New("job lease was lost")

// ErrIdempotencyConflict means a caller reused an acceptance key for different work.
var ErrIdempotencyConflict = errors.New("job idempotency key conflicts with an existing job")

// DefaultMaxAttempts is the retry budget for a job without an explicit limit.
const DefaultMaxAttempts = 3

// Options configures durable dispatch.
type Options struct {
	Delay          time.Duration
	MaxAttempts    int
	IdempotencyKey string
	// Backoff stores the policy for ordinary failures. Nil selects the configured default when a retry window or process policy is supplied.
	Backoff *RetryBackoff
	// RetryFor limits ordinary retry scheduling relative to accepted time. Zero omits the deadline.
	RetryFor time.Duration
	// FailOnExpiredFinalAttempt ends an abandoned final attempt without calling its handler again.
	FailOnExpiredFinalAttempt bool
	// PredecessorID holds this job until the named job in the same queue ends.
	PredecessorID string
	// Chained holds future steps until this job succeeds, in submission order.
	Chained []ChainStep
}

// Job describes stored work and excludes the private attempt token.
type Job struct {
	ID            string
	Queue         string
	Name          string
	Version       uint32
	Payload       json.RawMessage
	State         string
	Attempts      int
	MaxAttempts   int
	PredecessorID string
	// Backoff is the persisted policy when this delivery has adaptive delays.
	Backoff *RetryBackoff
	// RetryUntil is the absolute ordinary retry deadline. Zero means no deadline.
	RetryUntil time.Time
	// RetryOf identifies the retained terminal job replayed by an operator.
	RetryOf string
	// FailOnExpiredFinalAttempt is the stored policy for this delivery.
	FailOnExpiredFinalAttempt bool
	// RunID identifies the retained run for a recorded delivery.
	RunID   string `json:",omitempty"`
	chained string
}

// Lease permits one worker attempt to renew or finish the current job.
type Lease struct {
	Job
	token         [16]byte
	deadline      time.Time
	observation   *workerSettlement
	retainReceipt bool
}

// Deadline is the conservative local handler deadline corresponding to the database lease.
func (lease Lease) Deadline() time.Time { return lease.deadline }

// Queue runs against the host's shared pool; it owns no background goroutines.
type Queue struct {
	pool     *sql.DB
	recorded map[JobType]RecordedJobFactory
}

// New prepares a queue that can be shared across application roles.
func New(pool *sql.DB) (*Queue, error) {
	if pool == nil {
		return nil, errors.New("a database is required for a durable queue")
	}
	return &Queue{pool: pool}, nil
}

// Database returns the host pool used by the queue and transactional producers.
func (queue *Queue) Database() *sql.DB { return queue.pool }

// Dispatch acknowledges a committed SQL insert. An explicit idempotency key
// lets the caller recover the original ID after a lost acknowledgement.
func (queue *Queue) Dispatch(ctx context.Context, name, job string, version uint32, payload json.RawMessage, options Options) (string, error) {
	if factory := queue.recorded[JobType{Name: job, Version: version}]; factory != nil {
		run, err := prepareNamedRun(ctx, job, payload, factory)
		if err != nil {
			return "", err
		}
		if options.IdempotencyKey == "" {
			id, err := queue.CreateJobRun(ctx, run)
			if err != nil {
				return "", err
			}
			return queue.EnqueueJobRun(ctx, run.TenantID, id, name, version, options)
		}
		tx, err := queue.Begin(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			return "", err
		}
		defer tx.SQL().Rollback()
		id, err := tx.dispatchNamedRun(ctx, name, version, payload, options, run)
		if err != nil {
			return "", err
		}
		if err := tx.SQL().Commit(); err != nil {
			return "", err
		}
		return id, nil
	}
	return dispatch(ctx, queue.pool, name, job, version, payload, options, runDelivery{}, nil)
}

// dispatch shares validation and deduplication across committed and transactional
// acceptance. The selected executor determines when the job becomes visible.
func dispatch(ctx context.Context, target executor, name, job string, version uint32, payload json.RawMessage, options Options, recorded runDelivery, original json.RawMessage) (string, error) {
	ctx = db.WithQueryMonitorCategory(ctx, "queue")
	if !identifier(name, 80) || !identifier(job, 120) || version == 0 ||
		len(payload) > 256<<10 || !json.Valid(payload) ||
		options.Delay < 0 || options.Delay > 7*24*time.Hour {
		return "", errors.New("invalid queue dispatch")
	}
	chain, err := encodeChain(payload, options.Chained)
	if err != nil {
		return "", err
	}
	attempts := options.MaxAttempts
	if attempts == 0 {
		attempts = DefaultMaxAttempts
	}
	if attempts < 1 || attempts > 100 {
		return "", errors.New("invalid queue attempt count")
	}
	backoff, window, err := storedRetryPolicy(options)
	if err != nil {
		return "", err
	}
	var idempotency any
	if options.IdempotencyKey != "" {
		if !identifier(options.IdempotencyKey, 120) {
			return "", errors.New("invalid queue idempotency key")
		}
		idempotency = options.IdempotencyKey
	}
	var predecessor any
	if options.PredecessorID != "" {
		if !db.ValidID(options.PredecessorID) {
			return "", errors.New("invalid queue predecessor ID")
		}
		var bound string
		err := target.QueryRowContext(ctx, "SELECT id FROM db3_go_jobs WHERE id=? AND queue_name=?",
			options.PredecessorID, name).Scan(&bound)
		if errors.Is(err, sql.ErrNoRows) {
			return "", errors.New("queue predecessor is unavailable")
		}
		if err != nil {
			return "", err
		}
		predecessor = bound
	}
	id := recorded.DeliveryKey
	if id == "" {
		id, err = db.NewID()
		if err != nil {
			return "", err
		}
	}
	var namedDigest []byte
	if original != nil && idempotency != nil {
		digest := sha256.Sum256(original)
		namedDigest = digest[:]
	}
	statement := `INSERT INTO db3_go_jobs
		(id,queue_name,job_name,version,payload,max_attempts,fail_on_expired_final_attempt,available_at,idempotency_key,predecessor_id,
			retry_backoff,retry_window_seconds,retry_until_seconds,recorded_run_id,named_payload_sha256,chained)
		VALUES (?,?,?,?,?,?,?,TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(6)),?,?,?,?,UNIX_TIMESTAMP()+NULLIF(?,0),NULLIF(?,''),?,NULLIF(?,''))`
	if idempotency != nil {
		statement += " ON DUPLICATE KEY UPDATE id = id"
	}
	_, err = target.ExecContext(ctx, statement, id, name, job, version, []byte(payload), attempts,
		options.FailOnExpiredFinalAttempt, options.Delay.Microseconds(), idempotency, predecessor, backoff, window, window, recorded.RunID, namedDigest, chain)
	if err != nil {
		return "", err
	}
	if idempotency == nil {
		return id, nil
	}
	var stored Job
	var expiry sql.NullBool
	var storedBackoff sql.NullString
	var storedWindow int64
	var storedDigest []byte
	err = target.QueryRowContext(ctx, `SELECT id,job_name,version,payload,max_attempts,COALESCE(predecessor_id,''),fail_on_expired_final_attempt,
		retry_backoff,retry_window_seconds,named_payload_sha256,COALESCE(chained,'')
		FROM db3_go_jobs WHERE queue_name = ? AND idempotency_key = ? FOR UPDATE`, name, idempotency).
		Scan(&stored.ID, &stored.Name, &stored.Version, &stored.Payload, &stored.MaxAttempts, &stored.PredecessorID, &expiry, &storedBackoff, &storedWindow, &storedDigest, &stored.chained)
	if err != nil {
		return "", err
	}
	input := payload
	if original != nil {
		input = original
	}
	sameInput := bytes.Equal(stored.Payload, input)
	if storedDigest != nil {
		digest := sha256.Sum256(input)
		sameInput = bytes.Equal(storedDigest, digest[:])
	}
	if stored.Name != job || stored.Version != version || stored.MaxAttempts != attempts ||
		stored.PredecessorID != options.PredecessorID || !sameInput || stored.chained != chain ||
		storedWindow != window || storedBackoff != backoff ||
		expiry.Valid && expiry.Bool != options.FailOnExpiredFinalAttempt {
		return "", ErrIdempotencyConflict
	}
	return stored.ID, nil
}

// Find reads a stored job by both name and ID. App callers must authorize access.
func (queue *Queue) Find(ctx context.Context, name, id string) (Job, error) {
	ctx = db.WithQueryMonitorCategory(ctx, "queue")
	return readJob(queue.pool.QueryRowContext(ctx, `SELECT `+jobColumns+`
		FROM db3_go_jobs WHERE queue_name = ? AND id = ?`, name, id))
}

// QueueNames discovers named queues with pending or leased jobs in this database.
func (queue *Queue) QueueNames(ctx context.Context) ([]string, error) {
	ctx = db.WithQueryMonitorCategory(ctx, "queue")
	rows, err := queue.pool.QueryContext(ctx, `SELECT DISTINCT queue_name FROM db3_go_jobs WHERE state IN ('queued','running') ORDER BY queue_name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		names = append(names, name)
	}
	return names, rows.Err()
}

const jobColumns = `id,queue_name,job_name,version,payload,state,attempts,max_attempts,
	COALESCE(predecessor_id,''),COALESCE(fail_on_expired_final_attempt,TRUE),COALESCE(retry_of,''),retry_backoff,retry_until_seconds,COALESCE(recorded_run_id,''),COALESCE(chained,'')`

// readJob decodes the same persisted job projection for inspection, replay and claims.
func readJob(row interface{ Scan(...any) error }, extra ...any) (Job, error) {
	var job Job
	var policy sql.NullString
	var deadline sql.NullInt64
	fields := []any{&job.ID, &job.Queue, &job.Name, &job.Version, &job.Payload, &job.State,
		&job.Attempts, &job.MaxAttempts, &job.PredecessorID, &job.FailOnExpiredFinalAttempt, &job.RetryOf, &policy, &deadline, &job.RunID, &job.chained}
	err := row.Scan(append(fields, extra...)...)
	if err != nil {
		return job, err
	}
	if policy.Valid {
		var backoff RetryBackoff
		if json.Unmarshal([]byte(policy.String), &backoff) != nil || !backoff.valid() || backoff.MaxSeconds < backoff.InitialSeconds {
			return job, errors.New("invalid persisted queue retry backoff")
		}
		job.Backoff = &backoff
	}
	if deadline.Valid {
		job.RetryUntil = time.Unix(deadline.Int64, 0).UTC()
	}
	return job, nil
}

// NextAttemptDelay reports when a queued job or abandoned lease can be
// attempted, according to the database clock. An empty queue has no deadline.
func (queue *Queue) NextAttemptDelay(ctx context.Context, name string) (time.Duration, bool, error) {
	ctx = db.WithQueryMonitorCategory(ctx, "queue")
	var delay sql.NullInt64
	err := queue.pool.QueryRowContext(ctx, `SELECT TIMESTAMPDIFF(MICROSECOND,UTC_TIMESTAMP(6),MIN(due))
		FROM (
			SELECT MIN(j.available_at) AS due FROM db3_go_jobs j WHERE j.queue_name=? AND j.state='queued'
				AND `+predecessorSettled+`
			UNION ALL
			SELECT MIN(lease_until) AS due FROM db3_go_jobs WHERE queue_name=? AND state='running'
		) AS deadlines`, name, name).Scan(&delay)
	return time.Duration(delay.Int64) * time.Microsecond, delay.Valid, err
}

const predecessorSettled = `NOT EXISTS (
	SELECT 1 FROM db3_go_jobs predecessor WHERE predecessor.id=j.predecessor_id AND predecessor.state IN ('queued','running')
)`

const recordChangedSinceRead = 1020

// workerClaimTimeout bounds a reservation transaction that has already started.
const workerClaimTimeout = 15 * time.Second

// Claim leases one available job, including recovery after an expired lease.
// Work configured to fail on final expiry settles without another handler call.
func (queue *Queue) Claim(ctx context.Context, name string, duration time.Duration) (*Lease, error) {
	if duration < time.Second || duration > time.Hour {
		return nil, errors.New("invalid queue lease settings")
	}
	local, _ := ctx.Value(localClaimKey{}).(*localClaimObservation)
	if local != nil && local.presence.queue == queue && local.queueName == name {
		if err := local.admission.Err(); err != nil {
			return nil, err
		}
		// Let a started reservation commit within the claim budget even when admission closes.
		claim, cancel := context.WithTimeout(ctx, workerClaimTimeout)
		defer cancel()
		ctx = claim
	} else {
		local = nil
	}
	lease, err := queue.claimWith(ctx, name, func(JobType) time.Duration { return duration })
	if err == nil && lease != nil && local != nil {
		local.track(lease)
	}
	return lease, err
}

// claimWith selects the lease duration from the locked job, avoiding a race with other workers.
func (queue *Queue) claimWith(ctx context.Context, name string, leaseFor func(JobType) time.Duration) (*Lease, error) {
	if !identifier(name, 80) {
		return nil, errors.New("invalid queue lease settings")
	}
	for attempt := 1; ; attempt++ {
		lease, err := queue.claim(ctx, name, leaseFor)
		var conflict *mysql.MySQLError
		if attempt == 3 || ctx.Err() != nil || !errors.As(err, &conflict) || conflict.Number != recordChangedSinceRead {
			return lease, err
		}
		// MariaDB rejects and rolls back this transaction when the row changed after its read view.
		// A fresh transaction can retry the claim before any handler has been called.
	}
}

// claim selects and reserves a delivery in one SQL transaction.
func (queue *Queue) claim(ctx context.Context, name string, leaseFor func(JobType) time.Duration) (*Lease, error) {
	ctx = db.WithQueryMonitorCategory(ctx, "queue")
	started := time.Now()
	// Holding the row lock makes selection and attempt assignment atomic across workers.
	tx, err := queue.pool.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("begin queue claim: %w", err)
	}
	defer tx.Rollback()
	if err := retireExpiredAttempts(ctx, tx, name); err != nil {
		return nil, fmt.Errorf("retire expired queue attempts: %w", err)
	}

	var retainReceipt bool
	job, err := readJob(tx.QueryRowContext(ctx, `SELECT `+jobColumns+`
		,EXISTS(SELECT 1 FROM db3_go_queue_receipts r WHERE r.job_id=j.id)
		FROM db3_go_jobs j WHERE queue_name = ?
			AND (attempts < max_attempts OR fail_on_expired_final_attempt=FALSE OR recorded_run_id IS NOT NULL)
			AND `+predecessorSettled+` AND (
			(state = 'queued' AND available_at <= UTC_TIMESTAMP(6)) OR
			(state = 'running' AND lease_until <= UTC_TIMESTAMP(6)))
		ORDER BY available_at, id LIMIT 1 FOR UPDATE SKIP LOCKED`, name), &retainReceipt)
	if errors.Is(err, sql.ErrNoRows) {
		if err := tx.Commit(); err != nil {
			return nil, fmt.Errorf("commit expired queue attempts: %w", err)
		}
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("select the next queue job: %w", err)
	}
	duration := leaseFor(JobType{Name: job.Name, Version: job.Version})
	lease := Lease{Job: job, deadline: started.Add(duration), retainReceipt: retainReceipt}
	if _, err := rand.Read(lease.token[:]); err != nil {
		return nil, errors.New("could not allocate a queue lease")
	}
	if _, err := tx.ExecContext(ctx, `UPDATE db3_go_jobs SET state = 'running', attempts = attempts + 1,
		reserved_at = UTC_TIMESTAMP(6), reserved_token = ?, lease_token = ?,
		lease_until = TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(6)) WHERE id = ?`,
		lease.token[:], lease.token[:], duration.Microseconds(), lease.ID); err != nil {
		return nil, fmt.Errorf("reserve the selected queue job: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit queue claim: %w", err)
	}
	lease.Attempts++
	lease.State = "running"
	return &lease, nil
}

// retireExpiredAttempts settles an unlocked batch without waiting for another worker's active lease.
// The caller commits the failures and their retained receipts together with the claim transaction.
func retireExpiredAttempts(ctx context.Context, tx *sql.Tx, name string) error {
	rows, err := tx.QueryContext(ctx, `SELECT id FROM db3_go_jobs
		WHERE queue_name=? AND state='running' AND lease_until<=UTC_TIMESTAMP(6)
			AND attempts>=max_attempts AND COALESCE(fail_on_expired_final_attempt,TRUE)
			AND recorded_run_id IS NULL
		ORDER BY lease_until,id LIMIT 32 FOR UPDATE SKIP LOCKED`, name)
	if err != nil {
		return err
	}
	defer rows.Close()
	var ids []any
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil || len(ids) == 0 {
		return err
	}
	matching := " IN (?" + strings.Repeat(",?", len(ids)-1) + ")"
	if _, err := tx.ExecContext(ctx, `UPDATE db3_go_jobs SET state='failed',failed_at=UTC_TIMESTAMP(6),
		lease_until=NULL,lease_token=NULL,reserved_at=NULL,reserved_token=NULL,
		last_error=COALESCE(last_error,'retry budget exhausted after an expired attempt') WHERE id`+matching, ids...); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, recordReceipt+`j.id`+matching, ids...)
	return err
}

// Renew extends one still-valid lease, measured against the database clock.
func (queue *Queue) Renew(ctx context.Context, lease Lease, duration time.Duration) error {
	ctx = db.WithQueryMonitorCategory(ctx, "queue")
	if duration < time.Second || duration > time.Hour {
		return errors.New("invalid queue lease duration")
	}
	return fenced(queue.pool.ExecContext(ctx, `UPDATE db3_go_jobs
		SET lease_until = GREATEST(TIMESTAMPADD(MICROSECOND,1,lease_until), TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(6)))
		WHERE id = ? AND state = 'running' AND lease_token = ? AND lease_until > UTC_TIMESTAMP(6)`,
		duration.Microseconds(), lease.ID, lease.token[:]))
}

// Finish records success, a delayed retry, or terminal failure with a lease fence.
func (queue *Queue) Finish(ctx context.Context, lease Lease, succeeded bool, retryAfter time.Duration) error {
	if lease.RunID != "" {
		return ErrRecordedJobSettlement
	}
	return queue.finishAttempt(ctx, lease, succeeded, retryAfter, nil)
}

// FinishFailure settles an unsuccessful ordinary attempt and retains its diagnostic.
// The delivery's accepted policy decides whether it remains eligible for retry.
func (queue *Queue) FinishFailure(ctx context.Context, lease Lease, retryAfter time.Duration, cause error) error {
	if lease.RunID != "" {
		return ErrRecordedJobSettlement
	}
	return queue.finishAttempt(ctx, lease, false, retryAfter, cause)
}

// finishAttempt records the worker diagnostic with the same fenced state transition.
func (queue *Queue) finishAttempt(ctx context.Context, lease Lease, succeeded bool, retryAfter time.Duration, cause error) error {
	// Verify the expiry after obtaining the lock, including time spent waiting
	// for a domain transition on this job row.
	transaction, err := queue.Begin(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer transaction.SQL().Rollback()
	var later *RetryLater
	var terminal *TerminalError
	switch {
	case errors.As(cause, &later):
		err = transaction.deferAttempt(ctx, lease, max(0, later.Delay), cause)
	case errors.As(cause, &terminal):
		err = transaction.fail(ctx, lease, cause)
	default:
		err = transaction.finish(ctx, lease, succeeded, retryAfter, cause)
	}
	if err != nil {
		return err
	}
	return transaction.SQL().Commit()
}

// boundedDiagnostic limits persisted diagnostics to trusted operator use and valid UTF-8.
func boundedDiagnostic(cause error) any {
	if cause == nil {
		return nil
	}
	message := cause.Error()
	return strings.ToValidUTF8(message[:min(len(message), 8<<10)], "\uFFFD")
}

// fenced rejects a stale attempt when the conditional SQL write affects no row.
func fenced(result sql.Result, err error) error {
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err == nil && count != 1 {
		return ErrLeaseLost
	}
	return err
}

// identifier bounds the portable job, queue and acceptance key representation.
func identifier(value string, maximum int) bool {
	if len(value) == 0 || len(value) > maximum {
		return false
	}
	return !strings.ContainsFunc(value, func(character rune) bool {
		return !(character >= 'a' && character <= 'z' || character >= 'A' && character <= 'Z' ||
			character >= '0' && character <= '9' || strings.ContainsRune("_.:-", character))
	})
}
