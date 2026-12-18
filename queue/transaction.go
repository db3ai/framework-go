package queue

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"
)

// executor is the shared SQL boundary for committed and caller-owned writes.
type executor interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// Transaction publishes queue and application writes as one SQL transaction.
// Obtain it from the queue that will own the jobs.
type Transaction struct {
	tx    *sql.Tx
	queue *Queue
}

// Begin starts a transaction on the queue's database. The caller owns its
// commit or rollback and must keep external provider work outside that boundary.
func (queue *Queue) Begin(ctx context.Context, options *sql.TxOptions) (*Transaction, error) {
	transaction, err := queue.pool.BeginTx(ctx, options)
	if err != nil {
		return nil, err
	}
	return &Transaction{tx: transaction, queue: queue}, nil
}

// SQL exposes the same connection for the caller's application writes.
// Commit or roll back through its normal database/sql methods.
func (transaction *Transaction) SQL() *sql.Tx { return transaction.tx }

// Dispatch prepares a job on the caller's transaction. The resulting identity
// is durable only after the caller commits.
// Retry the caller's entire transaction after a database concurrency error.
func (transaction *Transaction) Dispatch(ctx context.Context, name, job string, version uint32, payload json.RawMessage, options Options) (string, error) {
	if factory := transaction.queue.recorded[JobType{Name: job, Version: version}]; factory != nil {
		run, err := prepareNamedRun(ctx, job, payload, factory)
		if err != nil {
			return "", err
		}
		return transaction.dispatchNamedInSavepoint(ctx, name, version, payload, options, run)
	}
	return dispatch(ctx, transaction.tx, name, job, version, payload, options, runDelivery{}, nil)
}

// Finish fences the attempt and settles the queue job in the application
// transaction. Roll back the transaction if settlement or chain advancement fails.
func (transaction *Transaction) Finish(ctx context.Context, lease Lease, succeeded bool, retryAfter time.Duration) error {
	if lease.RunID != "" {
		return ErrRecordedJobSettlement
	}
	return transaction.finish(ctx, lease, succeeded, retryAfter, nil)
}

// finish applies the same lease fence to success, retry and terminal failure.
func (transaction *Transaction) finish(ctx context.Context, lease Lease, succeeded bool, retryAfter time.Duration, cause error) error {
	if retryAfter < 0 || retryAfter > 7*24*time.Hour {
		return errors.New("invalid queue retry delay")
	}
	if err := transaction.CheckLease(ctx, lease); err != nil {
		return err
	}
	state, observation := "succeeded", workerSucceeded
	if !succeeded {
		retried, err := transaction.retryLocked(ctx, lease, retryAfter, cause)
		if retried || err != nil {
			return err
		}
		state, observation = "failed", workerFailed
	}
	err := fenced(transaction.tx.ExecContext(ctx, `UPDATE db3_go_jobs SET state=?,failed_at=IF(?,NULL,UTC_TIMESTAMP(6)),
		available_at=TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(6)),lease_until=NULL,lease_token=NULL,
		reserved_at=NULL,reserved_token=NULL,deferred=0,last_error=COALESCE(?,last_error)
		WHERE id=? AND state='running' AND lease_token=? AND lease_until>UTC_TIMESTAMP(6)`,
		state, succeeded, retryAfter.Microseconds(), boundedDiagnostic(cause), lease.ID, lease.token[:]))
	if err == nil && succeeded && lease.chained != "" {
		err = transaction.advanceChain(ctx, lease)
	}
	if err == nil {
		err = transaction.settleReceipt(ctx, lease)
	}
	if err == nil {
		lease.observeSettlement(observation)
	}
	return err
}

// Retry schedules an ordinary retry under the current lease. When the budget or
// deadline excludes another attempt, it returns false and leaves the lease held
// so the caller can settle a terminal application outcome in the same transaction.
func (transaction *Transaction) Retry(ctx context.Context, lease Lease, retryAfter time.Duration) (bool, error) {
	if lease.RunID != "" {
		return false, ErrRecordedJobSettlement
	}
	if retryAfter < 0 || retryAfter > 7*24*time.Hour {
		return false, errors.New("invalid queue retry delay")
	}
	if err := transaction.CheckLease(ctx, lease); err != nil {
		return false, err
	}
	return transaction.retryLocked(ctx, lease, retryAfter, nil)
}

// retryLocked checks the attempt budget, deadline and lease against the locked row.
func (transaction *Transaction) retryLocked(ctx context.Context, lease Lease, delay time.Duration, cause error) (bool, error) {
	if lease.Backoff != nil {
		delay = lease.Backoff.delay(lease.Attempts)
	}
	result, err := transaction.tx.ExecContext(ctx, `UPDATE db3_go_jobs SET state='queued',
		available_at=TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(6)),lease_until=NULL,lease_token=NULL,
		reserved_at=NULL,reserved_token=NULL,deferred=0,last_error=COALESCE(?,last_error)
		WHERE id=? AND state='running' AND lease_token=? AND lease_until>UTC_TIMESTAMP(6)
			AND attempts<max_attempts AND (retry_until_seconds IS NULL OR UNIX_TIMESTAMP()+?<=retry_until_seconds)`,
		delay.Microseconds(), boundedDiagnostic(cause), lease.ID, lease.token[:], delay.Seconds())
	if err != nil {
		return false, err
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	if changed == 0 {
		// Distinguish an exhausted retry policy from a lease that expired during settlement.
		return false, transaction.CheckLease(ctx, lease)
	}
	lease.observeSettlement(workerUnsettled)
	return true, nil
}

// Expedite makes an unclaimed job due in the caller's transaction. A queued
// predecessor still gates delivery. A running or terminal job is left alone.
func (transaction *Transaction) Expedite(ctx context.Context, name, id string) error {
	if !identifier(name, 80) {
		return errors.New("invalid queue name")
	}
	_, err := transaction.tx.ExecContext(ctx, `UPDATE db3_go_jobs
		SET available_at=LEAST(available_at,UTC_TIMESTAMP(6)) WHERE queue_name=? AND id=? AND state='queued'`,
		name, id)
	return err
}

// Defer releases a fenced attempt while preserving its retry budget.
func (transaction *Transaction) Defer(ctx context.Context, lease Lease, delay time.Duration) error {
	if lease.RunID != "" {
		return ErrRecordedJobSettlement
	}
	return transaction.deferAttempt(ctx, lease, delay, nil)
}

// deferAttempt stores deferral and its diagnostic without charging an ordinary attempt.
func (transaction *Transaction) deferAttempt(ctx context.Context, lease Lease, delay time.Duration, cause error) error {
	if delay < 0 || delay > 7*24*time.Hour {
		return errors.New("invalid queue deferral")
	}
	if err := transaction.CheckLease(ctx, lease); err != nil {
		return err
	}
	err := fenced(transaction.tx.ExecContext(ctx, `UPDATE db3_go_jobs SET state='queued',attempts=attempts-1,
		available_at=TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(6)),lease_until=NULL,lease_token=NULL,
		reserved_at=NULL,reserved_token=NULL,deferred=1,last_error=COALESCE(?,last_error)
		WHERE id=? AND state='running' AND lease_token=? AND lease_until>UTC_TIMESTAMP(6)`,
		delay.Microseconds(), boundedDiagnostic(cause), lease.ID, lease.token[:]))
	if err == nil {
		lease.observeSettlement(workerUnsettled)
	}
	return err
}

// Fail ends a fenced attempt whose error cannot be retried.
func (transaction *Transaction) Fail(ctx context.Context, lease Lease) error {
	if lease.RunID != "" {
		return ErrRecordedJobSettlement
	}
	return transaction.fail(ctx, lease, nil)
}

// fail records a permanent failure under the same ownership guard as an ordinary retry.
func (transaction *Transaction) fail(ctx context.Context, lease Lease, cause error) error {
	if err := transaction.CheckLease(ctx, lease); err != nil {
		return err
	}
	err := fenced(transaction.tx.ExecContext(ctx, `UPDATE db3_go_jobs
		SET state='failed',failed_at=UTC_TIMESTAMP(6),lease_until=NULL,lease_token=NULL,
		reserved_at=NULL,reserved_token=NULL,deferred=0,last_error=COALESCE(?,last_error)
		WHERE id=? AND state='running' AND lease_token=? AND lease_until>UTC_TIMESTAMP(6)`,
		boundedDiagnostic(cause), lease.ID, lease.token[:]))
	if err == nil {
		err = transaction.settleReceipt(ctx, lease)
	}
	if err == nil {
		lease.observeSettlement(workerFailed)
	}
	return err
}

// CheckLease verifies the deadline and locks an attempt during a short domain
// transition. A successful check is scoped to this transaction.
func (transaction *Transaction) CheckLease(ctx context.Context, lease Lease) error {
	var id string
	err := transaction.tx.QueryRowContext(ctx, "SELECT id FROM db3_go_jobs WHERE id=? FOR UPDATE", lease.ID).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrLeaseLost
	}
	if err != nil {
		return err
	}
	// Evaluate the deadline after contention on the row has already ended.
	err = transaction.tx.QueryRowContext(ctx, `SELECT id FROM db3_go_jobs
		WHERE id=? AND state='running' AND lease_token=? AND lease_until>UTC_TIMESTAMP(6) FOR UPDATE`,
		lease.ID, lease.token[:]).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrLeaseLost
	}
	return err
}
