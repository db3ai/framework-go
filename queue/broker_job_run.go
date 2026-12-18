package queue

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/db3ai/framework-go/db"
)

// ErrBrokerRunConsumed means this transport receipt must be acknowledged without running application code.
var ErrBrokerRunConsumed = errors.New("the recorded broker delivery has already been consumed")

// ErrBrokerRunCompleted identifies the accepted delivery of a successful run on redelivery.
// Its acknowledgement may still need to publish a held successor.
var ErrBrokerRunCompleted = fmt.Errorf("the recorded broker delivery has completed: %w", ErrBrokerRunConsumed)

// BrokerJobLease describes a broker reservation and its bounded ownership check.
// Verify must check the original reservation token and return ErrLeaseLost for a replaced reservation.
type BrokerJobLease struct {
	ID, Queue, Job, Token string
	Payload               json.RawMessage
	Verify                func(context.Context) error
}

// EnqueueBrokerJobRun saves the dispatch generation before asking the external
// broker to publish the portable reference. The publisher returns its receipt.
// MariaDB and the broker commit separately. A rejected publish is recorded
// while the run is still waiting for its first attempt.
func (queue *Queue) EnqueueBrokerJobRun(ctx context.Context, tenant, id string, publish func(context.Context, string, json.RawMessage) (string, error)) (string, error) {
	if publish == nil {
		return "", errors.New("a recorded broker publisher is required")
	}
	if tenant == "" || !db.ValidID(id) {
		return "", ErrJobRunNotFound
	}
	var jobType string
	err := queue.pool.QueryRowContext(ctx, "SELECT job_type FROM job_runs WHERE id=? AND BINARY tenant_id=?", id, tenant).Scan(&jobType)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrJobRunNotFound
	}
	if err != nil {
		return "", err
	}
	key, err := db.NewID()
	if err != nil {
		return "", err
	}
	result, err := queue.pool.ExecContext(ctx, "UPDATE job_runs SET delivery_key=?,queued_at=UTC_TIMESTAMP(3),updated_at=UTC_TIMESTAMP(3) WHERE id=? AND BINARY tenant_id=? AND status='waiting' AND delivery_key IS NULL", key, id, tenant)
	if err != nil {
		return "", err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return "", err
	}
	if count != 1 {
		return "", ErrJobRunDispatched
	}
	payload, err := json.Marshal(runDelivery{RunID: id, DeliveryKey: key})
	if err != nil {
		return "", err
	}
	receipt, err := publish(ctx, jobType, payload)
	if err == nil {
		return receipt, nil
	}
	// An accepted but unacknowledged publication may already have started. Keep that execution intact.
	persist, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_, retained := queue.pool.ExecContext(persist, "UPDATE job_runs SET status='failed',error=?,completed_at=UTC_TIMESTAMP(3),updated_at=UTC_TIMESTAMP(3) WHERE id=? AND delivery_key=? AND status='waiting' AND attempt_count=0",
		boundedDiagnostic(fmt.Errorf("dispatch failed: %w", err)), id, key)
	return "", errors.Join(err, retained)
}

// BeginBrokerJobRun claims the SQL history under the broker's current lease.
// Treat ErrBrokerRunConsumed as an acknowledgement, without invoking the job handler.
func (queue *Queue) BeginBrokerJobRun(ctx context.Context, lease BrokerJobLease) (*JobRunExecution, error) {
	var reference runDelivery
	if lease.ID == "" || !validRunText(lease.ID, 100) || lease.Token == "" || !validRunText(lease.Token, 36) || lease.Verify == nil ||
		json.Unmarshal(lease.Payload, &reference) != nil || !db.ValidID(reference.RunID) || reference.DeliveryKey == "" {
		return nil, ErrJobRunNotFound
	}
	verify := func(ctx context.Context, _ *Transaction) error { return lease.Verify(ctx) }
	return queue.beginRecordedExecution(ctx, reference, Job{ID: lease.ID, Queue: lease.Queue, Name: lease.Job}, lease.Token, true, verify)
}

// FinishBrokerJobRun saves the selected retry or terminal outcome before the
// worker acknowledges the broker. A terminal redelivery then only needs an acknowledgement.
func (run *JobRunExecution) FinishBrokerJobRun(ctx context.Context, status JobRunStatus, outcome error) (JobRunStatus, error) {
	if !run.broker || status != JobRunWaiting && status != JobRunCompleted && status != JobRunFailed {
		return "", ErrRecordedJobSettlement
	}
	// The attempt, retained outcome and diagnostic must exist together before the external acknowledgement.
	tx, err := run.queue.Begin(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return "", err
	}
	defer tx.SQL().Rollback()
	stopped, err := run.lock(ctx, tx)
	if err != nil {
		return "", err
	}
	var blocked *BlockJobRun
	switch {
	case stopped || errors.Is(outcome, ErrJobRunCancelled):
		status, outcome = JobRunCancelled, ErrJobRunCancelled
	case errors.As(outcome, &blocked):
		status = JobRunBlocked
	}
	return status, run.commitOutcome(ctx, tx, status, outcome)
}

// checkBrokerBinding prevents a duplicate publication from replacing the accepted receipt.
func checkBrokerBinding(ctx context.Context, tx *sql.Tx, run JobRun, delivery string) error {
	completed := run.Status == JobRunCompleted
	if !completed && run.Status != JobRunWaiting && run.Status != JobRunRunning {
		return ErrBrokerRunConsumed
	}
	if run.Attempt == 0 {
		if completed {
			return ErrBrokerRunConsumed
		}
		return nil
	}
	var accepted string
	if err := tx.QueryRowContext(ctx, "SELECT delivery_id FROM job_run_attempts WHERE run_id=? ORDER BY attempt,id LIMIT 1", run.ID).Scan(&accepted); err != nil {
		return err
	}
	if accepted != delivery {
		return ErrBrokerRunConsumed
	}
	if completed {
		return ErrBrokerRunCompleted
	}
	return nil
}
