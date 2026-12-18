package queue

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/db3ai/framework-go/db"
)

// ErrJobRunCancelled signals an operator stop on this run or one of its ancestors.
var ErrJobRunCancelled = errors.New("cancelled by the operator")

// ErrRecordedJobSettlement means the registered worker must settle the run and delivery together.
var ErrRecordedJobSettlement = errors.New("a recorded delivery must be settled through its worker")

// BlockJobRun ends the current delivery and retains its progress for explicit recovery.
type BlockJobRun struct{ Reason string }

// Error describes the blocked state without changing the retry budget.
func (blocked *BlockJobRun) Error() string { return blocked.Reason }

// RecordedHandler processes a retained run under its current delivery lease.
type RecordedHandler func(context.Context, *JobRunExecution) error

// JobRunLogLevel classifies an entry in the operator's retained diagnostics.
type JobRunLogLevel string

const (
	JobRunInfo    JobRunLogLevel = "info"
	JobRunWarning JobRunLogLevel = "warning"
	JobRunError   JobRunLogLevel = "error"
)

type currentJobRunKey struct{}

// JobRunExecution restricts progress and diagnostics to one attempt.
// Its store is shared by the producer and worker roles.
type JobRunExecution struct {
	queue    *Queue
	delivery Job
	record   JobRun
	token    string
	guard    func(context.Context, *Transaction) error
	broker   bool
}

// CurrentJobRun finds the recorded attempt carried by a handler's context.
func CurrentJobRun(ctx context.Context) *JobRunExecution {
	run, _ := ctx.Value(currentJobRunKey{}).(*JobRunExecution)
	return run
}

// Context binds this attempt to the handler and any child runs created by it.
func (run *JobRunExecution) Context(ctx context.Context) context.Context {
	return context.WithValue(ctx, currentJobRunKey{}, run)
}

// Run reads the current saved input and progress for this execution.
func (run *JobRunExecution) Run(ctx context.Context) (JobRun, error) {
	return run.queue.FindJobRun(ctx, run.record.TenantID, run.record.ID)
}

// AssertActive checks the delivery fence and ancestor cancellation before a handler starts more work.
func (run *JobRunExecution) AssertActive(ctx context.Context) error {
	return run.withActive(ctx, nil)
}

// Checkpoint merges the newest application progress under the lease.
// The callback runs under a row lock and must only update the supplied values.
func (run *JobRunExecution) Checkpoint(ctx context.Context, update func(*JobRunProgress)) error {
	return run.withActive(ctx, func(tx *sql.Tx) error {
		var progress JobRunProgress
		var total sql.NullInt64
		var state, result []byte
		err := tx.QueryRowContext(ctx, "SELECT state,result,COALESCE(stage,''),completed,total,failures FROM job_runs WHERE id=?", run.record.ID).
			Scan(&state, &result, &progress.Stage, &progress.Completed, &total, &progress.Failures)
		if err != nil {
			return err
		}
		if err := decodeRunProgress(&progress, state, result, total); err != nil {
			return err
		}
		update(&progress)
		state, result, err = encodeRunProgress(progress)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, "UPDATE job_runs SET state=?,result=?,stage=NULLIF(?,''),completed=?,total=?,failures=?,heartbeat_at=UTC_TIMESTAMP(3),updated_at=UTC_TIMESTAMP(3) WHERE id=?",
			state, result, progress.Stage, progress.Completed, progress.Total, progress.Failures, run.record.ID)
		return err
	})
}

// Log appends bounded evidence to the active attempt. Data must omit credentials and provider payloads.
func (run *JobRunExecution) Log(ctx context.Context, level JobRunLogLevel, message string, data map[string]any) error {
	if level != JobRunInfo && level != JobRunWarning && level != JobRunError {
		return errors.New("invalid job run event level")
	}
	return run.withActive(ctx, func(tx *sql.Tx) error {
		return run.appendEvent(ctx, tx, level, message, data)
	})
}

// withActive protects a checkpoint or event from a concurrent lease replacement or operator stop.
func (run *JobRunExecution) withActive(ctx context.Context, update func(*sql.Tx) error) error {
	tx, err := run.queue.Begin(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.SQL().Rollback()
	stopped, err := run.lock(ctx, tx)
	if err != nil {
		return err
	}
	if stopped {
		return ErrJobRunCancelled
	}
	if update != nil {
		if err := update(tx.SQL()); err != nil {
			return err
		}
		if err := run.guard(ctx, tx); err != nil {
			return err
		}
	}
	return tx.SQL().Commit()
}

// beginJobRunExecution records a new attempt only for the delivery bound to this run.
func (queue *Queue) beginJobRunExecution(ctx context.Context, lease Lease) (*JobRunExecution, error) {
	var reference runDelivery
	if err := json.Unmarshal(lease.Payload, &reference); err != nil || reference.RunID != lease.RunID || reference.DeliveryKey != lease.ID {
		return nil, ErrJobRunNotFound
	}
	return queue.beginRecordedExecution(ctx, reference, lease.Job, hex.EncodeToString(lease.token[:]), false,
		func(ctx context.Context, tx *Transaction) error { return tx.CheckLease(ctx, lease) })
}

// beginRecordedExecution writes the attempt only once the queue and run fences agree.
func (queue *Queue) beginRecordedExecution(ctx context.Context, reference runDelivery, delivery Job, token string, broker bool, guard func(context.Context, *Transaction) error) (*JobRunExecution, error) {
	// The run lock serializes replacement against writes from the previous attempt.
	tx, err := queue.Begin(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, err
	}
	defer tx.SQL().Rollback()
	if !broker {
		if err := guard(ctx, tx); err != nil {
			return nil, err
		}
	}
	// Read only ownership metadata. Handlers load the saved input and checkpoint when needed.
	record := JobRun{ID: reference.RunID}
	var previousToken string
	err = tx.SQL().QueryRowContext(ctx, "SELECT tenant_id,job_type,status,COALESCE(parent_run_id,''),attempt_count,COALESCE(lease_token,'') FROM job_runs WHERE id=? AND delivery_key=? FOR UPDATE",
		reference.RunID, reference.DeliveryKey).Scan(&record.TenantID, &record.JobType, &record.Status, &record.ParentRunID, &record.Attempt, &previousToken)
	if errors.Is(err, sql.ErrNoRows) || err == nil && record.JobType != delivery.Name {
		return nil, ErrJobRunNotFound
	}
	if err != nil {
		return nil, err
	}
	if broker {
		if err := checkBrokerBinding(ctx, tx.SQL(), record, delivery.ID); err != nil {
			return nil, err
		}
		if err := guard(ctx, tx); err != nil {
			return nil, err
		}
	}
	if record.Status != JobRunWaiting && record.Status != JobRunRunning {
		return nil, ErrJobRunNotFound
	}
	if record.Status == JobRunRunning {
		if previousToken == token {
			return nil, ErrLeaseLost
		}
		_, err = tx.SQL().ExecContext(ctx, "UPDATE job_run_attempts SET status='interrupted',error='Worker reservation expired before completion.',completed_at=UTC_TIMESTAMP(3) WHERE run_id=? AND attempt=? AND status='running'",
			record.ID, record.Attempt)
		if err != nil {
			return nil, err
		}
	}
	record.Attempt++
	execution := &JobRunExecution{queue: queue, record: record, delivery: delivery, token: token, guard: guard, broker: broker}
	_, err = tx.SQL().ExecContext(ctx, "UPDATE job_runs SET status='running',attempt_count=?,lease_token=?,started_at=COALESCE(started_at,UTC_TIMESTAMP(3)),heartbeat_at=UTC_TIMESTAMP(3),completed_at=NULL,error=NULL,updated_at=UTC_TIMESTAMP(3) WHERE id=?",
		record.Attempt, execution.token, record.ID)
	if err != nil {
		return nil, err
	}
	id, err := db.NewID()
	if err != nil {
		return nil, err
	}
	_, err = tx.SQL().ExecContext(ctx, "INSERT INTO job_run_attempts (id,run_id,tenant_id,attempt,delivery_id,status,started_at) VALUES (?,?,?,?,?,'running',UTC_TIMESTAMP(3))",
		id, record.ID, record.TenantID, record.Attempt, delivery.ID)
	if err != nil {
		return nil, err
	}
	if err := execution.appendEvent(ctx, tx.SQL(), JobRunInfo, "Attempt started", nil); err != nil {
		return nil, err
	}
	if broker {
		if err := guard(ctx, tx); err != nil {
			return nil, err
		}
	}
	if err := tx.SQL().Commit(); err != nil {
		return nil, err
	}
	return execution, nil
}

// lock verifies both leases before checking cancellation through the bounded ancestry.
func (run *JobRunExecution) lock(ctx context.Context, tx *Transaction) (bool, error) {
	if !run.broker {
		if err := run.guard(ctx, tx); err != nil {
			return false, err
		}
	}
	var stopped bool
	err := tx.SQL().QueryRowContext(ctx, "SELECT cancel_requested_at IS NOT NULL FROM job_runs WHERE id=? AND lease_token=? AND status='running' FOR UPDATE",
		run.record.ID, run.token).Scan(&stopped)
	if errors.Is(err, sql.ErrNoRows) {
		return false, ErrLeaseLost
	}
	if err != nil {
		return false, err
	}
	if run.broker {
		if err := run.guard(ctx, tx); err != nil {
			return false, err
		}
	}
	visited := make(map[string]bool)
	for parent := run.record.ParentRunID; parent != "" && !stopped; {
		if len(visited) == 32 || visited[parent] {
			return false, errors.New("invalid job run ancestry")
		}
		visited[parent] = true
		err = tx.SQL().QueryRowContext(ctx, "SELECT COALESCE(parent_run_id,''),cancel_requested_at IS NOT NULL FROM job_runs WHERE id=? AND BINARY tenant_id=?",
			parent, run.record.TenantID).Scan(&parent, &stopped)
		if errors.Is(err, sql.ErrNoRows) {
			break
		}
		if err != nil {
			return false, err
		}
	}
	return stopped, nil
}

// appendEvent writes an event in the same transaction that holds the run fence.
func (run *JobRunExecution) appendEvent(ctx context.Context, tx *sql.Tx, level JobRunLogLevel, message string, data map[string]any) error {
	encoded, err := runJSON(data)
	if err != nil {
		return err
	}
	if len(encoded) > 16_000 {
		return errors.New("job run event data exceeds 16,000 bytes")
	}
	id, err := db.NewID()
	if err != nil {
		return err
	}
	characters := []rune(message)
	message = string(characters[:min(len(characters), 1024)])
	_, err = tx.ExecContext(ctx, "INSERT INTO job_run_events (id,run_id,tenant_id,attempt,level,message,data,created_at) VALUES (?,?,?,?,?,?,?,UTC_TIMESTAMP(3))",
		id, run.record.ID, run.record.TenantID, run.record.Attempt, level, message, encoded)
	return err
}

// finish writes the real delivery outcome, the retained status and its evidence together.
func (run *JobRunExecution) finish(ctx context.Context, lease Lease, outcome error, retryAfter time.Duration) error {
	// Either both lifecycle projections commit or recovery still owns the leased delivery and running attempt.
	tx, err := run.queue.Begin(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.SQL().Rollback()
	stopped, err := run.lock(ctx, tx)
	if err != nil {
		return err
	}
	if stopped {
		outcome = ErrJobRunCancelled
	}
	status, err := settleDelivery(ctx, tx, lease, outcome, retryAfter)
	if err != nil {
		return err
	}
	return run.commitOutcome(ctx, tx, status, outcome)
}

// commitOutcome records the attempt and its diagnostic before acknowledging the worker transition.
func (run *JobRunExecution) commitOutcome(ctx context.Context, tx *Transaction, status JobRunStatus, outcome error) error {
	level, message := JobRunInfo, "Run completed"
	if outcome != nil {
		level, message = JobRunWarning, outcome.Error()
	}
	if status == JobRunFailed {
		level = JobRunError
	}
	attemptStatus := string(status)
	if status == JobRunWaiting {
		attemptStatus = "retrying"
	}
	diagnostic := boundedDiagnostic(outcome)
	err := fenced(tx.SQL().ExecContext(ctx, "UPDATE job_run_attempts SET status=?,error=?,completed_at=UTC_TIMESTAMP(3) WHERE run_id=? AND attempt=? AND status='running'",
		attemptStatus, diagnostic, run.record.ID, run.record.Attempt))
	if err != nil {
		return err
	}
	_, err = tx.SQL().ExecContext(ctx, "UPDATE job_runs SET status=?,lease_token=NULL,error=?,heartbeat_at=UTC_TIMESTAMP(3),completed_at=IF(?='waiting',NULL,UTC_TIMESTAMP(3)),updated_at=UTC_TIMESTAMP(3) WHERE id=?",
		status, diagnostic, status, run.record.ID)
	if err != nil {
		return err
	}
	if err := run.appendEvent(ctx, tx.SQL(), level, message, map[string]any{"status": status, "queue": run.delivery.Queue, "deliveryId": run.delivery.ID}); err != nil {
		return err
	}
	if run.broker {
		if err := run.guard(ctx, tx); err != nil {
			return err
		}
	}
	return tx.SQL().Commit()
}

// settleDelivery uses the existing queue policy and returns the actual retained outcome.
func settleDelivery(ctx context.Context, tx *Transaction, lease Lease, outcome error, retryAfter time.Duration) (JobRunStatus, error) {
	var stopped *BlockJobRun
	var later *RetryLater
	var terminal *TerminalError
	switch {
	case outcome == nil:
		return JobRunCompleted, tx.finish(ctx, lease, true, 0, nil)
	case errors.Is(outcome, ErrJobRunCancelled):
		lease.chained = ""
		return JobRunCancelled, tx.finish(ctx, lease, true, 0, nil)
	case errors.As(outcome, &stopped):
		lease.chained = ""
		return JobRunBlocked, tx.finish(ctx, lease, true, 0, nil)
	case errors.As(outcome, &later):
		return JobRunWaiting, tx.deferAttempt(ctx, lease, max(0, later.Delay), nil)
	case errors.As(outcome, &terminal):
		return JobRunFailed, tx.fail(ctx, lease, nil)
	}
	retried, err := tx.retryLocked(ctx, lease, retryAfter, nil)
	if retried || err != nil {
		return JobRunWaiting, err
	}
	return JobRunFailed, tx.fail(ctx, lease, nil)
}

// processRecorded runs application work outside SQL locks and settles under the same lease.
func (worker Worker) processRecorded(ctx, attemptCtx context.Context, lease Lease) (bool, error) {
	execution, err := worker.Queue.beginJobRunExecution(attemptCtx, lease)
	if errors.Is(err, ErrJobRunNotFound) {
		outcome := &TerminalError{Reason: err.Error()}
		if err := worker.Queue.finishAttempt(ctx, lease, false, 0, outcome); err != nil {
			return false, err
		}
		return true, outcome
	}
	if err != nil {
		return false, err
	}
	handler := worker.RecordedHandlers[JobType{Name: lease.Name, Version: lease.Version}]
	outcome := execution.AssertActive(attemptCtx)
	if outcome == nil {
		switch {
		case lease.FailOnExpiredFinalAttempt && lease.Attempts > lease.MaxAttempts:
			outcome = &TerminalError{Reason: "worker reservation expired on the final attempt"}
		case handler == nil:
			outcome = &TerminalError{Reason: fmt.Sprintf("recorded handler is unavailable for %s version %d", lease.Name, lease.Version)}
		default:
			outcome = handler(execution.Context(attemptCtx), execution)
		}
	}
	if err := execution.finish(ctx, lease, outcome, worker.RetryAfter); err != nil {
		return false, err
	}
	return true, outcome
}
