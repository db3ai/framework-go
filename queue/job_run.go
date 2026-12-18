package queue

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"

	"github.com/db3ai/framework-go/db"
)

// ErrJobRunNotFound means a run is unavailable within the supplied tenant.
var ErrJobRunNotFound = errors.New("job run not found")

// ErrJobRunDispatched prevents a second delivery from taking ownership of a saved run.
var ErrJobRunDispatched = errors.New("job run has already been dispatched")

// JobRunStatus describes the retained application outcome independently of the delivery.
type JobRunStatus string

const (
	JobRunWaiting   JobRunStatus = "waiting"
	JobRunRunning   JobRunStatus = "running"
	JobRunBlocked   JobRunStatus = "blocked"
	JobRunCompleted JobRunStatus = "completed"
	JobRunFailed    JobRunStatus = "failed"
	JobRunCancelled JobRunStatus = "cancelled"
)

// JobRunProgress contains the durable application-owned parts of a run.
type JobRunProgress struct {
	State     map[string]any `json:"state"`
	Result    map[string]any `json:"result"`
	Stage     string         `json:"stage"`
	Completed int            `json:"completed"`
	Total     *int           `json:"total"`
	Failures  int            `json:"failures"`
}

// NewJobRun captures the input and ownership before a run is enqueued.
type NewJobRun struct {
	JobType     string
	TenantID    string
	SubjectID   string
	ActorID     string
	ParentRunID string
	Trigger     string
	Input       map[string]any
	Progress    JobRunProgress
}

// JobRun is a detached view of the saved inputs, progress and lifecycle.
// The host authorizes tenant and subject access before retrieving or using it.
type JobRun struct {
	ID                string
	JobType           string
	TenantID          string
	SubjectID         string
	ActorID           string
	ParentRunID       string
	Trigger           string
	Status            JobRunStatus
	Input             map[string]any
	Progress          JobRunProgress
	Error             string
	Attempt           int
	DeliveryKey       string
	CancelRequestedAt time.Time
	QueuedAt          time.Time
	StartedAt         time.Time
	HeartbeatAt       time.Time
	CompletedAt       time.Time
	CreatedAt         time.Time
}

// runDelivery is the complete queue payload for a recorded run.
type runDelivery struct {
	RunID       string `json:"runId"`
	DeliveryKey string `json:"deliveryKey"`
}

// CreateJobRun saves startable work before queue acceptance. When called from
// a recorded handler, it checks that the active parent still owns its lease.
func (queue *Queue) CreateJobRun(ctx context.Context, request NewJobRun) (string, error) {
	id, err := db.NewID()
	if err != nil {
		return "", err
	}
	if err := queue.insertJobRun(ctx, queue.pool, request, runDelivery{RunID: id}); err != nil {
		return "", err
	}
	return id, nil
}

// insertJobRun shares the ownership and input checks for new standalone and transactional runs.
func (queue *Queue) insertJobRun(ctx context.Context, target executor, request NewJobRun, reference runDelivery) error {
	if request.Trigger == "" {
		request.Trigger = "manual"
	}
	parent := CurrentJobRun(ctx)
	if parent != nil {
		if parent.queue.pool != queue.pool || parent.record.TenantID != request.TenantID {
			return errors.New("child run belongs to another queue or tenant")
		}
		if tx, transactional := target.(*sql.Tx); transactional {
			stopped, err := parent.lock(ctx, &Transaction{tx: tx, queue: queue})
			if err != nil {
				return err
			}
			if stopped {
				return ErrJobRunCancelled
			}
		} else if err := parent.AssertActive(ctx); err != nil {
			return err
		}
		if request.ParentRunID == "" {
			request.ParentRunID = parent.record.ID
		}
	}
	if !identifier(request.JobType, 120) || request.TenantID == "" ||
		!validRunText(request.TenantID, 100) || !validRunText(request.SubjectID, 100) ||
		!validRunText(request.ActorID, 100) || !validRunText(request.Trigger, 40) ||
		request.ParentRunID != "" && !db.ValidID(request.ParentRunID) {
		return errors.New("invalid job run identity")
	}
	if request.ParentRunID != "" {
		var parent string
		err := target.QueryRowContext(ctx, "SELECT id FROM job_runs WHERE id=? AND BINARY tenant_id=?",
			request.ParentRunID, request.TenantID).Scan(&parent)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrJobRunNotFound
		}
		if err != nil {
			return err
		}
	}
	input, err := runJSON(request.Input)
	if err != nil {
		return err
	}
	state, result, err := encodeRunProgress(request.Progress)
	if err != nil {
		return err
	}
	_, err = target.ExecContext(ctx, "INSERT INTO job_runs "+
		"(id,job_type,tenant_id,subject_id,actor_id,parent_run_id,`trigger`,input,state,result,stage,completed,total,failures,delivery_key,queued_at,created_at,updated_at) "+
		"VALUES (?,?,?,NULLIF(?,''),NULLIF(?,''),NULLIF(?,''),?,?,?,?,NULLIF(?,''),?,?,?,NULLIF(?,''),IF(?='',NULL,UTC_TIMESTAMP(3)),UTC_TIMESTAMP(3),UTC_TIMESTAMP(3))",
		reference.RunID, request.JobType, request.TenantID, request.SubjectID, request.ActorID, request.ParentRunID,
		request.Trigger, input, state, result, request.Progress.Stage, request.Progress.Completed, request.Progress.Total, request.Progress.Failures,
		reference.DeliveryKey, reference.DeliveryKey)
	return err
}

// EnqueueJobRun queues a single reference to saved input and progress. The
// delivery key and the queue receipt become visible in the same transaction.
func (queue *Queue) EnqueueJobRun(ctx context.Context, tenant, id, lane string, version uint32, options Options) (string, error) {
	if tenant == "" || !db.ValidID(id) {
		return "", ErrJobRunNotFound
	}
	// A failed insert must never leave a waiting run pointing to a missing delivery.
	tx, err := queue.Begin(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return "", err
	}
	defer tx.SQL().Rollback()
	var jobType, deliveryKey string
	var status JobRunStatus
	err = tx.SQL().QueryRowContext(ctx, "SELECT job_type, status, COALESCE(delivery_key,'') FROM job_runs WHERE id=? AND BINARY tenant_id=? FOR UPDATE",
		id, tenant).Scan(&jobType, &status, &deliveryKey)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrJobRunNotFound
	}
	if err != nil {
		return "", err
	}
	if deliveryKey != "" || status != JobRunWaiting {
		return "", ErrJobRunDispatched
	}
	key, err := db.NewID()
	if err != nil {
		return "", err
	}
	reference := runDelivery{RunID: id, DeliveryKey: key}
	payload, err := json.Marshal(reference)
	if err != nil {
		return "", err
	}
	receipt, err := dispatch(ctx, tx.SQL(), lane, jobType, version, payload, options, reference, nil)
	if err != nil {
		if rollback := tx.SQL().Rollback(); rollback != nil {
			return "", errors.Join(err, rollback)
		}
		// A competing publisher may take over after rollback. Leave its run intact.
		_, retained := queue.pool.ExecContext(ctx, "UPDATE job_runs SET status='failed',error=?,completed_at=UTC_TIMESTAMP(3),updated_at=UTC_TIMESTAMP(3) WHERE id=? AND status='waiting' AND delivery_key IS NULL",
			boundedDiagnostic(fmt.Errorf("dispatch failed: %w", err)), id)
		return "", errors.Join(err, retained)
	}
	if receipt != key {
		return "", ErrIdempotencyConflict
	}
	_, err = tx.SQL().ExecContext(ctx, "UPDATE job_runs SET delivery_key=?,queued_at=UTC_TIMESTAMP(3),updated_at=UTC_TIMESTAMP(3) WHERE id=?", key, id)
	if err != nil {
		return "", err
	}
	if err := tx.SQL().Commit(); err != nil {
		return "", err
	}
	return receipt, nil
}

// FindJobRun reads one saved run by immutable tenant and run ID.
func (queue *Queue) FindJobRun(ctx context.Context, tenant, id string) (JobRun, error) {
	if tenant == "" || !db.ValidID(id) {
		return JobRun{}, ErrJobRunNotFound
	}
	return readJobRun(queue.pool.QueryRowContext(ctx, jobRunProjection+" WHERE id=? AND BINARY tenant_id=?", id, tenant))
}

// RequestJobRunCancellation marks a live run for cooperative cancellation.
// The worker checks the marker before work, each checkpoint, and settlement.
func (queue *Queue) RequestJobRunCancellation(ctx context.Context, tenant, id string) (bool, error) {
	if tenant == "" || !db.ValidID(id) {
		return false, ErrJobRunNotFound
	}
	result, err := queue.pool.ExecContext(ctx, "UPDATE job_runs SET cancel_requested_at=UTC_TIMESTAMP(3),updated_at=UTC_TIMESTAMP(3) WHERE id=? AND BINARY tenant_id=? AND status IN ('waiting','running') AND cancel_requested_at IS NULL",
		id, tenant)
	if err != nil {
		return false, err
	}
	updated, err := result.RowsAffected()
	return updated == 1, err
}

const jobRunProjection = `SELECT id,job_type,tenant_id,COALESCE(subject_id,''),COALESCE(actor_id,''),COALESCE(parent_run_id,''),
		` + "`trigger`" + `,status,input,state,result,COALESCE(error,''),COALESCE(stage,''),completed,total,failures,attempt_count,
		COALESCE(delivery_key,''),CAST(UNIX_TIMESTAMP(cancel_requested_at)*1000 AS SIGNED),
		CAST(UNIX_TIMESTAMP(queued_at)*1000 AS SIGNED),CAST(UNIX_TIMESTAMP(started_at)*1000 AS SIGNED),
		CAST(UNIX_TIMESTAMP(heartbeat_at)*1000 AS SIGNED),CAST(UNIX_TIMESTAMP(completed_at)*1000 AS SIGNED),
		CAST(UNIX_TIMESTAMP(created_at)*1000 AS SIGNED) FROM job_runs`

// readJobRun decodes the retained projection without exposing the private lease token.
func readJobRun(row *sql.Row) (JobRun, error) {
	var run JobRun
	var input, state, result []byte
	var total sql.NullInt64
	var cancelled, queued, started, heartbeat, completed, created sql.NullInt64
	err := row.Scan(&run.ID, &run.JobType, &run.TenantID, &run.SubjectID, &run.ActorID, &run.ParentRunID, &run.Trigger,
		&run.Status, &input, &state, &result, &run.Error, &run.Progress.Stage, &run.Progress.Completed, &total,
		&run.Progress.Failures, &run.Attempt, &run.DeliveryKey, &cancelled, &queued, &started, &heartbeat, &completed, &created)
	if errors.Is(err, sql.ErrNoRows) {
		return JobRun{}, ErrJobRunNotFound
	}
	if err != nil {
		return JobRun{}, err
	}
	run.CancelRequestedAt, run.QueuedAt, run.StartedAt = jobRunTime(cancelled), jobRunTime(queued), jobRunTime(started)
	run.HeartbeatAt, run.CompletedAt, run.CreatedAt = jobRunTime(heartbeat), jobRunTime(completed), jobRunTime(created)
	if err := json.Unmarshal(input, &run.Input); err != nil {
		return JobRun{}, err
	}
	if err := decodeRunProgress(&run.Progress, state, result, total); err != nil {
		return JobRun{}, err
	}
	return run, nil
}

// decodeRunProgress restores nullable checkpoint fields from the shared SQL projection.
func decodeRunProgress(progress *JobRunProgress, state, result []byte, total sql.NullInt64) error {
	if total.Valid {
		value := int(total.Int64)
		progress.Total = &value
	}
	if err := json.Unmarshal(state, &progress.State); err != nil {
		return err
	}
	if result != nil {
		return json.Unmarshal(result, &progress.Result)
	}
	return nil
}

// jobRunTime converts a nullable SQL timestamp projection to a UTC instant.
func jobRunTime(value sql.NullInt64) time.Time {
	if value.Valid {
		return time.UnixMilli(value.Int64).UTC()
	}
	return time.Time{}
}

// runJSON encodes an object with the retained run input size limit.
func runJSON(value map[string]any) ([]byte, error) {
	if value == nil {
		value = map[string]any{}
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	if len(encoded) > 1_000_000 {
		return nil, errors.New("job run data exceeds one megabyte")
	}
	return encoded, nil
}

// encodeRunProgress validates the complete checkpoint before updating its fields.
func encodeRunProgress(progress JobRunProgress) ([]byte, []byte, error) {
	if !validRunText(progress.Stage, 200) {
		return nil, nil, errors.New("invalid job run stage")
	}
	if data, err := json.Marshal(progress); err != nil || len(data) > 1_000_000 {
		if err != nil {
			return nil, nil, err
		}
		return nil, nil, errors.New("job run checkpoint exceeds one megabyte")
	}
	state, err := runJSON(progress.State)
	if err != nil || progress.Result == nil {
		return state, nil, err
	}
	result, err := json.Marshal(progress.Result)
	return state, result, err
}

// validRunText bounds UTF-8 values before they reach character-limited MariaDB columns.
func validRunText(value string, limit int) bool {
	return utf8.ValidString(value) && utf8.RuneCountInString(value) <= limit
}
