package queue

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"maps"
	"time"

	"github.com/db3ai/framework-go/db"
)

// RecordedJobFactory prepares the authorized tenant, input and initial state for a named job.
// It runs before acceptance and can run again on a retry. It should have no side effects.
type RecordedJobFactory func(context.Context, json.RawMessage) (NewJobRun, error)

// WithRecordedJobs returns a queue configured to retain registered jobs before dispatch.
// Callers authorize the request before dispatch. The factory map is copied for concurrent use.
func (queue *Queue) WithRecordedJobs(factories map[JobType]RecordedJobFactory) *Queue {
	return &Queue{pool: queue.pool, recorded: maps.Clone(factories)}
}

// Records reports whether the exact job identity has a retained-run factory.
func (queue *Queue) Records(job JobType) bool { return queue.recorded[job] != nil }

// DispatchTo submits a named job through the supplied broker publisher.
// Registered jobs publish a saved run reference. Other jobs keep their original payload.
func (queue *Queue) DispatchTo(ctx context.Context, job JobType, payload json.RawMessage, publish func(context.Context, string, json.RawMessage) (string, error)) (string, error) {
	if publish == nil {
		return "", errors.New("a queue publisher is required")
	}
	factory := queue.recorded[job]
	if factory == nil {
		return publish(ctx, job.Name, payload)
	}
	run, err := prepareNamedRun(ctx, job.Name, payload, factory)
	if err != nil {
		return "", err
	}
	id, err := queue.CreateJobRun(ctx, run)
	if err != nil {
		return "", err
	}
	return queue.EnqueueBrokerJobRun(ctx, run.TenantID, id, publish)
}

// prepareNamedRun validates producer data before giving its interpretation to the owning app.
func prepareNamedRun(ctx context.Context, job string, payload json.RawMessage, factory RecordedJobFactory) (NewJobRun, error) {
	if len(payload) > 256<<10 || !json.Valid(payload) {
		return NewJobRun{}, errors.New("invalid queue dispatch payload")
	}
	run, err := factory(ctx, payload)
	run.JobType = job
	return run, err
}

// dispatchNamedRun binds one saved run and its delivery in the caller's transaction.
// Dedupe compares the original request even though the queue stores only the reference.
func (transaction *Transaction) dispatchNamedRun(ctx context.Context, lane string, version uint32, input json.RawMessage, options Options, run NewJobRun) (string, error) {
	id, err := db.NewID()
	if err != nil {
		return "", err
	}
	key, err := db.NewID()
	if err != nil {
		return "", err
	}
	reference := runDelivery{RunID: id, DeliveryKey: key}
	encoded, err := json.Marshal(reference)
	if err != nil {
		return "", err
	}
	receipt, err := dispatch(ctx, transaction.tx, lane, run.JobType, version, encoded, options, reference, input)
	if err != nil {
		return "", err
	}
	if receipt != key {
		var tenant sql.NullString
		err := transaction.tx.QueryRowContext(ctx, "SELECT r.tenant_id FROM db3_go_jobs j LEFT JOIN job_runs r ON r.id=j.recorded_run_id WHERE j.id=? FOR UPDATE", receipt).Scan(&tenant)
		if err != nil {
			return "", err
		}
		if tenant.Valid && tenant.String != run.TenantID {
			return "", ErrIdempotencyConflict
		}
		return receipt, nil
	}
	if err := transaction.queue.insertJobRun(ctx, transaction.tx, run, reference); err != nil {
		return "", err
	}
	return receipt, nil
}

// dispatchNamedInSavepoint leaves the caller's earlier SQL writes intact if named acceptance fails.
func (transaction *Transaction) dispatchNamedInSavepoint(ctx context.Context, lane string, version uint32, input json.RawMessage, options Options, run NewJobRun) (string, error) {
	id, err := db.NewID()
	if err != nil {
		return "", err
	}
	point := "db3_recorded_" + id
	if _, err := transaction.tx.ExecContext(ctx, "SAVEPOINT "+point); err != nil {
		return "", err
	}
	receipt, err := transaction.dispatchNamedRun(ctx, lane, version, input, options, run)
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err != nil {
		if _, rollback := transaction.tx.ExecContext(cleanup, "ROLLBACK TO SAVEPOINT "+point); rollback != nil {
			return "", errors.Join(err, rollback)
		}
	}
	_, release := transaction.tx.ExecContext(cleanup, "RELEASE SAVEPOINT "+point)
	if err != nil || release != nil {
		return "", errors.Join(err, release)
	}
	return receipt, nil
}
