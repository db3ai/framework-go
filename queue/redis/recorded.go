package redis

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/db3ai/framework-go/queue"
)

// RecordedJobs binds selected Redis handlers to the application's MariaDB run history.
type RecordedJobs struct {
	Store    *queue.Queue
	Handlers map[string]queue.RecordedHandler
}

// PushRecorded publishes the portable run reference after committing its generation to MariaDB.
// The remaining envelope fields specify the Redis delivery policy.
func (driver *Driver) PushRecorded(ctx context.Context, store *queue.Queue, tenant, id, name string, options Envelope, delay time.Duration) (string, error) {
	if store == nil {
		return "", errors.New("recorded Redis jobs require a MariaDB run store")
	}
	return store.EnqueueBrokerJobRun(ctx, tenant, id, func(ctx context.Context, kind string, payload json.RawMessage) (string, error) {
		options.Job, options.Data = kind, payload
		return driver.Push(ctx, name, options, delay, time.Time{})
	})
}

// processRecorded applies the same attempt policy as an ordinary Redis delivery while retaining history in MariaDB.
func (worker *Worker) processRecorded(ctx context.Context, job Job, handler queue.RecordedHandler) (string, error) {
	lease := queue.BrokerJobLease{
		ID: job.ID, Queue: job.Queue, Job: job.Payload.Job, Token: job.lease.token, Payload: job.Payload.Data,
		Verify: func(ctx context.Context) error {
			check, cancel := context.WithTimeout(ctx, min(3*time.Second, worker.options.LeaseFor/3))
			defer cancel()
			owned, err := worker.driver.Renew(check, job, worker.options.LeaseFor)
			if err != nil {
				return err
			}
			if !owned {
				return queue.ErrLeaseLost
			}
			return nil
		},
	}
	run, err := worker.options.Recorded.Store.BeginBrokerJobRun(ctx, lease)
	switch {
	case errors.Is(err, queue.ErrBrokerRunCompleted):
		successor, err := nextRecord(job)
		if err != nil {
			return "", err
		}
		committed, err := worker.driver.completeDelivery(ctx, job, successor, Result{})
		return attemptStatus("succeeded", committed), err
	case errors.Is(err, queue.ErrBrokerRunConsumed):
		committed, err := worker.driver.Complete(ctx, job)
		return attemptStatus("succeeded", committed), err
	case errors.Is(err, queue.ErrJobRunNotFound):
		committed, err := worker.driver.Fail(ctx, job, err.Error())
		return attemptStatus("failed", committed), err
	case errors.Is(err, queue.ErrLeaseLost):
		return "lease_lost", nil
	case err != nil:
		return "", err
	}
	_, failure, ownership := worker.runHandler(ctx, func(ctx context.Context, _ Job) (Result, error) {
		if err := run.AssertActive(ctx); err != nil {
			return Result{}, err
		}
		return Result{}, handler(run.Context(ctx), run)
	}, job)
	if errors.Is(ownership, errLeaseLost) || errors.Is(failure, queue.ErrLeaseLost) {
		return "lease_lost", nil
	}
	if ownership != nil {
		return "", ownership
	}
	var successor []byte
	if failure == nil {
		successor, failure = nextRecord(job)
	}
	runStatus, status, delay := queue.JobRunCompleted, "succeeded", time.Duration(0)
	if failure != nil {
		status, delay = worker.failedDisposition(job, failure)
		runStatus = queue.JobRunWaiting
		if status == "failed" {
			runStatus = queue.JobRunFailed
		}
	}
	final, err := run.FinishBrokerJobRun(ctx, runStatus, failure)
	if errors.Is(err, queue.ErrLeaseLost) {
		return "lease_lost", nil
	}
	if err != nil {
		return "", err
	}
	if final == queue.JobRunWaiting {
		if status == "deferred" {
			committed, err := worker.driver.Defer(ctx, job, delay)
			return attemptStatus(status, committed), err
		}
		committed, err := worker.driver.Release(ctx, job, delay)
		return attemptStatus(status, committed), err
	}
	if final != queue.JobRunCompleted {
		successor = nil
	}
	if final == queue.JobRunBlocked || final == queue.JobRunCancelled {
		status = "succeeded"
	}
	committed, err := worker.driver.completeDelivery(ctx, job, successor, Result{})
	return attemptStatus(status, committed), err
}
