package queue

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// JobType names the exact version of a payload a worker accepts.
type JobType struct {
	Name    string
	Version uint32
}

// Valid reports whether the job fits the queue's persisted name and version contract.
func (job JobType) Valid() bool { return identifier(job.Name, 120) && job.Version > 0 }

// Handler processes one attempt. External effects must be idempotent since a
// released or lost attempt can be delivered again.
type Handler func(context.Context, Job) error

// RetryLater defers a delivery without consuming its current ordinary attempt.
// The requested delay is independent of the stored retry window and backoff.
type RetryLater struct {
	Delay  time.Duration
	Reason string
}

// Error supplies the diagnostic retained by the queue after deferral.
func (later *RetryLater) Error() string {
	if later.Reason == "" {
		return "queue job should retry later"
	}
	return later.Reason
}

// TerminalError ends a delivery regardless of its remaining retry budget.
type TerminalError struct{ Reason string }

// Error supplies the diagnostic retained by the queue after terminal failure.
func (failure *TerminalError) Error() string { return failure.Reason }

// Worker processes one durable job at each invocation. The host decides how to
// trigger work and can call ProcessOne concurrently with bounded capacity.
type Worker struct {
	Queue    *Queue
	Handlers map[JobType]Handler
	// RecordedHandlers process deliveries created through EnqueueJobRun.
	RecordedHandlers map[JobType]RecordedHandler
	LeaseFor         time.Duration
	RetryAfter       time.Duration
	// BeforeHandle prepares committed work after the claim and before the application handler.
	// A failed preparation defers the job without consuming an application attempt.
	BeforeHandle Handler
}

// ProcessOne claims, invokes and finishes at most one job. A true processed
// result means the result was persisted. The returned error identifies a
// preparation, handler or queue transition failure independently of that flag.
func (worker Worker) ProcessOne(ctx context.Context, queueName string) (processed bool, err error) {
	if worker.Queue == nil || worker.RetryAfter < 0 || worker.RetryAfter > 7*24*time.Hour {
		return false, errors.New("worker requires a queue and a supported retry delay")
	}
	lease, err := worker.Queue.Claim(ctx, queueName, worker.LeaseFor)
	if err != nil || lease == nil {
		return false, err
	}
	return worker.ProcessClaimed(ctx, *lease)
}

// ProcessClaimed runs the same preparation, handler and settlement on an already claimed delivery.
func (worker Worker) ProcessClaimed(ctx context.Context, lease Lease) (bool, error) {
	if worker.Queue == nil || worker.RetryAfter < 0 || worker.RetryAfter > 7*24*time.Hour {
		return false, errors.New("worker requires a queue and a supported retry delay")
	}
	handler := worker.Handlers[JobType{Name: lease.Name, Version: lease.Version}]
	attemptCtx, cancel := context.WithDeadline(ctx, lease.Deadline())
	defer cancel()
	if worker.BeforeHandle != nil {
		if prepareErr := worker.BeforeHandle(attemptCtx, lease.Job); prepareErr != nil {
			cancel()
			transaction, err := worker.Queue.Begin(ctx, nil)
			if err != nil {
				return false, errors.Join(prepareErr, err)
			}
			defer transaction.SQL().Rollback()
			if err := transaction.deferAttempt(ctx, lease, max(time.Second, worker.RetryAfter), prepareErr); err != nil {
				return false, errors.Join(prepareErr, err)
			}
			if err := transaction.SQL().Commit(); err != nil {
				return false, errors.Join(prepareErr, err)
			}
			return true, prepareErr
		}
	}
	if lease.RunID != "" {
		return worker.processRecorded(ctx, attemptCtx, lease)
	}
	var outcome error
	if handler == nil {
		outcome = fmt.Errorf("handler is unavailable for %s version %d", lease.Name, lease.Version)
	} else {
		outcome = handler(attemptCtx, lease.Job)
	}
	cancel()
	if err := worker.Queue.finishAttempt(ctx, lease, outcome == nil, worker.RetryAfter, outcome); err != nil {
		return false, err
	}
	return true, outcome
}

// LeaseHandler adapts a standard worker to a pool with several installed job types.
func (worker Worker) LeaseHandler() LeaseHandler {
	return LeaseHandler{LeaseFor: worker.LeaseFor, Handle: worker.ProcessClaimed}
}
