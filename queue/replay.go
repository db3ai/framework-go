package queue

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/db3ai/framework-go/db"
)

// ErrFailedJobNotFound means the requested queue has no terminal failure with this ID.
var ErrFailedJobNotFound = errors.New("failed queue job not found")

// RetryOptions controls when an operator's replacement can run and its retry budget.
// An empty queue and zero attempt limit inherit the source job's values.
type RetryOptions struct {
	Queue       string
	MaxAttempts int
	Delay       time.Duration
	// Backoff overrides the retained policy on the source failure.
	Backoff *RetryBackoff
	// RetryFor starts a fresh retry window for the replacement. Zero omits the deadline.
	RetryFor time.Duration
}

// RetryFailed replays a terminal failure as a new job and retains the original.
// The host authorizes access to the source and verifies the selected worker
// still handles the original job name and payload version before calling.
func (queue *Queue) RetryFailed(ctx context.Context, sourceQueue, id string, options RetryOptions) (string, error) {
	if !identifier(sourceQueue, 80) {
		return "", ErrFailedJobNotFound
	}
	receipt, err := queue.retryFailed(ctx, sourceQueue, id, options, nil)
	return receipt.ID, err
}

// retryFailed validates access against the locked failure before publishing its replacement.
// A trusted console can look up the globally unique ID with its installed handler catalogue.
func (queue *Queue) retryFailed(ctx context.Context, sourceQueue, id string, options RetryOptions, allowed map[JobType]struct{}) (ProducerReceipt, error) {
	if !db.ValidID(id) {
		return ProducerReceipt{}, ErrFailedJobNotFound
	}
	// A worker must see the new job and its lineage together. Holding the
	// failed row until commit also prevents concurrent maintenance removing it.
	tx, err := queue.Begin(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return ProducerReceipt{}, err
	}
	defer tx.SQL().Rollback()
	failed, err := readJob(tx.SQL().QueryRowContext(ctx, `SELECT `+jobColumns+`
		FROM db3_go_jobs WHERE id=? AND state='failed' AND (?='' OR queue_name=?) FOR UPDATE`, id, sourceQueue, sourceQueue))
	if errors.Is(err, sql.ErrNoRows) {
		return ProducerReceipt{}, ErrFailedJobNotFound
	}
	if err != nil {
		return ProducerReceipt{}, err
	}
	if failed.RunID != "" {
		return ProducerReceipt{}, ErrFailedJobNotFound
	}
	job := JobType{Name: failed.Name, Version: failed.Version}
	if allowed != nil {
		if _, declared := allowed[job]; !declared {
			return ProducerReceipt{}, ErrFailedJobNotFound
		}
	}
	if options.Queue == "" {
		options.Queue = failed.Queue
	}
	if options.MaxAttempts == 0 {
		options.MaxAttempts = failed.MaxAttempts
	}
	if options.Backoff == nil {
		options.Backoff = failed.Backoff
	}
	tail, err := decodeChain(failed.chained)
	if err != nil {
		return ProducerReceipt{}, err
	}
	if allowed != nil {
		for _, step := range tail {
			if _, declared := allowed[JobType{Name: step.Job, Version: step.PayloadVersion}]; !declared {
				return ProducerReceipt{}, ErrFailedJobNotFound
			}
		}
	}
	replacement, err := tx.Dispatch(ctx, options.Queue, failed.Name, failed.Version, failed.Payload, Options{
		Delay: options.Delay, MaxAttempts: options.MaxAttempts,
		FailOnExpiredFinalAttempt: failed.FailOnExpiredFinalAttempt, Backoff: options.Backoff, RetryFor: options.RetryFor, Chained: tail,
	})
	if err != nil {
		return ProducerReceipt{}, err
	}
	if _, err := tx.SQL().ExecContext(ctx, "UPDATE db3_go_jobs SET retry_of=? WHERE id=?", id, replacement); err != nil {
		return ProducerReceipt{}, err
	}
	if err := tx.SQL().Commit(); err != nil {
		return ProducerReceipt{}, err
	}
	return ProducerReceipt{ID: replacement, Job: job, Queue: options.Queue, RetryOf: id}, nil
}
