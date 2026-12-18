package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"time"

	"github.com/db3ai/framework-go/apps/notes"
	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/queue"
	"github.com/db3ai/framework-go/queue/redis"
)

const recentFailures = 50

type previewQueue struct{ driver *redis.Driver }

// FailureSummaries lists recent retained failures in the configured Redis namespace.
func (preview *previewQueue) FailureSummaries(ctx context.Context, limit int) ([]queue.FailureSummary, error) {
	return preview.driver.FailureSummaries(ctx, limit)
}

// openPreviews connects the optional reference app queue on its own prefix.
func openPreviews(ctx context.Context, endpoint, prefix string) (notes.PreviewQueue, error) {
	driver, err := redis.Open(ctx, redis.Options{URL: endpoint, Prefix: prefix})
	if err != nil {
		return nil, err
	}
	return &previewQueue{driver: driver}, nil
}

// Push stores only the actor and resource references in the job envelope.
func (queue *previewQueue) Push(ctx context.Context, request notes.PreviewRequest) (string, error) {
	data, err := json.Marshal(request)
	if err != nil {
		return "", err
	}
	return queue.driver.Push(ctx, notes.PreviewQueueName, redis.Envelope{Job: notes.PreviewJob, Data: data}, 0, time.Time{})
}

// DispatchFromConsole submits a fresh Redis job through the configured driver.
func (preview *previewQueue) DispatchFromConsole(ctx context.Context, destination, name string, data json.RawMessage, options queue.RetryOptions) (string, error) {
	return preview.driver.Push(ctx, destination, redis.Envelope{Job: name, Data: data, MaxTries: options.MaxAttempts}, options.Delay, time.Time{})
}

// DispatchChain publishes the head and ordered tail in the portable Redis envelope.
func (preview *previewQueue) DispatchChain(ctx context.Context, lane string, steps []queue.ChainStep, attempts int) (string, error) {
	if len(steps) == 0 {
		return "", errors.New("a queue chain requires at least one job")
	}
	head := steps[0]
	tail := make([]redis.ChainedJob, 0, len(steps)-1)
	for _, next := range steps[1:] {
		tail = append(tail, redis.ChainedJob{Job: next.Job, Data: next.Data})
	}
	return preview.driver.Push(ctx, lane, redis.Envelope{
		Job: head.Job, Data: head.Data, Chained: tail, MaxTries: attempts,
	}, 0, time.Time{})
}

// DispatchBatch translates independent Notes submissions into portable Redis envelopes.
func (preview *previewQueue) DispatchBatch(ctx context.Context, requests []queue.DispatchRequest, runs *queue.Queue) ([]string, error) {
	batch := make([]redis.BatchRequest, 0, len(requests))
	for _, request := range requests {
		batch = append(batch, redis.BatchRequest{
			Queue: request.Queue, Delay: request.Options.Delay, PayloadVersion: request.Job.Version,
			Envelope: redis.Envelope{Job: request.Job.Name, Data: request.Data, MaxTries: request.Options.MaxAttempts},
		})
	}
	return preview.driver.Batch(ctx, batch, runs)
}

// PublishRecordedSummary stores the summary reference on Redis while MariaDB retains its run.
func (preview *previewQueue) PublishRecordedSummary(ctx context.Context, store *queue.Queue, tenant, id, lane string) (string, error) {
	return preview.driver.PushRecorded(ctx, store, tenant, id, lane, redis.Envelope{}, 0)
}

// RetryFromConsole replays the retained Redis envelope after a trusted operator selects it.
func (preview *previewQueue) RetryFromConsole(ctx context.Context, id string, options queue.RetryOptions) (string, error) {
	return preview.driver.RetryFailed(ctx, id, redis.RetryOptions{Queue: options.Queue, MaxTries: options.MaxAttempts, Delay: options.Delay})
}

// Inspect projects one Notes job's receipt or status without exposing worker diagnostics.
func (queue *previewQueue) Inspect(ctx context.Context, id string) (*notes.PreviewSnapshot, error) {
	snapshot, err := queue.driver.Inspect(ctx, id)
	if err != nil {
		return nil, err
	}
	if snapshot == nil {
		failures, err := queue.driver.FailedJobs(ctx, recentFailures)
		if err != nil {
			return nil, err
		}
		for _, failure := range failures {
			if failure.ID == id {
				snapshot = &redis.Snapshot{Status: "failed", Payload: failure.Payload}
				break
			}
		}
		if snapshot == nil {
			return nil, nil
		}
	}
	input, valid := previewInput(snapshot.Payload)
	if !valid {
		return nil, nil
	}
	result := &notes.PreviewSnapshot{Request: input, Status: snapshot.Status}
	if snapshot.Status == "succeeded" {
		var preview notes.Preview
		if err := json.Unmarshal(snapshot.Result, &preview); err != nil {
			return nil, err
		}
		result.Result = &preview
	}
	return result, nil
}

// Run registers the preview renderer and publishes only receipts accepted by the native worker's lease.
func (preview *previewQueue) Run(ctx context.Context, slots int, render func(context.Context, notes.PreviewRequest) (notes.Preview, error), committed func(context.Context, notes.PreviewRequest, string)) error {
	worker, err := preview.worker(redis.WorkerOptions{
		Selection: redis.Selection{Names: []string{notes.PreviewQueueName}}, Concurrency: slots, MaxJobsPerTick: queue.WorkerBatchLimit(),
	}, render, committed, nil)
	if err != nil {
		return err
	}
	return worker.Run(ctx)
}

// WorkConsole reuses the preview handler and executes the selected pools until their attempts drain.
func (preview *previewQueue) WorkConsole(ctx context.Context, command queue.WorkerCommand, render func(context.Context, notes.PreviewRequest) (notes.Preview, error), committed func(context.Context, notes.PreviewRequest, string), summary *notes.WorkspaceSummary, output io.Writer) error {
	logger := log.New(output, "", 0)
	workers := make([]*redis.Worker, 0, len(command.Pools))
	var summaryHandler redis.Handler
	if summary != nil {
		summaryHandler = workspaceSummaryHandler(summary, output)
	}
	for _, pool := range command.Pools {
		selection := redis.Selection{Names: pool.Queues, All: pool.All, Exclude: pool.Exclude}
		options := redis.WorkerOptions{
			Selection: selection, Concurrency: pool.Concurrency, StartupDelays: pool.StartupDelays(), MaxJobsPerTick: pool.MaxJobsPerTick,
		}
		if summary != nil {
			store, name, handler := summary.RecordedSummaryWorker()
			options.Recorded = &redis.RecordedJobs{Store: store, Handlers: map[string]queue.RecordedHandler{name: handler}}
		}
		worker, err := preview.worker(options, render, committed, summaryHandler)
		if err != nil {
			return err
		}
		if command.Once || command.Verbose {
			worker.OnProcessed(func(result redis.Attempt) {
				if result.Status == "succeeded" {
					logger.Printf("[queue] Processed %s#%s on %q.", result.Job, result.ID, result.Queue)
				} else {
					logger.Printf("[queue] %s#%s on %q: %s.", result.Job, result.ID, result.Queue, result.Status)
				}
			})
		}
		if command.Verbose {
			worker.OnTick(func(count int) {
				logger.Printf("[queue] Worker reached the per-tick limit of %d deliveries.", count)
			})
		}
		workers = append(workers, worker)
	}
	if command.Once {
		result, err := workers[0].RunOnce(ctx)
		if err == nil && result == nil && ctx.Err() == nil {
			logger.Printf("[queue] No jobs available on %q.", command.Pools[0].Label())
		}
		return err
	}
	stop, cancel := context.WithCancel(ctx)
	defer cancel()
	finished := make(chan error, len(workers))
	for index, worker := range workers {
		pool := command.Pools[index]
		logger.Printf("[queue] Worker started for %q (worker %q, interval %dms, max %d jobs/tick).", pool.Label(), command.Name, pool.Interval.Milliseconds(), pool.MaxJobsPerTick)
		go func() { finished <- worker.Run(stop) }()
	}
	var failure error
	for range workers {
		failure = errors.Join(failure, <-finished)
		cancel()
	}
	return failure
}

// workspaceSummaryHandler checks the same expectation and model as the MariaDB worker.
func workspaceSummaryHandler(summary *notes.WorkspaceSummary, output io.Writer) redis.Handler {
	return func(ctx context.Context, job redis.Job) (redis.Result, error) {
		count, err := summary.CountForDispatch(ctx, job.Payload.Data)
		var terminal *queue.TerminalError
		if errors.As(err, &terminal) {
			return redis.Result{}, redis.TerminalError{Reason: terminal.Reason}
		}
		if err != nil {
			return redis.Result{}, err
		}
		_, err = fmt.Fprintf(output, "Notes workspace summary: %d saved notes\n", count)
		return redis.Result{}, err
	}
}

// worker registers the durable Notes renderer and any installed summary handler.
func (queue *previewQueue) worker(options redis.WorkerOptions, render func(context.Context, notes.PreviewRequest) (notes.Preview, error), committed func(context.Context, notes.PreviewRequest, string), summary redis.Handler) (*redis.Worker, error) {
	handlers := map[string]redis.Handler{
		notes.PreviewJob: func(ctx context.Context, job redis.Job) (redis.Result, error) {
			input, valid := previewInput(job.Payload)
			if !valid {
				return redis.Result{}, redis.TerminalError{Reason: "Invalid preview request."}
			}
			preview, err := render(ctx, input)
			if notes.IsMissing(err) {
				return redis.Result{}, redis.TerminalError{Reason: "Note not found."}
			}
			if errors.Is(err, notes.ErrInvalidPreview) {
				return redis.Result{}, redis.TerminalError{Reason: notes.ErrInvalidPreview.Error()}
			}
			if err != nil {
				return redis.Result{}, err
			}
			value, err := json.Marshal(preview)
			return redis.Result{Value: value, TTL: 10 * time.Minute}, err
		},
	}
	if summary != nil {
		handlers[notes.SummaryJob().Name] = summary
	}
	worker, err := redis.NewWorker(queue.driver, options, handlers)
	if err != nil {
		return nil, err
	}
	worker.OnResultCommitted(func(ctx context.Context, job redis.Job) {
		if input, valid := previewInput(job.Payload); valid {
			committed(ctx, input, job.ID)
		}
	})
	return worker, nil
}

// CancelDelivery settles a waiting broker receipt against the admitted Notes history store.
func (queue *previewQueue) CancelDelivery(ctx context.Context, id string, runs *queue.Queue) (bool, error) {
	return queue.driver.CancelWithRunStore(ctx, id, runs)
}

// Close releases the Redis connections after the host drains the worker.
func (queue *previewQueue) Close() error { return queue.driver.Close() }

// previewInput validates references before they are used to authorize work or a result.
func previewInput(payload redis.Envelope) (notes.PreviewRequest, bool) {
	var input notes.PreviewRequest
	valid := payload.Job == notes.PreviewJob && json.Unmarshal(payload.Data, &input) == nil &&
		db.ValidID(input.NoteID) && db.ValidID(input.OwnerID)
	return input, valid
}
