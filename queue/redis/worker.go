package redis

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"math"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/db3ai/framework-go/queue"
)

// Result optionally retains the output when a handler completes successfully.
type Result struct {
	Value json.RawMessage
	TTL   time.Duration
}

// Attempt is the fenced outcome of one delivery, without its payload or lease.
type Attempt struct {
	ID, Queue, Job, Status string
}

// Handler processes one Redis delivery with cancellation on timeout or lost ownership.
type Handler func(context.Context, Job) (Result, error)

// RetryLater reschedules an attempt without charging it against the job's limit.
type RetryLater struct{ Delay time.Duration }

// Error describes why the attempt should be deferred.
func (RetryLater) Error() string { return "job should retry later" }

// TerminalError records a failure that retrying the handler cannot repair.
type TerminalError struct{ Reason string }

// Error returns the handler's safe terminal reason.
func (failure TerminalError) Error() string { return failure.Reason }

// WorkerOptions bounds concurrency, reservation lifetime and handler execution.
type WorkerOptions struct {
	Selection      Selection
	Concurrency    int
	LeaseFor       time.Duration
	AttemptTimeout time.Duration
	RetryAfter     time.Duration
	// MaxJobsPerTick bounds each slot's batch before consulting Redis readiness again.
	// Zero uses the default of five.
	MaxJobsPerTick int
	// StartupDelays optionally specifies the sorted admission offset for every slot.
	StartupDelays []time.Duration
	// Recorded enables SQL history for the selected Redis job names.
	Recorded *RecordedJobs
}

// Worker runs registered handlers only on the configured queue selection.
type Worker struct {
	driver          *Driver
	options         WorkerOptions
	handlers        map[string]Handler
	resultObserver  func(context.Context, Job)
	attemptObserver func(Attempt)
	tickObserver    func(int)
}

// OnResultCommitted sets the observer before Run. It runs once after the current lease stores a
// retained result, and the callback owns any delivery errors.
func (worker *Worker) OnResultCommitted(observer func(context.Context, Job)) {
	worker.resultObserver = observer
}

// OnProcessed installs a concurrent-safe observer for outcomes before starting the worker.
func (worker *Worker) OnProcessed(observer func(Attempt)) {
	worker.attemptObserver = observer
}

// OnTick installs an observer of full worker batches before Run begins.
func (worker *Worker) OnTick(observer func(int)) {
	worker.tickObserver = observer
}

// NewWorker snapshots the handler registration and checks its execution budgets.
func NewWorker(driver *Driver, options WorkerOptions, handlers map[string]Handler) (*Worker, error) {
	if options.Concurrency == 0 {
		options.Concurrency = 1
	}
	if options.LeaseFor == 0 {
		options.LeaseFor = 90 * time.Second
	}
	if options.AttemptTimeout == 0 {
		options.AttemptTimeout = 2 * time.Minute
	}
	if options.RetryAfter == 0 {
		options.RetryAfter = time.Second
	}
	if options.MaxJobsPerTick < 1 {
		options.MaxJobsPerTick = 5
	}
	if driver == nil || options.Concurrency < 1 || options.Concurrency > 1024 || options.LeaseFor < 3*time.Millisecond ||
		options.LeaseFor > 24*time.Hour || options.AttemptTimeout <= 0 || options.RetryAfter < 0 ||
		len(handlers) == 0 && (options.Recorded == nil || len(options.Recorded.Handlers) == 0) {
		return nil, errors.New("invalid Redis queue worker settings")
	}
	if len(options.StartupDelays) != 0 && (len(options.StartupDelays) != options.Concurrency ||
		options.StartupDelays[0] < 0 || !slices.IsSorted(options.StartupDelays)) {
		return nil, errors.New("invalid Redis queue worker startup delays")
	}
	if options.Recorded != nil {
		if options.Recorded.Store == nil {
			return nil, errors.New("recorded Redis workers require a MariaDB run store")
		}
		recorded := *options.Recorded
		recorded.Handlers = maps.Clone(recorded.Handlers)
		for name, handler := range recorded.Handlers {
			if !validLabel(name) || handler == nil || handlers[name] != nil {
				return nil, errors.New("invalid or duplicate recorded Redis job handler")
			}
		}
		options.Recorded = &recorded
	}
	options.Selection.Names = slices.Clone(options.Selection.Names)
	options.Selection.Exclude = slices.Clone(options.Selection.Exclude)
	options.StartupDelays = slices.Clone(options.StartupDelays)
	return &Worker{driver: driver, options: options, handlers: maps.Clone(handlers)}, nil
}

// RunOnce claims at most one currently eligible delivery without waiting for future work.
// A cancellation after admission allows the delivery to settle under its usual deadline.
func (worker *Worker) RunOnce(ctx context.Context) (*Attempt, error) {
	if ctx.Err() != nil {
		return nil, nil
	}
	job, err := worker.claim(ctx, "")
	if err != nil || job == nil {
		return nil, err
	}
	return worker.execute(context.WithoutCancel(ctx), *job)
}

// Run keeps one idle Redis wait per pool, refills free slots and drains admitted work on shutdown.
func (worker *Worker) Run(ctx context.Context) (runErr error) {
	finished := make(chan workerCompletion, worker.options.Concurrency)
	slots := make([]slotBatch, worker.options.Concurrency)
	active := 0
	lastQueue := ""
	checkReadiness := false
	delays := worker.options.StartupDelays
	started := time.Now()
	defer func() {
		for active > 0 {
			runErr = errors.Join(runErr, (<-finished).err)
			active--
		}
	}()
	for ctx.Err() == nil {
		capacity := worker.options.Concurrency
		var nextDelay time.Duration
		if len(delays) > 0 {
			elapsed := time.Since(started)
			capacity, _ = slices.BinarySearch(delays, elapsed)
			for capacity < len(delays) && delays[capacity] <= elapsed {
				capacity++
			}
			if capacity < len(delays) {
				nextDelay = delays[capacity] - elapsed
			} else {
				delays = nil
			}
		}
		slot := slices.IndexFunc(slots[:capacity], func(slot slotBatch) bool { return !slot.active })
		if slot >= 0 && !checkReadiness {
			job, err := worker.claim(ctx, lastQueue)
			if err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return err
			}
			if job != nil {
				lastQueue = job.Queue
				slots[slot].active = true
				active++
				go func() {
					_, err := worker.execute(context.WithoutCancel(ctx), *job)
					finished <- workerCompletion{slot: slot, err: err}
				}()
				continue
			}
			for index := range slots[:capacity] {
				if !slots[index].active {
					slots[index].completed = 0
				}
			}
		}
		var completed workerCompletion
		switch {
		case slot < 0:
			completed = waitForCapacity(ctx, finished, nextDelay)
		case active == 0:
			if err := worker.driver.WaitForWork(ctx, worker.options.Selection, 0); err != nil && ctx.Err() == nil {
				return err
			}
			checkReadiness = false
			continue
		default:
			completed = worker.waitOrFinish(ctx, finished)
		}
		if completed.slot >= 0 {
			active--
		}
		if completed.err != nil {
			return completed.err
		}
		if completed.slot >= 0 {
			slot := &slots[completed.slot]
			slot.active = false
			slot.completed++
			if slot.completed == worker.options.MaxJobsPerTick {
				slot.completed = 0
				checkReadiness = true
				worker.observeTick()
			}
		} else if slot >= 0 {
			checkReadiness = false
		}
	}
	return nil
}

// slotBatch tracks the current batch of one independent Redis execution slot.
type slotBatch struct {
	active    bool
	completed int
}

// workerCompletion ties a finished attempt to the slot it made available again.
type workerCompletion struct {
	slot int
	err  error
}

// observeTick isolates diagnostic observers from the execution and wait paths.
func (worker *Worker) observeTick() {
	if worker.tickObserver != nil {
		defer func() { _ = recover() }()
		worker.tickObserver(worker.options.MaxJobsPerTick)
	}
}

// waitForCapacity waits for a handler to finish or another startup slot to open.
func waitForCapacity(ctx context.Context, finished <-chan workerCompletion, delay time.Duration) workerCompletion {
	var admission <-chan time.Time
	if delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		admission = timer.C
	}
	select {
	case completed := <-finished:
		return completed
	case <-admission:
	case <-ctx.Done():
	}
	return workerCompletion{slot: -1}
}

// claim rotates after the last selected name and checks cancellation before each reservation.
func (worker *Worker) claim(ctx context.Context, lastQueue string) (*Job, error) {
	names, err := worker.driver.selectedNames(ctx, worker.options.Selection)
	if err != nil {
		return nil, err
	}
	start := 0
	if lastQueue != "" {
		if previous := slices.Index(names, lastQueue); previous >= 0 {
			start = (previous + 1) % len(names)
		} else if next := slices.IndexFunc(names, func(name string) bool { return name > lastQueue }); next >= 0 {
			start = next
		}
	}
	for offset := range names {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		name := names[(start+offset)%len(names)]
		job, err := worker.driver.Claim(ctx, name, worker.options.LeaseFor)
		if job != nil || err != nil {
			return job, err
		}
	}
	return nil, nil
}

// waitOrFinish wakes on work or on the first active handler that releases capacity.
func (worker *Worker) waitOrFinish(ctx context.Context, finished <-chan workerCompletion) workerCompletion {
	waitCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	wake := make(chan error, 1)
	go func() { wake <- worker.driver.WaitForWork(waitCtx, worker.options.Selection, 0) }()
	select {
	case err := <-wake:
		if ctx.Err() != nil {
			return workerCompletion{slot: -1}
		}
		return workerCompletion{slot: -1, err: err}
	case completed := <-finished:
		cancel()
		<-wake
		return completed
	case <-ctx.Done():
		<-wake
		return workerCompletion{slot: -1}
	}
}

// execute reports only the outcome observed from this lease's settlement.
func (worker *Worker) execute(ctx context.Context, job Job) (*Attempt, error) {
	status, err := worker.process(ctx, job)
	if err != nil {
		return nil, err
	}
	result := Attempt{ID: job.ID, Queue: job.Queue, Job: job.Payload.Job, Status: status}
	if worker.attemptObserver != nil {
		func() {
			defer func() { _ = recover() }()
			worker.attemptObserver(result)
		}()
	}
	return &result, nil
}

// process runs an attempt and makes its terminal, deferred or retry transition.
func (worker *Worker) process(ctx context.Context, job Job) (string, error) {
	if worker.options.Recorded != nil {
		if recorded := worker.options.Recorded.Handlers[job.Payload.Job]; recorded != nil {
			return worker.processRecorded(ctx, job, recorded)
		}
	}
	handler := worker.handlers[job.Payload.Job]
	if handler == nil {
		committed, err := worker.driver.Fail(ctx, job, "No handler registered for this queue job.")
		return attemptStatus("failed", committed), err
	}
	result, handlerErr, ownershipErr := worker.runHandler(ctx, handler, job)
	if err := ownershipErr; err != nil {
		if errors.Is(err, errLeaseLost) {
			return "lease_lost", nil
		}
		return "", err
	}
	if handlerErr != nil {
		return worker.retry(ctx, job, handlerErr)
	}
	successor, err := nextRecord(job)
	if err != nil {
		return worker.retry(ctx, job, err)
	}
	committed, err := worker.driver.completeDelivery(ctx, job, successor, result)
	if err == nil && committed && result.Value != nil && worker.resultObserver != nil {
		notifyResult(ctx, job, worker.resultObserver)
	}
	return attemptStatus("succeeded", committed), err
}

// nextRecord prepares the first held successor without changing broker state.
func nextRecord(job Job) ([]byte, error) {
	if len(job.Payload.Chained) == 0 {
		return nil, nil
	}
	next := job.Payload.Chained[0]
	record, _, err := dispatchRecord(job.Queue, Envelope{Job: next.Job, DisplayName: next.DisplayName,
		Data: next.Data, MaxTries: job.Payload.MaxTries, Backoff: job.Payload.Backoff, Chained: job.Payload.Chained[1:]}, 0, time.Time{})
	return record, err
}

// runHandler shares cancellation, heartbeat and panic handling across worker registrations.
func (worker *Worker) runHandler(ctx context.Context, handler Handler, job Job) (Result, error, error) {
	attempt, cancelAttempt := context.WithTimeout(ctx, worker.options.AttemptTimeout)
	defer cancelAttempt()
	heartbeat, stopHeartbeat := context.WithCancel(attempt)
	ownership := make(chan error, 1)
	go func() { ownership <- worker.heartbeat(heartbeat, job, cancelAttempt) }()
	result, handlerErr := invokeHandler(attempt, handler, job)
	stopHeartbeat()
	ownershipErr := <-ownership
	if handlerErr == nil && attempt.Err() != nil {
		handlerErr = attempt.Err()
	}
	return result, handlerErr, ownershipErr
}

// attemptStatus distinguishes a committed transition from a stale lease.
func attemptStatus(status string, committed bool) string {
	if !committed {
		return "lease_lost"
	}
	return status
}

// notifyResult isolates callback panics from the worker after the receipt has committed.
func notifyResult(ctx context.Context, job Job, callback func(context.Context, Job)) {
	defer func() { _ = recover() }()
	callback(ctx, job)
}

// invokeHandler turns an application panic into a retryable handler failure.
func invokeHandler(ctx context.Context, handler Handler, job Job) (result Result, err error) {
	defer func() {
		if recover() != nil {
			err = errors.New("queue handler panicked")
		}
	}()
	return handler(ctx, job)
}

var errLeaseLost = errors.New("Redis queue lease was lost")

// heartbeat renews only actively running work and stops application code after lost ownership.
func (worker *Worker) heartbeat(ctx context.Context, job Job, cancel context.CancelFunc) error {
	tick := time.NewTicker(worker.options.LeaseFor / 3)
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
			owned, err := worker.driver.Renew(ctx, job, worker.options.LeaseFor)
			if ctx.Err() != nil {
				return nil
			}
			if err != nil {
				cancel()
				return err
			}
			if !owned {
				cancel()
				return errLeaseLost
			}
		case <-ctx.Done():
			return nil
		}
	}
}

// retry applies the stored attempt policy and distinguishes an intentional deferral.
func (worker *Worker) retry(ctx context.Context, job Job, failure error) (string, error) {
	status, delay := worker.failedDisposition(job, failure)
	switch status {
	case "deferred":
		committed, err := worker.driver.Defer(ctx, job, delay)
		return attemptStatus(status, committed), err
	case "failed":
		committed, err := worker.driver.Fail(ctx, job, failure.Error())
		return attemptStatus(status, committed), err
	default:
		committed, err := worker.driver.Release(ctx, job, delay)
		return attemptStatus(status, committed), err
	}
}

// failedDisposition samples the retry policy once and returns the intended broker transition.
func (worker *Worker) failedDisposition(job Job, failure error) (string, time.Duration) {
	var later RetryLater
	if errors.As(failure, &later) {
		return "deferred", max(0, later.Delay)
	}
	var recordedLater *queue.RetryLater
	if errors.As(failure, &recordedLater) {
		return "deferred", max(0, recordedLater.Delay)
	}
	var terminal TerminalError
	var recordedTerminal *queue.TerminalError
	delay := retryDelay(job, worker.options.RetryAfter)
	deadline := job.Payload.RetryUntil
	if errors.As(failure, &terminal) || errors.As(failure, &recordedTerminal) || job.Attempts >= job.Payload.MaxTries ||
		(deadline != nil && float64(time.Now().Unix())+delay.Seconds() > *deadline) {
		return "failed", 0
	}
	return "released", delay
}

// retryDelay applies the shared linear or exponential envelope policy.
func retryDelay(job Job, fallback time.Duration) time.Duration {
	var policy struct {
		Strategy       string
		InitialSeconds float64
		MaxSeconds     float64
		Jitter         bool
	}
	if json.Unmarshal(job.Payload.Backoff, &policy) != nil || policy.InitialSeconds < 0 || policy.MaxSeconds < policy.InitialSeconds ||
		policy.MaxSeconds > (365*24*time.Hour).Seconds() || (policy.Strategy != "linear" && policy.Strategy != "exponential") {
		return fallback
	}
	if policy.InitialSeconds == 0 {
		return 0
	}
	multiplier := float64(job.Attempts)
	if policy.Strategy == "exponential" {
		multiplier = math.Exp2(multiplier - 1)
	}
	seconds := math.Min(policy.InitialSeconds*multiplier, policy.MaxSeconds)
	if policy.Jitter {
		seconds = seconds / 2 * (1 + rand.Float64())
	}
	return time.Duration(math.Ceil(seconds)) * time.Second
}
