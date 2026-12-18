package queue

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"
)

// LeaseHandler binds an installed job type to its normal lease and settlement path.
type LeaseHandler struct {
	LeaseFor time.Duration
	// Handle returns true after settling the attempt, even when the job itself failed.
	Handle func(context.Context, Lease) (bool, error)
}

// QueueRecovery reconciles a terminal lease with application state when a queue is idle.
type QueueRecovery func(context.Context) (bool, error)

// WorkSignal coalesces a committed-work notification for all subscribed pools.
type WorkSignal struct {
	mu      sync.Mutex
	changed chan struct{}
}

// Listen receives the next notification. Subscribe before reading queue state.
func (signal *WorkSignal) Listen() <-chan struct{} {
	signal.mu.Lock()
	defer signal.mu.Unlock()
	if signal.changed == nil {
		signal.changed = make(chan struct{})
	}
	return signal.changed
}

// Notify wakes each current subscriber without retaining application payloads.
func (signal *WorkSignal) Notify() {
	signal.mu.Lock()
	defer signal.mu.Unlock()
	if signal.changed != nil {
		close(signal.changed)
		signal.changed = nil
	}
}

// PoolWorker supervises leased MariaDB work using registered application handlers.
type PoolWorker struct {
	work     *Queue
	pool     WorkerPool
	handlers map[JobType]LeaseHandler
	recovery map[string]QueueRecovery
	name     string
	onTick   func(int)
}

// NewPoolWorker freezes the queue selection and installed lease handlers before claiming work.
func NewPoolWorker(work *Queue, pool WorkerPool, handlers map[JobType]LeaseHandler, recovery map[string]QueueRecovery) (*PoolWorker, error) {
	if work == nil {
		return nil, errors.New("a database queue is required for a worker pool")
	}
	pool, err := normalizeWorkerPool(pool, "default")
	if err != nil {
		return nil, err
	}
	for _, name := range slices.Concat(pool.Queues, pool.Exclude) {
		if !identifier(name, 80) {
			return nil, errors.New("invalid named MariaDB queue")
		}
	}
	for job, handler := range handlers {
		if !job.Valid() || handler.Handle == nil || handler.LeaseFor < time.Second || handler.LeaseFor > time.Hour {
			return nil, errors.New("invalid MariaDB worker handler registration")
		}
	}
	for name, recover := range recovery {
		if !identifier(name, 80) || recover == nil {
			return nil, errors.New("invalid MariaDB queue recovery registration")
		}
	}
	return &PoolWorker{work: work, pool: pool, handlers: maps.Clone(handlers), recovery: maps.Clone(recovery)}, nil
}

// WithName returns a worker with the given process label for durable observations.
func (worker PoolWorker) WithName(name string) *PoolWorker {
	worker.name = name
	return &worker
}

// WithTickObserver returns a worker that reports full per-slot batches before waiting again.
func (worker PoolWorker) WithTickObserver(observer func(int)) *PoolWorker {
	worker.onTick = observer
	return &worker
}

// WorkOnce settles one available job, or checks the application's expired work before exiting.
func (worker *PoolWorker) WorkOnce(ctx context.Context) (*Job, error) {
	if ctx.Err() != nil {
		return nil, nil
	}
	names, err := worker.names(ctx)
	if err != nil {
		return nil, err
	}
	lease, _, err := worker.take(ctx, names, "")
	if err != nil || lease == nil {
		return nil, err
	}
	settled, err := worker.handle(context.WithoutCancel(ctx), *lease)
	if err != nil {
		return nil, err
	}
	job, err := worker.outcome(context.WithoutCancel(ctx), *lease, settled)
	return &job, err
}

// Run uses committed wakeups and stored deadlines, and drains claimed handlers after shutdown.
// The optional observer reads the persisted job after the current attempt finishes.
// Connection failures pause new claims and leave uncertain outcomes to stored lease recovery.
func (worker *PoolWorker) Run(ctx context.Context, wake *WorkSignal, observe func(Job)) (runErr error) {
	if wake == nil {
		return errors.New("a work signal is required for continuous queue execution")
	}
	presence := worker.work.startWorkerPresence(worker.pool, worker.name)
	finished := make(chan workerCompletion, worker.pool.Concurrency)
	active := 0
	lastQueue := ""
	var reconnect connectionRetry
	slots := worker.pool.startSlots(time.Now())
	cooldown := worker.pool.Interval
	if cooldown == 0 {
		cooldown = time.Second
	}
	defer func() {
		presence.stopping()
		for active > 0 {
			if err := (<-finished).err; !connectionUnavailable(err) {
				runErr = errors.Join(runErr, err)
			}
			active--
		}
		presence.close()
	}()
	for ctx.Err() == nil {
		now := time.Now()
		slot, nextAdmission := slots.next(now)
		var changed <-chan struct{}
		var delay time.Duration
		scheduled := !nextAdmission.IsZero()
		if scheduled {
			delay = nextAdmission.Sub(now)
		}
		if slot >= 0 && !reconnect.next.After(now) {
			changed = wake.Listen()
			available, err := worker.checkQueue(ctx, lastQueue)
			if err != nil {
				if !reconnect.failed(ctx, err) {
					return worker.admissionError(ctx, err)
				}
			} else {
				reconnect.restored()
				if lease := available.lease; lease != nil {
					lastQueue = lease.Queue
					slots.admit(slot, time.Now())
					active++
					attempt := presence.track(lease)
					go func() {
						err := worker.finish(context.WithoutCancel(ctx), *lease, wake, observe, presence, attempt)
						finished <- workerCompletion{slot: slot, at: time.Now(), err: err}
					}()
					continue
				}
				if available.recovered {
					wake.Notify()
					continue
				}
				slots.resetIdle(now)
				delay, scheduled = available.delay, available.scheduled
				if scheduled && delay <= 0 {
					delay = worker.pool.Interval
					if delay == 0 {
						delay = 10 * time.Millisecond
					}
				}
			}
		}
		if slot >= 0 && !reconnect.next.IsZero() {
			changed, delay, scheduled = nil, time.Until(reconnect.next), true
		}
		completed := waitForPool(ctx, changed, finished, delay, scheduled)
		if completed.slot >= 0 {
			active--
			if completed.err != nil && !reconnect.failed(ctx, completed.err) {
				return completed.err
			}
			if slots[completed.slot].finish(completed.at, worker.pool.MaxJobsPerTick, cooldown) {
				worker.observeTick()
			}
		}
	}
	return nil
}

// poolCheck carries either a claimed or recovered delivery or the next due time.
type poolCheck struct {
	lease     *Lease
	recovered bool
	delay     time.Duration
	scheduled bool
}

// checkQueue observes a stable selection and reads deadlines only when no work was admitted.
func (worker *PoolWorker) checkQueue(ctx context.Context, lastQueue string) (poolCheck, error) {
	names, err := worker.names(ctx)
	if err != nil {
		return poolCheck{}, err
	}
	lease, recovered, err := worker.take(ctx, names, lastQueue)
	if err != nil || lease != nil || recovered {
		return poolCheck{lease: lease, recovered: recovered}, err
	}
	delay, scheduled, err := worker.nextDeadline(ctx, names)
	return poolCheck{delay: delay, scheduled: scheduled}, err
}

// observeTick isolates diagnostic callbacks from claim admission and shutdown.
func (worker *PoolWorker) observeTick() {
	if worker.onTick != nil {
		defer func() { _ = recover() }()
		worker.onTick(worker.pool.MaxJobsPerTick)
	}
}

// names snapshots eligible lanes. Explicit selections preserve caller order.
func (worker *PoolWorker) names(ctx context.Context) ([]string, error) {
	names := slices.Clone(worker.pool.Queues)
	if worker.pool.All {
		var err error
		names, err = worker.work.QueueNames(ctx)
		if err != nil {
			return nil, err
		}
		for name := range worker.recovery {
			if !slices.Contains(names, name) {
				names = append(names, name)
			}
		}
		slices.Sort(names)
	}
	return slices.DeleteFunc(names, func(name string) bool { return slices.Contains(worker.pool.Exclude, name) }), nil
}

// take rotates fairly and uses the existing atomic reservation for every selected queue.
func (worker *PoolWorker) take(ctx context.Context, names []string, last string) (*Lease, bool, error) {
	start := 0
	if last != "" {
		if index := slices.Index(names, last); index >= 0 {
			start = (index + 1) % len(names)
		} else if next := slices.IndexFunc(names, func(name string) bool { return name > last }); next >= 0 {
			start = next
		}
	}
	for offset := range names {
		if ctx.Err() != nil {
			return nil, false, nil
		}
		name := names[(start+offset)%len(names)]
		// Await an already-started claim so graceful shutdown does not discard its lease.
		claim, cancel := context.WithTimeout(context.WithoutCancel(ctx), workerClaimTimeout)
		lease, err := worker.work.claimWith(claim, name, worker.leaseFor)
		cancel()
		if err != nil || lease != nil {
			return lease, false, err
		}
		if recover := worker.recovery[name]; recover != nil {
			if recovered, err := recover(ctx); err != nil || recovered {
				return nil, recovered, err
			}
		}
	}
	return nil, false, nil
}

// leaseFor preserves the job-specific attempt deadline, including custom AI or workflow handlers.
func (worker *PoolWorker) leaseFor(job JobType) time.Duration {
	if handler, ok := worker.handlers[job]; ok {
		return handler.LeaseFor
	}
	return time.Minute
}

// handle distinguishes a recorded job failure or a replaced lease from an operational error.
func (worker *PoolWorker) handle(ctx context.Context, lease Lease) (settled bool, err error) {
	defer func() {
		if recover() != nil {
			settled, err = false, errors.New("MariaDB queue handler panicked")
		}
	}()
	handler, installed := worker.handlers[JobType{Name: lease.Name, Version: lease.Version}]
	if !installed {
		handler = Worker{Queue: worker.work, RetryAfter: time.Second}.LeaseHandler()
	}
	settled, err = handler.Handle(ctx, lease)
	if settled || errors.Is(err, ErrLeaseLost) {
		err = nil
	}
	return settled, err
}

// finish wakes sibling pools after a settlement and publishes the current job state when requested.
func (worker *PoolWorker) finish(ctx context.Context, lease Lease, wake *WorkSignal, observe func(Job), presence *workerPresence, attempt workerAttempt) (err error) {
	var outcome string
	defer func() {
		presence.finish(attempt, outcome)
		if recover() != nil {
			err = errors.New("MariaDB queue handler panicked")
		}
	}()
	settled, err := worker.handle(ctx, lease)
	if err != nil {
		return err
	}
	if settled {
		outcome = attempt.outcome()
	}
	wake.Notify()
	if observe != nil {
		job, err := worker.outcome(ctx, lease, settled)
		if err != nil {
			return err
		}
		observe(job)
	}
	return nil
}

// outcome reads settled state without attributing another worker's result to a lost lease.
func (worker *PoolWorker) outcome(ctx context.Context, lease Lease, settled bool) (Job, error) {
	if !settled {
		job := lease.Job
		job.State = "lease_lost"
		return job, nil
	}
	return worker.work.Find(ctx, lease.Queue, lease.ID)
}

// nextDeadline uses the same database-clock deadlines as the single-queue worker.
func (worker *PoolWorker) nextDeadline(ctx context.Context, names []string) (time.Duration, bool, error) {
	var minimum time.Duration
	var scheduled bool
	for _, name := range names {
		delay, due, err := worker.work.NextAttemptDelay(ctx, name)
		if err != nil {
			return 0, false, err
		}
		if due && (!scheduled || delay < minimum) {
			minimum, scheduled = delay, true
		}
	}
	return minimum, scheduled, nil
}

// admissionError treats cancellation of reads as shutdown while preserving database failures.
func (worker *PoolWorker) admissionError(ctx context.Context, err error) error {
	if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		return nil
	}
	return fmt.Errorf("MariaDB worker admission failed: %w", err)
}

// workerCompletion identifies the exact slot freed by an attempt.
type workerCompletion struct {
	slot int
	at   time.Time
	err  error
}

// waitForPool wakes on a post-commit signal, job completion, a deadline or shutdown.
func waitForPool(ctx context.Context, wake <-chan struct{}, finished <-chan workerCompletion, delay time.Duration, scheduled bool) workerCompletion {
	var due <-chan time.Time
	if scheduled {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		due = timer.C
	}
	select {
	case <-ctx.Done():
	case <-wake:
	case <-due:
	case completed := <-finished:
		return completed
	}
	return workerCompletion{slot: -1}
}
