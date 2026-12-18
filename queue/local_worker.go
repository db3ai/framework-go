package queue

import (
	"context"
	"os"
	"sync"
	"time"
)

// WorkLocal runs one same-process slot using committed wakeups and stored deadlines.
// Cancellation stops admission. A callback with a claimed job can finish and
// settle it within the job's lease. Connection failures retry on the same pool.
func (queue *Queue) WorkLocal(ctx context.Context, name string, wake <-chan struct{}, work func(context.Context) (bool, error)) error {
	presence := queue.startWorkerPresence(WorkerPool{Queues: []string{name}, Concurrency: 1}, "")
	interval := WorkerPool{}.withConsoleSettings(workerInterval(os.Getenv("QUEUE_WORKER_INTERVAL_MS")), 0).Interval
	batchLimit := WorkerBatchLimit()
	completed := 0
	var reconnect connectionRetry
	defer presence.close()
	stopObserving := context.AfterFunc(ctx, presence.stopping)
	defer stopObserving()
	attemptContext := context.WithoutCancel(ctx)
	for ctx.Err() == nil {
		observation := &localClaimObservation{presence: presence, queueName: name, admission: ctx}
		worked, err := work(context.WithValue(attemptContext, localClaimKey{}, observation))
		attempts := observation.finish(ctx, worked)
		if ctx.Err() != nil {
			return nil
		}
		var delay time.Duration
		var scheduled bool
		if err == nil && !worked {
			delay, scheduled, err = queue.NextAttemptDelay(ctx, name)
		}
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if !reconnect.failed(ctx, err) {
				return err
			}
			waitForWork(ctx, nil, time.Until(reconnect.next), true)
			continue
		}
		reconnect.restored()
		if worked {
			completed += attempts
			if completed >= batchLimit {
				waitForWork(ctx, nil, interval, true)
				completed = 0
			}
			continue
		}
		completed = 0
		waitForWork(ctx, wake, delay, scheduled)
	}
	return nil
}

type localClaimKey struct{}

// localClaimObservation scopes legacy callback claims to this queue and invocation.
type localClaimObservation struct {
	mu        sync.Mutex
	presence  *workerPresence
	queueName string
	admission context.Context
	attempts  []workerAttempt
	finished  bool
}

// track records a committed claim made by this active WorkLocal callback.
func (observation *localClaimObservation) track(lease *Lease) {
	observation.mu.Lock()
	defer observation.mu.Unlock()
	if !observation.finished {
		observation.attempts = append(observation.attempts, observation.presence.track(lease))
	}
}

// finish closes the scope on callback return and counts its actual claimed attempts.
func (observation *localClaimObservation) finish(ctx context.Context, worked bool) int {
	observation.mu.Lock()
	observation.finished = true
	attempts := observation.attempts
	observation.mu.Unlock()
	for _, attempt := range attempts {
		var outcome string
		if worked {
			outcome = observation.presence.queue.committedWorkerOutcome(ctx, attempt)
		}
		observation.presence.finish(attempt, outcome)
	}
	return len(attempts)
}

// waitForWork sleeps until a committed acceptance, the next due database row
// or shutdown. A short delay on already due rows lets concurrent claims settle.
func waitForWork(ctx context.Context, wake <-chan struct{}, delay time.Duration, scheduled bool) {
	var due <-chan time.Time
	if scheduled {
		timer := time.NewTimer(max(delay, 10*time.Millisecond))
		defer timer.Stop()
		due = timer.C
	}
	select {
	case <-ctx.Done():
	case <-wake:
	case <-due:
	}
}
