package queue_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/db3ai/framework-go/queue"
)

// TestPoolWorkerRecoversAnInterruptedLease drops a real MariaDB connection
// during one attempt. Later deliveries can finish while the original lease
// remains fenced until its recorded expiry.
func TestPoolWorkerRecoversAnInterruptedLease(t *testing.T) {
	pool, work := setupRecordedQueue(t)
	ctx, stop := context.WithTimeout(t.Context(), 8*time.Second)
	defer stop()
	const lane = "interrupted-pool"
	kind := queue.JobType{Name: "save-summary", Version: 1}
	first, err := work.Dispatch(ctx, lane, kind.Name, kind.Version, []byte(`{}`), queue.Options{})
	if err != nil {
		t.Fatal(err)
	}
	claimed := make(chan struct{})
	interrupt := make(chan struct{})
	ordinary := queue.Worker{Queue: work, Handlers: map[queue.JobType]queue.Handler{
		kind: func(context.Context, queue.Job) error { return nil },
	}}
	handler := queue.LeaseHandler{
		LeaseFor: time.Minute,
		Handle: func(attempt context.Context, lease queue.Lease) (bool, error) {
			if lease.ID != first || lease.Attempts != 1 {
				return ordinary.ProcessClaimed(attempt, lease)
			}
			close(claimed)
			select {
			case <-ctx.Done():
				return false, ctx.Err()
			case <-interrupt:
			}
			connection, err := pool.Conn(ctx)
			if err != nil {
				return false, err
			}
			defer connection.Close()
			var id uint64
			if err := connection.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&id); err != nil {
				return false, err
			}
			if _, err := pool.ExecContext(ctx, fmt.Sprintf("KILL CONNECTION %d", id)); err != nil {
				return false, err
			}
			if _, err := connection.ExecContext(ctx, "SELECT 1"); err != nil {
				return false, err
			}
			return false, errors.New("MariaDB still accepted work on the interrupted connection")
		},
	}
	worker, err := queue.NewPoolWorker(work, queue.WorkerPool{Queues: []string{lane}, Concurrency: 1},
		map[queue.JobType]queue.LeaseHandler{kind: handler}, nil)
	if err != nil {
		t.Fatal(err)
	}
	wake := &queue.WorkSignal{}
	outcomes := make(chan queue.Job, 2)
	done := make(chan struct{})
	var workerError error
	go func() {
		defer close(done)
		workerError = worker.Run(ctx, wake, func(job queue.Job) {
			select {
			case outcomes <- job:
			case <-ctx.Done():
			}
		})
	}()
	t.Cleanup(func() {
		stop()
		select {
		case <-done:
			if workerError != nil {
				t.Error(workerError)
			}
		case <-time.After(5 * time.Second):
			t.Error("the worker did not stop")
		}
	})
	select {
	case <-claimed:
	case <-done:
		t.Fatalf("worker stopped before the first claim: %v", workerError)
	case <-ctx.Done():
		t.Fatal("worker did not claim the first delivery")
	}
	second, err := work.Dispatch(ctx, lane, kind.Name, kind.Version, []byte(`{}`), queue.Options{})
	if err != nil {
		t.Fatal(err)
	}
	close(interrupt)
	// Observe the same running pool producing a committed outcome.
	expect := func(id string, attempts int) {
		select {
		case outcome := <-outcomes:
			if outcome.ID != id || outcome.State != "succeeded" || outcome.Attempts != attempts {
				t.Fatalf("unexpected worker outcome %+v", outcome)
			}
		case <-done:
			t.Fatalf("worker stopped before committing %s: %v", id, workerError)
		case <-ctx.Done():
			t.Fatalf("worker did not commit %s", id)
		}
	}
	expect(second, 1)
	job, err := work.Find(ctx, lane, first)
	if err != nil || job.State != "running" || job.Attempts != 1 {
		t.Fatalf("the interrupted delivery lost its original lease: %+v, %v", job, err)
	}
	if _, err := pool.ExecContext(ctx, "UPDATE db3_go_jobs SET lease_until=UTC_TIMESTAMP(6) WHERE id=?", first); err != nil {
		t.Fatal(err)
	}
	wake.Notify()
	expect(first, 2)
}
