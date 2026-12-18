package queue_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/db3ai/framework-go/queue"
)

// verifyWorkerPresence checks the operator view while independent attempts drain.
func verifyWorkerPresence(t *testing.T, pool *sql.DB, work *queue.Queue, identity string) {
	t.Helper()
	ctx := t.Context()
	name := "presence-" + identity
	ignored := "ignored-" + identity
	claims := make(chan string, 2)
	released := make(chan struct{})
	release := sync.OnceFunc(func() { close(released) })
	jobType := queue.JobType{Name: "observed", Version: 1}
	worker := queue.Worker{Queue: work, LeaseFor: time.Minute, Handlers: map[queue.JobType]queue.Handler{
		jobType: func(ctx context.Context, job queue.Job) error {
			claims <- job.ID
			select {
			case <-released:
			case <-ctx.Done():
				return ctx.Err()
			}
			if bytes.Contains(job.Payload, []byte(`"reject"`)) {
				return errors.New("private failure")
			}
			return nil
		},
	}}
	selected := queue.WorkerPool{Queues: []string{name, ignored}, Exclude: []string{ignored}, Concurrency: 2, MaxJobsPerTick: 1}
	runner, err := queue.NewPoolWorker(work, selected, map[queue.JobType]queue.LeaseHandler{jobType: worker.LeaseHandler()}, nil)
	if err != nil {
		t.Fatal(err)
	}
	run, stop := context.WithCancel(ctx)
	wake := &queue.WorkSignal{}
	done := make(chan struct{})
	var runErr error
	go func() {
		defer close(done)
		runErr = runner.WithName(name).Run(run, wake, nil)
	}()
	t.Cleanup(func() {
		stop()
		release()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("worker did not finish cleanup")
		}
	})
	idle := awaitWorkerRecord(t, work, name, "idle")
	if idle.PID != os.Getpid() || idle.Concurrency != 2 || idle.Hostname == "" || idle.StartedAtMS <= 0 ||
		!slices.Equal(idle.Queues, selected.Queues) || !slices.Equal(idle.ExcludeQueues, selected.Exclude) || idle.LastJobAtMS != nil {
		t.Fatalf("unexpected initial presence: %+v", idle)
	}
	first, err := work.Dispatch(ctx, name, jobType.Name, jobType.Version, []byte(`{"private":"notes fixture"}`), queue.Options{})
	if err != nil {
		t.Fatal(err)
	}
	second, err := work.Dispatch(ctx, name, jobType.Name, jobType.Version, []byte(`{"reject":true}`), queue.Options{MaxAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	wake.Notify()
	claimDeadline := time.After(5 * time.Second)
	claimed := map[string]bool{}
	for range 2 {
		select {
		case job := <-claims:
			claimed[job] = true
		case <-claimDeadline:
			t.Fatal("two concurrent jobs did not start")
		}
	}
	if !claimed[first] || !claimed[second] {
		t.Fatalf("unexpected claims: %v", claimed)
	}
	busy := awaitWorkerRecord(t, work, name, "busy")
	if busy.ID != idle.ID || len(busy.ActiveJobs) == 0 || busy.HeartbeatAtMS < idle.HeartbeatAtMS {
		t.Fatalf("busy worker lost its invocation or claims: %+v", busy)
	}
	stop()
	stopping := awaitWorkerRecord(t, work, name, "stopping")
	active := map[string]bool{}
	for _, job := range stopping.ActiveJobs {
		active[job.ID] = job.Queue == name
	}
	if !active[first] || !active[second] || len(stopping.ActiveJobs) != 2 {
		t.Fatalf("drain lost an active slot: %+v", stopping)
	}
	raw, err := json.Marshal(stopping)
	if err != nil || bytes.Contains(raw, []byte("private")) || bytes.Contains(raw, []byte("reject")) {
		t.Fatalf("worker observations exposed job data: %s, %v", raw, err)
	}
	release()
	select {
	case <-done:
		if runErr != nil {
			t.Fatal(runErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not drain")
	}
	final := awaitWorkerRecord(t, work, name, "stopped")
	if len(final.ActiveJobs) != 0 || final.Processed != 1 || final.Failed != 1 || final.LastJobAtMS == nil {
		t.Fatalf("drained worker did not report both terminal outcomes: %+v", final)
	}
	if _, err := pool.ExecContext(ctx, `UPDATE db3_go_queue_workers SET status='busy', heartbeat_at_ms=heartbeat_at_ms-120000 WHERE id=?`, final.ID); err != nil {
		t.Fatal(err)
	}
	_ = awaitWorkerRecord(t, work, name, "offline")
	if job, err := work.Find(ctx, name, first); err != nil || job.State != "succeeded" {
		t.Fatalf("observation must not affect the job: %v, %v", job.State, err)
	}
}

// awaitWorkerRecord waits for a persisted phase without assuming goroutine scheduling.
func awaitWorkerRecord(t *testing.T, work *queue.Queue, name, status string) queue.WorkerRecord {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	check := time.NewTicker(10 * time.Millisecond)
	defer check.Stop()
	var observed string
	for {
		records, err := work.WorkerRecords(ctx, 90*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		for _, record := range records {
			if record.Name == name {
				if record.Status == status {
					return record
				}
				observed = record.Status
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("worker phase %q did not reach %q", observed, status)
		case <-check.C:
		}
	}
}
