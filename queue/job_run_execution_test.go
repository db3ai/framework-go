package queue_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/queue"
)

var recordedExample = queue.JobType{Name: "RecordedExample", Version: 1}

// TestSharedRecordedJobRunLifecycle uses the same checkpoints and outcomes as the TypeScript run model.
func TestSharedRecordedJobRunLifecycle(t *testing.T) {
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		t.Skip("set DB3_CONTRACTS_DIR for the recorded job lifecycle")
	}
	data, err := os.ReadFile(filepath.Join(root, "fixtures", "job-run-lifecycle-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Version               int
		CheckpointsPerAttempt int
		Cases                 []struct {
			Mode      string
			MaxTries  int
			Statuses  []queue.JobRunStatus
			Attempts  []string
			Completed int
			Events    int
		}
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	if fixture.Version != 1 {
		t.Fatalf("unsupported recorded job lifecycle fixture %d", fixture.Version)
	}
	_, work := setupRecordedQueue(t)
	worker := queue.Worker{Queue: work, LeaseFor: time.Minute, RecordedHandlers: map[queue.JobType]queue.RecordedHandler{
		recordedExample: func(ctx context.Context, execution *queue.JobRunExecution) error {
			run, err := execution.Run(ctx)
			if err != nil {
				return err
			}
			// Each callback must merge against the newest committed checkpoint.
			results := make(chan error, fixture.CheckpointsPerAttempt)
			for range fixture.CheckpointsPerAttempt {
				go func() { results <- execution.Checkpoint(ctx, addCheckpoint) }()
			}
			for range fixture.CheckpointsPerAttempt {
				if err := <-results; err != nil {
					return err
				}
			}
			switch run.Input["mode"] {
			case "retry":
				if run.Attempt == 1 {
					return errors.New("temporary failure")
				}
			case "defer":
				if run.Attempt == 1 {
					return &queue.RetryLater{Reason: "provider unavailable"}
				}
			case "terminal":
				return &queue.TerminalError{Reason: "provider balance exhausted"}
			case "blocked":
				return &queue.BlockJobRun{Reason: "operator review required"}
			case "cancel":
				if _, err := work.RequestJobRunCancellation(ctx, run.TenantID, run.ID); err != nil {
					return err
				}
				return execution.AssertActive(ctx)
			}
			return execution.Log(ctx, queue.JobRunInfo, "Work saved", nil)
		},
	}}
	for _, example := range fixture.Cases {
		t.Run(example.Mode, func(t *testing.T) {
			ctx := t.Context()
			id, delivery := dispatchExampleRun(t, work, example.Mode, example.Mode, example.MaxTries)
			job, err := work.Find(ctx, example.Mode, delivery)
			if err != nil {
				t.Fatal(err)
			}
			var reference map[string]string
			if err := json.Unmarshal(job.Payload, &reference); err != nil || !reflect.DeepEqual(reference, map[string]string{"runId": id, "deliveryKey": delivery}) {
				t.Fatalf("stored queue payload %s: %v", job.Payload, err)
			}
			assertJobRun(t, work, id, queue.JobRunWaiting, 0)
			if _, err := work.EnqueueJobRun(ctx, "tenant", id, example.Mode, recordedExample.Version, queue.Options{}); !errors.Is(err, queue.ErrJobRunDispatched) {
				t.Fatalf("published a duplicate delivery: %v", err)
			}
			for index, status := range example.Statuses {
				settled, err := worker.ProcessOne(ctx, example.Mode)
				if !settled {
					t.Fatalf("attempt %d did not settle: %v", index+1, err)
				}
				assertJobRun(t, work, id, status, (index+1)*fixture.CheckpointsPerAttempt)
			}
			saved := assertJobRun(t, work, id, example.Statuses[len(example.Statuses)-1], example.Completed)
			if saved.Input["mode"] != example.Mode || saved.Progress.State["saved"] != float64(example.Completed) {
				t.Fatalf("saved progress does not match: %+v", saved)
			}
			assertAttemptStatuses(t, work, id, example.Attempts...)
			events, err := work.JobRunEvents(ctx, "tenant", id, "")
			if err != nil || len(events) != example.Events {
				t.Fatalf("got %d events, want %d: %v", len(events), example.Events, err)
			}
			if _, err := work.FindJobRun(ctx, "Tenant", id); !errors.Is(err, queue.ErrJobRunNotFound) {
				t.Fatalf("run was visible outside its tenant: %v", err)
			}
			if seen, err := work.JobRunAttempts(ctx, "Tenant", id, 0); err != nil || len(seen) != 0 {
				t.Fatalf("attempts were visible outside their tenant: %+v, %v", seen, err)
			}
			if seen, err := work.JobRunEvents(ctx, "Tenant", id, ""); err != nil || len(seen) != 0 {
				t.Fatalf("events were visible outside their tenant: %+v, %v", seen, err)
			}
			if example.Mode == "terminal" {
				if _, err := work.RetryFailed(ctx, example.Mode, delivery, queue.RetryOptions{}); !errors.Is(err, queue.ErrFailedJobNotFound) {
					t.Fatalf("recorded failure entered the ordinary replay path: %v", err)
				}
			}
		})
	}
	// A rejected queue insert leaves an inspectable run without a delivery key.
	id, err := work.CreateJobRun(t.Context(), queue.NewJobRun{JobType: recordedExample.Name, TenantID: "tenant"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := work.EnqueueJobRun(t.Context(), "tenant", id, "invalid queue name", 1, queue.Options{}); err == nil {
		t.Fatal("invalid destination was accepted")
	}
	undelivered := assertJobRun(t, work, id, queue.JobRunFailed, 0)
	if undelivered.DeliveryKey != "" || undelivered.Error == "" {
		t.Fatalf("dispatch failure lost its history: %+v", undelivered)
	}
}

// TestRecordedJobRunLeaseRecovery verifies atomic settlement and stale worker fencing.
func TestRecordedJobRunLeaseRecovery(t *testing.T) {
	pool, work := setupRecordedQueue(t)
	ctx := t.Context()
	var old *queue.JobRunExecution
	worker := queue.Worker{Queue: work, LeaseFor: time.Minute, RecordedHandlers: map[queue.JobType]queue.RecordedHandler{
		recordedExample: func(ctx context.Context, execution *queue.JobRunExecution) error {
			if old == nil {
				old = execution
			}
			return execution.Checkpoint(ctx, addCheckpoint)
		},
	}}
	id, delivery := dispatchExampleRun(t, work, "recovery", "complete", 2)
	retentionExec(t, pool, `CREATE TRIGGER deny_run_completion BEFORE UPDATE ON job_runs FOR EACH ROW
		BEGIN IF NEW.status='completed' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='reject run settlement'; END IF; END`)
	lease, err := work.Claim(ctx, "recovery", time.Minute)
	if err != nil || lease == nil {
		t.Fatalf("claim: %v", err)
	}
	if err := work.Finish(ctx, *lease, true, 0); !errors.Is(err, queue.ErrRecordedJobSettlement) {
		t.Fatalf("standalone settlement bypassed recorded history: %v", err)
	}
	if settled, err := worker.ProcessClaimed(ctx, *lease); settled || err == nil {
		t.Fatalf("worker reported a rolled-back settlement: %v, %v", settled, err)
	}
	if state, err := work.Find(ctx, "recovery", delivery); err != nil || state.State != "running" {
		t.Fatalf("queue settlement was not rolled back: %+v, %v", state, err)
	}
	assertJobRun(t, work, id, queue.JobRunRunning, 1)
	assertAttemptStatuses(t, work, id, "running")
	if settled, err := worker.ProcessClaimed(ctx, *lease); settled || !errors.Is(err, queue.ErrLeaseLost) {
		t.Fatalf("same lease was admitted twice: %v, %v", settled, err)
	}
	retentionExec(t, pool, "DROP TRIGGER deny_run_completion")
	retentionExec(t, pool, "UPDATE db3_go_jobs SET lease_until=TIMESTAMPADD(SECOND,-1,UTC_TIMESTAMP(6)) WHERE id=?", delivery)
	if settled, err := worker.ProcessOne(ctx, "recovery"); !settled || err != nil {
		t.Fatalf("replacement did not complete: %v, %v", settled, err)
	}
	if err := old.Checkpoint(ctx, addCheckpoint); !errors.Is(err, queue.ErrLeaseLost) {
		t.Fatalf("expired execution wrote a stale checkpoint: %v", err)
	}
	assertJobRun(t, work, id, queue.JobRunCompleted, 2)
	assertAttemptStatuses(t, work, id, "interrupted", "completed")
}

// TestRecordedJobRunCancelsChildren records a real child through active handler context.
func TestRecordedJobRunCancelsChildren(t *testing.T) {
	_, work := setupRecordedQueue(t)
	ctx := t.Context()
	var childID string
	var childCalls int
	worker := queue.Worker{Queue: work, LeaseFor: time.Minute, RecordedHandlers: map[queue.JobType]queue.RecordedHandler{
		recordedExample: func(ctx context.Context, execution *queue.JobRunExecution) error {
			run, err := execution.Run(ctx)
			if err != nil {
				return err
			}
			if run.ParentRunID != "" {
				childCalls++
				return nil
			}
			childID, err = work.CreateJobRun(ctx, queue.NewJobRun{JobType: recordedExample.Name, TenantID: run.TenantID})
			if err != nil {
				return err
			}
			if _, err := work.EnqueueJobRun(ctx, run.TenantID, childID, "child", 1, queue.Options{}); err != nil {
				return err
			}
			_, err = work.RequestJobRunCancellation(ctx, run.TenantID, run.ID)
			return err
		},
	}}
	parent, _ := dispatchExampleRun(t, work, "parent", "complete", 1)
	if settled, err := worker.ProcessOne(ctx, "parent"); !settled || err != nil {
		t.Fatalf("parent did not settle: %v, %v", settled, err)
	}
	assertJobRun(t, work, parent, queue.JobRunCancelled, 0)
	if settled, err := worker.ProcessOne(ctx, "child"); !settled || !errors.Is(err, queue.ErrJobRunCancelled) {
		t.Fatalf("child did not honor ancestor cancellation: %v, %v", settled, err)
	}
	child := assertJobRun(t, work, childID, queue.JobRunCancelled, 0)
	if child.ParentRunID != parent || childCalls != 0 || queue.CurrentJobRun(ctx) != nil {
		t.Fatalf("invalid ancestry, handler admission or leaked attempt context: %+v, %d", child, childCalls)
	}
}

// setupRecordedQueue installs queue and retained history on one disposable pool.
func setupRecordedQueue(t *testing.T) (*sql.DB, *queue.Queue) {
	t.Helper()
	if os.Getenv("DB3_TEST_DSN") == "" {
		t.Skip("set DB3_TEST_DSN for the recorded job lifecycle")
	}
	pool := openJobRunFixture(t)
	if _, err := migrations.Apply(t.Context(), pool, migrations.Policy{}, queue.Migrations(), queue.JobRunHistoryMigrations()); err != nil {
		t.Fatal(err)
	}
	work, err := queue.New(pool)
	if err != nil {
		t.Fatal(err)
	}
	return pool, work
}

// addCheckpoint advances one unit using the checkpoint supplied by the store.
func addCheckpoint(progress *queue.JobRunProgress) {
	progress.Completed++
	progress.State = map[string]any{"saved": progress.Completed}
}

// dispatchExampleRun returns both IDs after normal production acceptance.
func dispatchExampleRun(t *testing.T, work *queue.Queue, lane, mode string, tries int) (string, string) {
	t.Helper()
	id, err := work.CreateJobRun(t.Context(), queue.NewJobRun{
		JobType: recordedExample.Name, TenantID: "tenant", Input: map[string]any{"mode": mode},
	})
	if err != nil {
		t.Fatal(err)
	}
	delivery, err := work.EnqueueJobRun(t.Context(), "tenant", id, lane, recordedExample.Version, queue.Options{
		MaxAttempts: tries, FailOnExpiredFinalAttempt: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	return id, delivery
}

// assertJobRun reads the durable status and progress through the tenant-scoped API.
func assertJobRun(t *testing.T, work *queue.Queue, id string, status queue.JobRunStatus, completed int) queue.JobRun {
	t.Helper()
	run, err := work.FindJobRun(t.Context(), "tenant", id)
	if err != nil || run.Status != status || run.Progress.Completed != completed {
		t.Fatalf("run %s has status %q and %d units, want %q and %d: %v", id, run.Status, run.Progress.Completed, status, completed, err)
	}
	return run
}

// assertAttemptStatuses compares the ordered retained outcomes, including interrupted attempts.
func assertAttemptStatuses(t *testing.T, work *queue.Queue, id string, expected ...string) {
	t.Helper()
	attempts, err := work.JobRunAttempts(t.Context(), "tenant", id, 0)
	if err != nil {
		t.Fatal(err)
	}
	statuses := make([]string, 0, len(attempts))
	for _, attempt := range attempts {
		statuses = append(statuses, attempt.Status)
	}
	if !reflect.DeepEqual(statuses, expected) {
		t.Fatalf("run %s attempts %v, want %v", id, statuses, expected)
	}
}
