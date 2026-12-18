package queue_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/db3ai/framework-go/internal/testdb"
	"github.com/db3ai/framework-go/queue"
)

// TestSharedQueueReplay checks operator replay using the same Notes payload as both peer editions.
func TestSharedQueueReplay(t *testing.T) {
	pool := testdb.Open(t, "queue_replay")
	ctx := t.Context()
	work, err := queue.New(pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := work.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		SourceQueue, RetryQueue, Job, Failure string
		Data                                  json.RawMessage
		SourceAttempts, RetryAttempts         int
		FirstAttempt, DelaySeconds            int
	}
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		root = filepath.Join("..", "contracts")
	}
	raw, err := os.ReadFile(filepath.Join(root, "fixtures", "queue-replay.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	legacy, err := work.Dispatch(ctx, fixture.SourceQueue, fixture.Job, 1, fixture.Data, queue.Options{})
	if err != nil {
		t.Fatal(err)
	}
	// Emulate a retained row written by a worker before terminal timestamps existed.
	if _, err := pool.ExecContext(ctx, "UPDATE db3_go_jobs SET state='failed',last_error='Legacy failure' WHERE id=?", legacy); err != nil {
		t.Fatal(err)
	}
	dispatch := queue.Options{MaxAttempts: fixture.SourceAttempts, IdempotencyKey: "original"}
	original, err := work.Dispatch(ctx, fixture.SourceQueue, fixture.Job, 1, fixture.Data, dispatch)
	if err != nil {
		t.Fatal(err)
	}
	cause := errors.New(fixture.Failure)
	worker := queue.Worker{Queue: work, LeaseFor: time.Minute, Handlers: map[queue.JobType]queue.Handler{
		// A currently reserved delivery cannot appear in the failed collection or be replayed.
		{Name: fixture.Job, Version: 1}: func(ctx context.Context, job queue.Job) error {
			if job.ID != original {
				t.Errorf("worker received an unexpected delivery: %s", job.ID)
			}
			if _, err := work.RetryFailed(ctx, job.Queue, job.ID, queue.RetryOptions{}); !errors.Is(err, queue.ErrFailedJobNotFound) {
				t.Errorf("a running delivery could be replayed: %v", err)
			}
			if active, err := work.FailedJob(ctx, job.Queue, job.ID); err != nil || active != nil {
				t.Errorf("a running delivery appeared as a failure: %v, %v", active, err)
			}
			return cause
		},
	}}
	if processed, err := worker.ProcessOne(ctx, fixture.SourceQueue); !processed || !errors.Is(err, cause) {
		t.Fatalf("worker did not record the original failure: %v", err)
	}
	failed, err := work.Find(ctx, fixture.SourceQueue, original)
	if err != nil || failed.State != "failed" {
		t.Fatalf("could not inspect the original failure: %v", err)
	}
	recent, err := work.FailedJobs(ctx, 1)
	if err != nil || len(recent) != 1 || recent[0].ID != original || recent[0].FailedAt == nil ||
		recent[0].Exception != fixture.Failure || !bytes.Equal(recent[0].Payload, fixture.Data) {
		t.Fatalf("could not read the newest retained failure with its time and payload: %+v, %v", recent, err)
	}
	if other, err := work.FailedJob(ctx, fixture.RetryQueue, original); err != nil || other != nil {
		t.Fatalf("inspection read a different queue's failure: %v, %v", other, err)
	}
	summaries, err := work.FailureSummaries(ctx, 0)
	if err != nil || len(summaries) != 2 || summaries[0].ID != original || summaries[0].FailedAt == nil ||
		summaries[1].ID != legacy || summaries[1].FailedAt != nil || summaries[1].Exception != "Legacy failure" {
		t.Fatalf("legacy failure lost its diagnostic or acquired an invented time: %+v, %v", summaries, err)
	}
	if _, err := work.RetryFailed(ctx, fixture.RetryQueue, original, queue.RetryOptions{}); !errors.Is(err, queue.ErrFailedJobNotFound) {
		t.Fatalf("replay read a different queue's failure: %v", err)
	}

	// Reject lineage at the database after insertion. Neither write can become visible.
	if _, err := pool.ExecContext(ctx, `CREATE TRIGGER reject_replay BEFORE UPDATE ON db3_go_jobs FOR EACH ROW
		BEGIN IF NEW.retry_of IS NOT NULL THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='reject replay lineage'; END IF; END`); err != nil {
		t.Fatal(err)
	}
	if _, err := work.RetryFailed(ctx, fixture.SourceQueue, original, queue.RetryOptions{}); err == nil {
		t.Fatal("replay accepted when its lineage write was rejected")
	}
	if unused, err := work.Claim(ctx, fixture.SourceQueue, time.Minute); err != nil || unused != nil {
		t.Fatalf("rejected replay leaked a job: %v", err)
	}
	if _, err := pool.ExecContext(ctx, "DROP TRIGGER reject_replay"); err != nil {
		t.Fatal(err)
	}

	delayed, err := work.RetryFailed(ctx, fixture.SourceQueue, original, queue.RetryOptions{
		Queue: fixture.RetryQueue, MaxAttempts: fixture.RetryAttempts, Delay: time.Duration(fixture.DelaySeconds) * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	pending, err := work.Find(ctx, fixture.RetryQueue, delayed)
	if err != nil || pending.Name != fixture.Job || pending.Version != failed.Version || pending.RetryOf != original ||
		pending.Attempts != 0 || pending.MaxAttempts != fixture.RetryAttempts || !bytes.Equal(pending.Payload, fixture.Data) {
		t.Fatalf("replayed delivery lost its payload, routing, budget or lineage: %+v, %v", pending, err)
	}
	if early, err := work.Claim(ctx, fixture.RetryQueue, time.Minute); err != nil || early != nil {
		t.Fatalf("delayed replay ran too early: %v", err)
	}
	immediate, err := work.RetryFailed(ctx, fixture.SourceQueue, original, queue.RetryOptions{})
	if err != nil || original == immediate || original == delayed || delayed == immediate {
		t.Fatalf("replay did not allocate a distinct delivery: %v", err)
	}
	next, err := work.Claim(ctx, fixture.SourceQueue, time.Minute)
	if err != nil || next == nil || next.ID != immediate || next.Attempts != fixture.FirstAttempt ||
		next.RetryOf != original || next.MaxAttempts != fixture.SourceAttempts || !bytes.Equal(next.Payload, fixture.Data) {
		t.Fatalf("default replay lost its original payload or fresh attempt: %+v, %v", next, err)
	}
	if err := work.Finish(ctx, *next, true, 0); err != nil {
		t.Fatal(err)
	}
	retained, err := work.Find(ctx, fixture.SourceQueue, original)
	if err != nil || !reflect.DeepEqual(retained, failed) {
		t.Fatalf("replay changed the original failure: %+v, %v", retained, err)
	}
	var diagnostic string
	err = pool.QueryRowContext(ctx, "SELECT last_error FROM db3_go_jobs WHERE id=?", original).Scan(&diagnostic)
	if err != nil || diagnostic != fixture.Failure {
		t.Fatalf("replay lost the original diagnostic: %q, %v", diagnostic, err)
	}
	record, err := work.FailedJob(ctx, fixture.SourceQueue, original)
	if err != nil || record == nil || !reflect.DeepEqual(*record, recent[0]) {
		t.Fatalf("replay changed the retained failure or its terminal timestamp: %+v, %v", record, err)
	}
	id, err := work.Dispatch(ctx, fixture.SourceQueue, fixture.Job, 1, fixture.Data, dispatch)
	if err != nil || id != original {
		t.Fatalf("replay reassigned the source acceptance key: %v", err)
	}
}
