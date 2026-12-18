package queue_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/db3ai/framework-go/queue"
)

type retryDeadlineFixture struct {
	Policy                   queue.RetryBackoff
	SourceWindowSeconds      int64
	ReplacementWindowSeconds int64
	FirstDelaySeconds        int64
	MaxAttempts              int
}

// verifySharedRetryPolicy exercises the actual durable worker against the portable retry fixture.
func verifySharedRetryPolicy(t *testing.T, pool *sql.DB, work *queue.Queue, identity string) {
	t.Helper()
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		t.Skip("set DB3_CONTRACTS_DIR to run the shared retry policy")
	}
	data, err := os.ReadFile(filepath.Join(root, "fixtures", "queue-retry-policy-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Version int
		Cases   []struct {
			Name   string
			Policy queue.RetryBackoff
			Delays [][2]int64
		}
		Deadline retryDeadlineFixture
	}
	if err := json.Unmarshal(data, &fixture); err != nil || fixture.Version != 1 {
		t.Fatalf("invalid portable retry fixture: %v", err)
	}
	ctx := t.Context()
	failure := errors.New("retry policy fixture failed")
	worker := queue.Worker{Queue: work, LeaseFor: time.Minute, RetryAfter: 97 * time.Second,
		Handlers: map[queue.JobType]queue.Handler{{Name: "retry_probe", Version: 1}: func(_ context.Context, _ queue.Job) error {
			return failure
		}}}
	for _, example := range fixture.Cases {
		name := identity + "-" + example.Name
		transaction, err := work.Begin(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		id, err := transaction.Dispatch(ctx, name, "retry_probe", 1, []byte(`{}`), queue.Options{
			MaxAttempts: len(example.Delays) + 1, Backoff: &example.Policy,
		})
		if err != nil {
			_ = transaction.SQL().Rollback()
			t.Fatal(err)
		}
		if err := transaction.SQL().Commit(); err != nil {
			t.Fatal(err)
		}
		for index, bounds := range example.Delays {
			before := retryFixtureClock(t, pool)
			if processed, err := worker.ProcessOne(ctx, name); !processed || !errors.Is(err, failure) {
				t.Fatalf("%s attempt %d did not settle: %v", name, index+1, err)
			}
			job, err := work.Find(ctx, name, id)
			if err != nil || job.State != "queued" || job.Attempts != index+1 || job.Backoff == nil || *job.Backoff != example.Policy {
				t.Fatalf("%s attempt %d lost its stored policy: %+v, %v", name, index+1, job, err)
			}
			verifyRetryAvailability(t, pool, id, before, bounds)
			if _, err := pool.ExecContext(ctx, "UPDATE db3_go_jobs SET available_at=UTC_TIMESTAMP(6) WHERE id=?", id); err != nil {
				t.Fatal(err)
			}
		}
		if processed, err := worker.ProcessOne(ctx, name); !processed || !errors.Is(err, failure) {
			t.Fatalf("%s last attempt did not settle: %v", name, err)
		}
		if job, err := work.Find(ctx, name, id); err != nil || job.State != "failed" {
			t.Fatalf("%s did not exhaust its ordinary attempts: %+v, %v", name, job, err)
		}
	}
	verifyRetryDeadline(t, pool, work, identity, fixture.Deadline)
}

// verifyRetryDeadline checks deduplication, explicit deferral and fresh replay windows.
func verifyRetryDeadline(t *testing.T, pool *sql.DB, work *queue.Queue, identity string, fixture retryDeadlineFixture) {
	t.Helper()
	ctx := t.Context()
	name := identity + "-deadline"
	options := queue.Options{
		MaxAttempts: fixture.MaxAttempts, RetryFor: time.Duration(fixture.SourceWindowSeconds) * time.Second,
		IdempotencyKey: name, Backoff: &fixture.Policy,
	}
	id, err := work.Dispatch(ctx, name, "retry_probe", 1, []byte(`{}`), options)
	if err != nil {
		t.Fatal(err)
	}
	original, err := work.Find(ctx, name, id)
	if err != nil || original.RetryUntil.IsZero() || original.Backoff == nil || *original.Backoff != fixture.Policy {
		t.Fatalf("accepted policy was lost: %+v, %v", original, err)
	}
	if duplicate, err := work.Dispatch(ctx, name, "retry_probe", 1, []byte(`{}`), options); err != nil || duplicate != id {
		t.Fatalf("duplicate acceptance changed the job: %v, %v", duplicate, err)
	}
	options.RetryFor += time.Second
	if _, err := work.Dispatch(ctx, name, "retry_probe", 1, []byte(`{}`), options); !errors.Is(err, queue.ErrIdempotencyConflict) {
		t.Fatalf("a different retry window reused the key: %v", err)
	}
	deferAttempt := &queue.RetryLater{}
	var outcome error = deferAttempt
	worker := queue.Worker{Queue: work, LeaseFor: time.Minute,
		Handlers: map[queue.JobType]queue.Handler{{Name: "retry_probe", Version: 1}: func(_ context.Context, _ queue.Job) error {
			return outcome
		}}}
	if processed, err := worker.ProcessOne(ctx, name); !processed || err != outcome {
		t.Fatalf("explicit deferral did not settle: %v", err)
	}
	if job, err := work.Find(ctx, name, id); err != nil || job.State != "queued" || job.Attempts != 0 || !job.RetryUntil.Equal(original.RetryUntil) {
		t.Fatalf("deferral changed the deadline or attempt count: %+v, %v", job, err)
	}
	outcome = errors.New("a retry would miss the deadline")
	if processed, err := worker.ProcessOne(ctx, name); !processed || err != outcome {
		t.Fatalf("the deadline attempt did not settle: %v", err)
	}
	if job, err := work.Find(ctx, name, id); err != nil || job.State != "failed" || job.Attempts != 1 {
		t.Fatalf("the retry deadline did not end the first attempt: %+v, %v", job, err)
	}
	replacement := identity + "-replacement"
	replay, err := work.RetryFailed(ctx, name, id, queue.RetryOptions{
		Queue: replacement, RetryFor: time.Duration(fixture.ReplacementWindowSeconds) * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	fresh, err := work.Find(ctx, replacement, replay)
	if err != nil || !fresh.RetryUntil.After(original.RetryUntil) || fresh.RetryOf != id || fresh.Backoff == nil || *fresh.Backoff != fixture.Policy {
		t.Fatalf("replay lost its fresh deadline, backoff or lineage: %+v, %v", fresh, err)
	}
	before := retryFixtureClock(t, pool)
	if processed, err := worker.ProcessOne(ctx, replacement); !processed || err != outcome {
		t.Fatalf("replacement did not run: %v", err)
	}
	verifyRetryAvailability(t, pool, replay, before, [2]int64{fixture.FirstDelaySeconds, fixture.FirstDelaySeconds})
	permanent := identity + "-permanent"
	defaultReplay, err := work.RetryFailed(ctx, name, id, queue.RetryOptions{Queue: permanent})
	if err != nil {
		t.Fatal(err)
	}
	if job, err := work.Find(ctx, permanent, defaultReplay); err != nil || !job.RetryUntil.IsZero() || job.Backoff == nil || *job.Backoff != fixture.Policy {
		t.Fatalf("default replay kept an old deadline or lost its policy: %+v, %v", job, err)
	}
	outcome = &queue.TerminalError{Reason: "permanently invalid"}
	if processed, err := worker.ProcessOne(ctx, permanent); !processed || err != outcome {
		t.Fatalf("permanent failure did not settle: %v", err)
	}
	if job, err := work.Find(ctx, permanent, defaultReplay); err != nil || job.State != "failed" || job.Attempts != 1 {
		t.Fatalf("permanent failure extended the budget: %+v, %v", job, err)
	}
}

// retryFixtureClock reads the database clock enclosing a verified settlement.
func retryFixtureClock(t *testing.T, pool *sql.DB) int64 {
	t.Helper()
	var now int64
	if err := pool.QueryRowContext(t.Context(), "SELECT TIMESTAMPDIFF(MICROSECOND,'1970-01-01',UTC_TIMESTAMP(6))").Scan(&now); err != nil {
		t.Fatal(err)
	}
	return now
}

// verifyRetryAvailability proves the persisted due time is within the portable delay range.
func verifyRetryAvailability(t *testing.T, pool *sql.DB, id string, before int64, bounds [2]int64) {
	t.Helper()
	var after, available int64
	var state string
	if err := pool.QueryRowContext(t.Context(), `SELECT TIMESTAMPDIFF(MICROSECOND,'1970-01-01',UTC_TIMESTAMP(6)),
		TIMESTAMPDIFF(MICROSECOND,'1970-01-01',available_at),state FROM db3_go_jobs WHERE id=?`, id).
		Scan(&after, &available, &state); err != nil {
		t.Fatal(err)
	}
	if state != "queued" || available < before+bounds[0]*1_000_000 || available > after+bounds[1]*1_000_000 {
		t.Fatalf("job %s did not persist a retry in %v seconds: state=%s, due in %v", id, bounds, state, time.Duration(available-after)*time.Microsecond)
	}
}
