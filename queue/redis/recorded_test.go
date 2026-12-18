package redis

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/queue"
	"github.com/go-sql-driver/mysql"
)

const recordedExample = "RecordedExample"

// TestRecordedRedisLifecycle executes the shared job-run cases using live Redis and MariaDB.
func TestRecordedRedisLifecycle(t *testing.T) {
	endpoint := fixtureEndpoint(t)
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		t.Skip("set DB3_CONTRACTS_DIR for the shared recorded job cases")
	}
	store := recordedFixture(t)
	driver := openFixture(t, endpoint, "recorded-lifecycle:"+queueUUID())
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
	content, err := os.ReadFile(filepath.Join(root, "fixtures", "job-run-lifecycle-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(content, &fixture); err != nil || fixture.Version != 1 {
		t.Fatalf("recorded lifecycle fixture: %v, version %d", err, fixture.Version)
	}
	for _, example := range fixture.Cases {
		t.Run(example.Mode, func(t *testing.T) {
			ctx := t.Context()
			id, delivery := publishFixtureRun(t, store, driver, example.Mode, example.MaxTries)
			pending, err := driver.Inspect(ctx, delivery)
			if err != nil || pending == nil || pending.Status != "queued" {
				t.Fatalf("recorded delivery unavailable: %+v, %v", pending, err)
			}
			var data map[string]string
			if err := json.Unmarshal(pending.Payload.Data, &data); err != nil || len(data) != 2 || data["runId"] != id || data["deliveryKey"] == "" {
				t.Fatalf("unexpected recorded reference: %s, %v", pending.Payload.Data, err)
			}
			worker, err := NewWorker(driver, WorkerOptions{
				Selection: Selection{Names: []string{"runs"}},
				Recorded: &RecordedJobs{Store: store, Handlers: map[string]queue.RecordedHandler{
					recordedExample: func(ctx context.Context, execution *queue.JobRunExecution) error {
						if queue.CurrentJobRun(ctx) != execution {
							return errors.New("missing active recorded run")
						}
						run, err := execution.Run(ctx)
						if err != nil {
							return err
						}
						for range fixture.CheckpointsPerAttempt {
							if err := execution.Checkpoint(ctx, recordedCheckpoint); err != nil {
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
							if _, err := store.RequestJobRunCancellation(ctx, "tenant", id); err != nil {
								return err
							}
							return execution.AssertActive(ctx)
						}
						return execution.Log(ctx, queue.JobRunInfo, "Work saved", nil)
					},
				}},
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			for _, want := range example.Statuses {
				if attempt, err := worker.RunOnce(ctx); err != nil || attempt == nil {
					t.Fatalf("worker did not settle: %+v, %v", attempt, err)
				}
				run, err := store.FindJobRun(ctx, "tenant", id)
				if err != nil || run.Status != want {
					t.Fatalf("run outcome %s, want %s: %v", run.Status, want, err)
				}
			}
			// A duplicate delivery sharing the reference cannot rerun a terminal record.
			if _, err := driver.Push(ctx, "runs", pending.Payload, 0, time.Time{}); err != nil {
				t.Fatal(err)
			}
			if attempt, err := worker.RunOnce(ctx); err != nil || attempt == nil || attempt.Status != "succeeded" {
				t.Fatalf("terminal redelivery was not acknowledged: %+v, %v", attempt, err)
			}
			run, err := store.FindJobRun(ctx, "tenant", id)
			if err != nil || run.Progress.Completed != example.Completed || run.Progress.State["saved"] != float64(example.Completed) {
				t.Fatalf("unexpected saved checkpoint: %+v, %v", run.Progress, err)
			}
			attempts, err := store.JobRunAttempts(ctx, "tenant", id, 0)
			if err != nil {
				t.Fatal(err)
			}
			statuses := make([]string, 0, len(attempts))
			for _, attempt := range attempts {
				statuses = append(statuses, attempt.Status)
			}
			if !reflect.DeepEqual(statuses, example.Attempts) {
				t.Fatalf("attempts %v, want %v", statuses, example.Attempts)
			}
			events, err := store.JobRunEvents(ctx, "tenant", id, "")
			if err != nil || len(events) != example.Events {
				t.Fatalf("events %d, want %d: %v", len(events), example.Events, err)
			}
			if failures, err := driver.FailedJobs(ctx, 10); err != nil || len(failures) != 0 {
				t.Fatalf("tracked failure duplicated in Redis: %+v, %v", failures, err)
			}
		})
	}
}

// TestRecordedRedisReplacesExpiredLease verifies checkpoint recovery, duplicate fencing, and guarded publication failure.
func TestRecordedRedisReplacesExpiredLease(t *testing.T) {
	endpoint := fixtureEndpoint(t)
	ctx := t.Context()
	store := recordedFixture(t)
	driver := openFixture(t, endpoint, "recorded-recovery:"+queueUUID())
	id, delivery := publishFixtureRun(t, store, driver, "complete", 3)
	first := claimFixture(t, ctx, driver, "runs", time.Minute)
	if first.ID != delivery {
		t.Fatalf("reserved %s, want %s", first.ID, delivery)
	}
	execution, err := store.BeginBrokerJobRun(ctx, queue.BrokerJobLease{
		ID: first.ID, Queue: first.Queue, Job: first.Payload.Job, Token: first.lease.token, Payload: first.Payload.Data,
		Verify: func(ctx context.Context) error {
			ok, err := driver.Renew(ctx, *first, time.Minute)
			if err == nil && !ok {
				return queue.ErrLeaseLost
			}
			return err
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := execution.Checkpoint(ctx, recordedCheckpoint); err != nil {
		t.Fatal(err)
	}
	calls := 0
	worker, err := NewWorker(driver, WorkerOptions{
		Selection: Selection{Names: []string{"runs"}}, Recorded: &RecordedJobs{Store: store, Handlers: map[string]queue.RecordedHandler{
			recordedExample: func(ctx context.Context, run *queue.JobRunExecution) error {
				calls++
				return run.Checkpoint(ctx, recordedCheckpoint)
			},
		}},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := driver.Push(ctx, "runs", first.Payload, 0, time.Time{}); err != nil {
		t.Fatal(err)
	}
	if result, err := worker.RunOnce(ctx); err != nil || result == nil || calls != 0 {
		t.Fatalf("duplicate receipt stole the active run: %+v, calls %d, %v", result, calls, err)
	}
	// Expire this fixture's reservation so the next worker claims the original delivery with a fresh token.
	if _, err := driver.command(ctx, "ZADD", driver.queueKey("runs", "reserved"), 0, first.ID); err != nil {
		t.Fatal(err)
	}
	if result, err := worker.RunOnce(ctx); err != nil || result == nil || result.Status != "succeeded" || calls != 1 {
		t.Fatalf("replacement did not settle the saved run: %+v, calls %d, %v", result, calls, err)
	}
	if err := execution.Checkpoint(ctx, recordedCheckpoint); !errors.Is(err, queue.ErrLeaseLost) {
		t.Fatalf("expired execution could still write: %v", err)
	}
	run, err := store.FindJobRun(ctx, "tenant", id)
	if err != nil || run.Progress.Completed != 2 {
		t.Fatalf("replacement lost the previous checkpoint: %+v, %v", run.Progress, err)
	}
	attempts, err := store.JobRunAttempts(ctx, "tenant", id, 0)
	if err != nil || len(attempts) != 2 || attempts[0].Status != "interrupted" || attempts[1].Status != "completed" {
		t.Fatalf("interrupted execution is missing from history: %+v, %v", attempts, err)
	}
	finishedID, _ := publishFixtureRun(t, store, driver, "complete", 3)
	unfinishedACK := claimFixture(t, ctx, driver, "runs", time.Minute)
	completed, err := store.BeginBrokerJobRun(ctx, queue.BrokerJobLease{
		ID: unfinishedACK.ID, Queue: unfinishedACK.Queue, Job: unfinishedACK.Payload.Job, Token: unfinishedACK.lease.token,
		Payload: unfinishedACK.Payload.Data, Verify: func(ctx context.Context) error {
			ok, err := driver.Renew(ctx, *unfinishedACK, time.Minute)
			if err == nil && !ok {
				return queue.ErrLeaseLost
			}
			return err
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if final, err := completed.FinishBrokerJobRun(ctx, queue.JobRunCompleted, nil); err != nil || final != queue.JobRunCompleted {
		t.Fatalf("could not commit terminal history before broker acknowledgement: %v, %v", final, err)
	}
	if _, err := driver.command(ctx, "ZADD", driver.queueKey("runs", "reserved"), 0, unfinishedACK.ID); err != nil {
		t.Fatal(err)
	}
	if result, err := worker.RunOnce(ctx); err != nil || result == nil || result.Status != "succeeded" || calls != 1 {
		t.Fatalf("lost acknowledgement repeated application work: %+v, calls %d, %v", result, calls, err)
	}
	if attempts, err := store.JobRunAttempts(ctx, "tenant", finishedID, 0); err != nil || len(attempts) != 1 || attempts[0].Status != "completed" {
		t.Fatalf("acknowledgement recovery modified terminal history: %+v, %v", attempts, err)
	}
	failedID, err := store.CreateJobRun(ctx, queue.NewJobRun{TenantID: "tenant", JobType: recordedExample})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := driver.PushRecorded(ctx, store, "tenant", failedID, " invalid lane", Envelope{}, 0); err == nil {
		t.Fatal("invalid Redis publication was accepted")
	}
	failed, err := store.FindJobRun(ctx, "tenant", failedID)
	if err != nil || failed.Status != queue.JobRunFailed || failed.Error == "" || failed.Attempt != 0 {
		t.Fatalf("publication failure was not retained: %+v, %v", failed, err)
	}
}

// recordedFixture applies only the history schema in the disposable Go database.
func recordedFixture(t *testing.T) *queue.Queue {
	t.Helper()
	dsn := os.Getenv("DB3_TEST_DSN")
	if dsn == "" {
		t.Skip("set DB3_TEST_DSN for recorded jobs")
	}
	config, err := mysql.ParseDSN(dsn)
	if err != nil || config.Net != "tcp" || !strings.HasPrefix(config.DBName, "db3_go_test_") ||
		(!strings.HasPrefix(config.Addr, "127.0.0.1:") && !strings.HasPrefix(config.Addr, "localhost:")) {
		t.Fatal("use the disposable loopback Go test database for recorded Redis jobs")
	}
	pool, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pool.Close() })
	if _, err := migrations.Apply(t.Context(), pool, migrations.Policy{}, queue.JobRunHistoryMigrations()); err != nil {
		t.Fatal(err)
	}
	store, err := queue.New(pool)
	if err != nil {
		t.Fatal(err)
	}
	return store
}

// publishFixtureRun creates the SQL run and publishes its Redis reference through the normal driver.
func publishFixtureRun(t *testing.T, store *queue.Queue, driver *Driver, mode string, tries int) (string, string) {
	t.Helper()
	id, err := store.CreateJobRun(t.Context(), queue.NewJobRun{TenantID: "tenant", JobType: recordedExample, Input: map[string]any{"mode": mode}})
	if err != nil {
		t.Fatal(err)
	}
	delivery, err := driver.PushRecorded(t.Context(), store, "tenant", id, "runs", Envelope{
		MaxTries: tries, Backoff: json.RawMessage(`{"strategy":"linear","initialSeconds":0,"maxSeconds":0,"jitter":false}`),
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	return id, delivery
}

// recordedCheckpoint merges one unit of progress into the current attempt.
func recordedCheckpoint(progress *queue.JobRunProgress) {
	progress.Completed++
	progress.State = map[string]any{"saved": progress.Completed}
}
