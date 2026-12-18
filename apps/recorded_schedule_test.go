package apps_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/db3ai/framework-go/apps"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/internal/testdb"
	"github.com/db3ai/framework-go/queue"
	"github.com/db3ai/framework-go/scheduler"
)

// TestRecordedScheduleUsesAdmittedQueue verifies an installed handler observes its service and settles its recorded delivery.
func TestRecordedScheduleUsesAdmittedQueue(t *testing.T) {
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		root = filepath.Join("..", "contracts")
	}
	body, err := os.ReadFile(filepath.Join(root, "fixtures", "scheduler-v1.json"))
	requireSuccess(t, err)
	var cases struct {
		Recorded struct {
			Owner, Schedule, Job, Queue, Tenant, Trigger string
			Input, Result                                map[string]any
		}
	}
	requireSuccess(t, json.Unmarshal(body, &cases))
	fixture := cases.Recorded
	pool := testdb.Open(t, "scheduled_job_run")
	ctx := t.Context()
	job := queue.JobType{Name: fixture.Job, Version: 1}
	payload, err := json.Marshal(fixture.Input)
	requireSuccess(t, err)
	schedule := scheduler.Definition{
		Name: fixture.Schedule, Job: job, Cadence: scheduler.Hourly(), Queue: fixture.Queue, Payload: payload,
	}
	appService := new(int)
	handlers := map[queue.JobType]apps.JobHandler{
		job: {RunRecorded: func(ctx context.Context, application apps.JobContext, execution *queue.JobRunExecution) error {
			if application.Database != pool || application.Service != appService {
				return errors.New("recorded handler did not receive its admitted app context")
			}
			return execution.Checkpoint(ctx, func(progress *queue.JobRunProgress) {
				progress.Result = fixture.Result
			})
		}},
	}
	manager := newManager(t, pool, apps.Definition{
		Manifest:    apps.Manifest{ID: fixture.Owner, Name: "Notes", Version: "1.0.0", APIVersion: 1},
		Migrations:  []migrations.Set{scheduler.Migrations()},
		Jobs:        []queue.JobType{job},
		Schedules:   []scheduler.Definition{schedule},
		JobHandlers: handlers,
		RecordedJobs: map[queue.JobType]queue.RecordedJobFactory{
			job: func(_ context.Context, data json.RawMessage) (queue.NewJobRun, error) {
				var input map[string]any
				err := json.Unmarshal(data, &input)
				return queue.NewJobRun{TenantID: fixture.Tenant, Trigger: fixture.Trigger, Input: input}, err
			},
		},
		Start: func(_ context.Context, startup *apps.StartContext) error {
			startup.Service = appService
			return nil
		},
	})
	// The runtime uses the frozen handler and schedule payload it compiled.
	delete(handlers, job)
	payload[0] = '!'
	_, err = migrations.Apply(ctx, pool, migrations.Policy{}, queue.Migrations(), queue.JobRunHistoryMigrations())
	requireSuccess(t, err)
	requireSuccess(t, manager.Initialize(ctx))
	requireSuccess(t, manager.InstallInitial(ctx, fixture.Owner, migrations.Policy{}))
	runtime := startRuntime(t, manager)
	background, err := runtime.BackgroundWork()
	requireSuccess(t, err)
	service, work := background.Scheduler, background.Queue
	occurrence, err := service.RunNow(ctx, fixture.Schedule)
	requireSuccess(t, err)
	delivery, err := work.Find(ctx, fixture.Queue, occurrence.JobID)
	requireSuccess(t, err)
	run, err := work.FindJobRun(ctx, fixture.Tenant, delivery.RunID)
	requireSuccess(t, err)
	if run.Status != queue.JobRunWaiting || run.Trigger != fixture.Trigger || !reflect.DeepEqual(run.Input, fixture.Input) {
		t.Fatalf("the scheduled job did not retain the original run: %+v", run)
	}
	schedule.Payload, err = json.Marshal(fixture.Input)
	requireSuccess(t, err)
	binding, err := schedule.Contract()
	requireSuccess(t, err)
	requireSuccess(t, scheduler.CheckExpansionWork(ctx, pool, []string{fixture.Job}, []queue.JobType{job}, []scheduler.Contract{binding}))
	worker, err := queue.NewPoolWorker(work, queue.WorkerPool{Queues: []string{fixture.Queue}}, background.Handlers, nil)
	requireSuccess(t, err)
	processed, err := worker.WorkOnce(ctx)
	requireSuccess(t, err)
	if processed == nil || processed.ID != occurrence.JobID || processed.State != "succeeded" {
		t.Fatalf("the recorded schedule was not settled by its installed handler: %+v", processed)
	}
	finished, err := work.FindJobRun(ctx, fixture.Tenant, run.ID)
	requireSuccess(t, err)
	if finished.Status != queue.JobRunCompleted || !reflect.DeepEqual(finished.Progress.Result, fixture.Result) {
		t.Fatalf("worker did not complete the retained run: %+v", finished)
	}
	rows, err := service.History(ctx, "succeeded", 1)
	requireSuccess(t, err)
	if len(rows) != 1 || rows[0].JobID != occurrence.JobID || rows[0].Attempts != 1 {
		t.Fatalf("schedule lost its completed receipt: %+v", rows)
	}
	if _, err := work.FindJobRun(ctx, "other-workspace", run.ID); !errors.Is(err, queue.ErrJobRunNotFound) {
		t.Fatalf("the retained result escaped its tenant: %v", err)
	}
	next := waitingRuns(t, service, 1)[0]
	delivery, err = work.Find(ctx, fixture.Queue, next.JobID)
	requireSuccess(t, err)
	removed, err := service.CancelWaiting(ctx, fixture.Job)
	requireSuccess(t, err)
	if removed != 1 {
		t.Fatalf("cancelled %d scheduled deliveries, want one", removed)
	}
	assertCancelledScheduledRun(t, work, fixture.Tenant, delivery.RunID, fixture.Input)
	waitingRuns(t, service, 0)
	_, err = service.Keep(ctx)
	requireSuccess(t, err)
	retiring := waitingRuns(t, service, 1)[0]
	delivery, err = work.Find(ctx, fixture.Queue, retiring.JobID)
	requireSuccess(t, err)
	requireSuccess(t, runtime.Close(ctx))
	requireSuccess(t, manager.Uninstall(ctx, fixture.Owner))
	replacement := startRuntime(t, manager)
	withdrawn, err := replacement.BackgroundWork()
	requireSuccess(t, err)
	if len(withdrawn.Handlers) != 0 || len(withdrawn.Scheduler.Definitions()) != 0 {
		t.Fatal("uninstall left executable background bindings in the replacement runtime")
	}
	requireSuccess(t, replacement.Close(ctx))
	assertCancelledScheduledRun(t, work, fixture.Tenant, delivery.RunID, fixture.Input)
	finished, err = work.FindJobRun(ctx, fixture.Tenant, run.ID)
	requireSuccess(t, err)
	if finished.Status != queue.JobRunCompleted {
		t.Fatalf("retirement changed the completed run: %+v", finished)
	}
}

// assertCancelledScheduledRun verifies the original input and terminal outcome after removing the delivery.
func assertCancelledScheduledRun(t *testing.T, work *queue.Queue, tenant, id string, input map[string]any) {
	t.Helper()
	run, err := work.FindJobRun(t.Context(), tenant, id)
	requireSuccess(t, err)
	if run.Status != queue.JobRunCancelled || run.Attempt != 0 || run.CompletedAt.IsZero() || !reflect.DeepEqual(run.Input, input) {
		t.Fatalf("scheduled cancellation did not retain the unstarted run: %+v", run)
	}
}
