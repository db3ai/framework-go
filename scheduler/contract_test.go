package scheduler_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/internal/testdb"
	"github.com/db3ai/framework-go/queue"
	"github.com/db3ai/framework-go/scheduler"
)

type calendarCase struct {
	Label, Kind, Time, Timezone, Timing string
	Minutes                             int
	After, Next                         time.Time
}

type schedulerFixture struct {
	Calendar, Invalid []calendarCase
	Delivery          struct {
		Name, Job, Queue  string
		Version           uint32
		Payload           json.RawMessage
		LateSeed, LateDue time.Time
		ManualAt          time.Time
	}
	Operations struct {
		Schedule, Job, KeepSchedule, KeepJob string
		Prefix, NonmatchingPrefix            string
		Timing, Queue, Error, UnknownStatus  string
		HistoryLimit                         int
	}
}

// fixtureCalendar applies the actual calendar declaration API to a language-neutral case.
func fixtureCalendar(example calendarCase) (scheduler.Cadence, error) {
	switch example.Kind {
	case "minute":
		return scheduler.EveryMinutes(example.Minutes)
	case "hourly":
		return scheduler.Hourly(), nil
	case "daily":
		return scheduler.DailyAt(example.Time, example.Timezone)
	default:
		return scheduler.Cadence{}, errors.New("unsupported fixture frequency")
	}
}

// readSchedulerFixture resolves the workspace fixture or the generated project's bundled contracts.
func readSchedulerFixture(t *testing.T) schedulerFixture {
	t.Helper()
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		for _, candidate := range []string{"../framework-preview/contracts", "../contracts"} {
			if _, err := os.Stat(filepath.Join(candidate, "fixtures", "scheduler-v1.json")); err == nil {
				root = candidate
				break
			}
		}
	}
	if root == "" {
		t.Skip("set DB3_CONTRACTS_DIR for the shared scheduler fixture")
	}
	data, err := os.ReadFile(filepath.Join(root, "fixtures", "scheduler-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture schedulerFixture
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	return fixture
}

// TestSchedulerCalendarContract verifies labels, boundaries, validation and daylight-saving folds.
func TestSchedulerCalendarContract(t *testing.T) {
	fixture := readSchedulerFixture(t)
	for _, example := range fixture.Calendar {
		t.Run(example.Label, func(t *testing.T) {
			cadence, err := fixtureCalendar(example)
			if err != nil {
				t.Fatal(err)
			}
			due, err := cadence.NextAfter(example.After)
			if err != nil || !due.Equal(example.Next) || cadence.Timing() != example.Timing {
				t.Fatalf("next = %s, timing = %q, error = %v", due, cadence.Timing(), err)
			}
		})
	}
	for _, example := range fixture.Invalid {
		if _, err := fixtureCalendar(example); err == nil {
			t.Fatalf("accepted invalid calendar %#v", example)
		}
	}
}

// TestScheduledQueueLifecycle verifies race-safe admission and an ordinary queue worker across restart.
func TestScheduledQueueLifecycle(t *testing.T) {
	pool := testdb.Open(t, "scheduler")
	ctx := t.Context()
	if _, err := migrations.Apply(ctx, pool, migrations.Policy{}, queue.Migrations(), scheduler.Migrations()); err != nil {
		t.Fatal(err)
	}
	fixture := readSchedulerFixture(t).Delivery
	cadence, err := scheduler.EveryMinutes(1)
	if err != nil {
		t.Fatal(err)
	}
	definition := scheduler.Definition{
		Name: fixture.Name, Job: queue.JobType{Name: fixture.Job, Version: fixture.Version}, Queue: fixture.Queue,
		Cadence: cadence, Payload: fixture.Payload, MaxAttempts: 2,
	}
	newScheduler := func() *scheduler.Scheduler {
		service, err := scheduler.New(pool, definition)
		if err != nil {
			t.Fatal(err)
		}
		return service
	}
	producer, peer := newScheduler(), newScheduler()
	type result struct {
		history []scheduler.Occurrence
		err     error
	}
	kept := make(chan result, 2)
	for _, service := range []*scheduler.Scheduler{producer, peer} {
		go func() {
			runs, err := service.KeepAt(ctx, fixture.LateSeed)
			kept <- result{runs, err}
		}()
	}
	first, second := <-kept, <-kept
	if first.err != nil || second.err != nil || len(first.history) != 1 || len(second.history) != 1 {
		t.Fatalf("concurrent admission failed: %+v %+v", first, second)
	}
	late := first.history[0]
	if late.JobID == "" || late.ID != second.history[0].ID || late.JobID != second.history[0].JobID || !late.ScheduledFor.Equal(fixture.LateDue) {
		t.Fatalf("concurrent keep accepted different jobs: %+v %+v", first, second)
	}
	consumer := newScheduler()
	failure := errors.New("fixture job failed")
	var handled []string
	var manualFailure string
	worker := consumer.Worker(map[queue.JobType]queue.Handler{
		definition.Job: func(ctx context.Context, job queue.Job) error {
			handled = append(handled, job.ID)
			if string(job.Payload) != string(fixture.Payload) {
				t.Fatalf("scheduler changed the job payload: %s", job.Payload)
			}
			if job.ID == late.JobID {
				queued := history(t, ctx, consumer, "queued")
				if len(queued) != 1 || !queued[0].ScheduledFor.After(late.ScheduledFor.Add(time.Minute)) {
					t.Fatalf("claim did not leave one future run before the handler: %+v", queued)
				}
			}
			if job.ID == manualFailure {
				return failure
			}
			return nil
		},
	}, time.Minute, 0)
	if _, err := pool.ExecContext(ctx, `CREATE TRIGGER reject_schedule_ack BEFORE UPDATE ON db3_go_scheduled_occurrences
		FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture refused acknowledgement'`); err != nil {
		t.Fatal(err)
	}
	if worked, err := worker.ProcessOne(ctx, fixture.Queue); !worked || err == nil {
		t.Fatalf("failed preparation was not deferred: %v", err)
	}
	deferred := history(t, ctx, consumer, "deferred")
	if len(deferred) != 1 || deferred[0].JobID != late.JobID || deferred[0].Attempts != 0 || len(handled) != 0 ||
		!strings.Contains(deferred[0].LastError, "fixture refused acknowledgement") {
		t.Fatalf("failed preparation committed work or consumed an attempt: %+v", deferred)
	}
	var jobCount int
	if err := pool.QueryRowContext(ctx, "SELECT COUNT(*) FROM db3_go_jobs").Scan(&jobCount); err != nil || jobCount != 1 {
		t.Fatalf("failed preparation committed its next job: %d, %v", jobCount, err)
	}
	if _, err := pool.ExecContext(ctx, "DROP TRIGGER reject_schedule_ack"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.ExecContext(ctx, "UPDATE db3_go_jobs SET available_at=UTC_TIMESTAMP(6) WHERE id=?", late.JobID); err != nil {
		t.Fatal(err)
	}
	if worked, err := worker.ProcessOne(ctx, fixture.Queue); !worked || err != nil {
		t.Fatalf("replacement worker did not process the late run: %v", err)
	}
	ready := history(t, ctx, consumer, "queued")
	done := history(t, ctx, consumer, "succeeded")
	if len(ready) != 1 || len(done) != 1 || done[0].JobID != late.JobID || done[0].Attempts != 1 {
		t.Fatalf("late run replayed missed slots or lost history: %+v %+v", ready, done)
	}
	if _, err := pool.ExecContext(ctx, "DELETE FROM db3_go_jobs WHERE id=?", ready[0].JobID); err != nil {
		t.Fatal(err)
	}
	repaired, err := consumer.KeepAt(ctx, ready[0].ScheduledFor.Add(-time.Second))
	if err != nil || len(repaired) != 1 || repaired[0].ID != ready[0].ID || repaired[0].JobID == ready[0].JobID {
		t.Fatalf("missing queue job was not repaired with the same occurrence: %+v, %v", repaired, err)
	}
	failing, err := newScheduler().RunNowAt(ctx, fixture.Name, fixture.ManualAt)
	if err != nil {
		t.Fatal(err)
	}
	manualFailure = failing.JobID
	succeeding, err := producer.RunNowAt(ctx, fixture.Name, fixture.ManualAt)
	if err != nil || !succeeding.ScheduledFor.Equal(failing.ScheduledFor.Add(time.Second)) ||
		succeeding.JobID == failing.JobID {
		t.Fatalf("same-second manual run did not get a separate occurrence: %+v %v", succeeding, err)
	}
	// Three worker calls settle both manual jobs and the one permitted retry.
	for range 3 {
		if worked, err := worker.ProcessOne(ctx, fixture.Queue); !worked || err != nil && !errors.Is(err, failure) {
			t.Fatalf("manual delivery was not settled: %v", err)
		}
	}
	failed := history(t, ctx, consumer, "failed")
	queued := history(t, ctx, consumer, "queued")
	if len(handled) != 4 || len(failed) != 1 || failed[0].JobID != manualFailure || failed[0].Attempts != 2 ||
		len(queued) != 1 || queued[0].ID != repaired[0].ID {
		t.Fatalf("manual outcome interfered with the regular schedule: %+v %+v, handled %v", failed, queued, handled)
	}
}

// history reads the public operator projection using a controlled disposable database.
func history(t *testing.T, ctx context.Context, service *scheduler.Scheduler, status string) []scheduler.Occurrence {
	t.Helper()
	runs, err := service.History(ctx, status, 25)
	if err != nil {
		t.Fatal(err)
	}
	return runs
}

// TestScheduledDispatchRollback proves a wake is delivered only for readable, committed work.
func TestScheduledDispatchRollback(t *testing.T) {
	pool := testdb.Open(t, "schedule_rollback")
	ctx := t.Context()
	if _, err := migrations.Apply(ctx, pool, migrations.Policy{}, queue.Migrations(), scheduler.Migrations()); err != nil {
		t.Fatal(err)
	}
	service, err := scheduler.New(pool, scheduler.Definition{
		Job: queue.JobType{Name: "notes.refresh", Version: 1}, Cadence: scheduler.Hourly(),
	})
	if err != nil {
		t.Fatal(err)
	}
	var signalled string
	service = service.WithManualWake(func(ctx context.Context, run scheduler.Occurrence) {
		waiting := history(t, ctx, service, "queued")
		if len(waiting) != 1 || waiting[0].ID != run.ID || waiting[0].JobID != run.JobID {
			t.Fatalf("wake arrived before the occurrence and job were visible: %+v", waiting)
		}
		signalled = run.JobID
	})
	if _, err := pool.ExecContext(ctx, `CREATE TRIGGER reject_job BEFORE INSERT ON db3_go_jobs
		FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture refused dispatch'`); err != nil {
		t.Fatal(err)
	}
	if _, err := service.RunNow(ctx, "notes.refresh"); err == nil {
		t.Fatal("the rejected queue insert appeared accepted")
	}
	if runs := history(t, ctx, service, ""); len(runs) != 0 {
		t.Fatalf("dispatch failure left a durable occurrence: %+v", runs)
	}
	if signalled != "" {
		t.Fatal("failed admission signalled a worker")
	}
	if _, err := pool.ExecContext(ctx, "DROP TRIGGER reject_job"); err != nil {
		t.Fatal(err)
	}
	if run, err := service.RunNow(ctx, "notes.refresh"); err != nil || run.JobID == "" || run.JobID != signalled {
		t.Fatalf("repair did not let the schedule queue again: %+v %v", run, err)
	}
	// Query the actual queue row to check that acknowledgement describes committed work.
	var id string
	if err := pool.QueryRowContext(ctx, "SELECT id FROM db3_go_jobs").Scan(&id); err != nil || id == "" {
		t.Fatalf("queue did not commit the repaired occurrence: %v", err)
	}
}
