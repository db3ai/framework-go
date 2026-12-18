package scheduler_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/internal/testdb"
	"github.com/db3ai/framework-go/queue"
	"github.com/db3ai/framework-go/scheduler"
)

// TestScheduledOperationsContract exercises the portable operator commands and
// maintenance semantics against real queue rows and an active worker lease.
func TestScheduledOperationsContract(t *testing.T) {
	fixture := readSchedulerFixture(t).Operations
	pool := testdb.Open(t, "schedule_ops")
	ctx := t.Context()
	if _, err := migrations.Apply(ctx, pool, migrations.Policy{}, queue.Migrations(), scheduler.Migrations()); err != nil {
		t.Fatal(err)
	}
	primary := queue.JobType{Name: fixture.Job, Version: 1}
	service, err := scheduler.New(pool,
		scheduler.Definition{Name: fixture.Schedule, Job: primary, Queue: fixture.Queue, Cadence: scheduler.Hourly()},
		scheduler.Definition{Name: fixture.KeepSchedule, Job: queue.JobType{Name: fixture.KeepJob, Version: 1}, Queue: fixture.Queue, Cadence: scheduler.Hourly()},
	)
	if err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := service.RunCommand(ctx, []string{"scheduler:list"}, &output); err != nil {
		t.Fatal(err)
	}
	expected := fixture.KeepSchedule + "\t" + fixture.Timing + "\t" + fixture.KeepJob +
		"\n" + fixture.Schedule + "\t" + fixture.Timing + "\t" + fixture.Job + "\n"
	if output.String() != expected || len(history(t, ctx, service, "")) != 0 {
		t.Fatalf("list differed from the fixture or admitted work: %q", output.String())
	}
	for _, args := range [][]string{
		{"scheduler:history", "--status=" + fixture.UnknownStatus},
		{"scheduler:history", "--limit", "201"},
		{"scheduler:run", "notes.missing"},
	} {
		if err := service.RunCommand(ctx, args, &output); err == nil {
			t.Fatalf("invalid invocation was accepted: %v", args)
		}
	}
	output.Reset()
	if err := service.RunCommand(ctx, []string{"scheduler:run", fixture.Schedule}, &output); err != nil {
		t.Fatal(err)
	}
	first := history(t, ctx, service, "queued")
	if len(first) != 1 || !strings.Contains(output.String(), first[0].ID) {
		t.Fatalf("manual run did not report its occurrence: %s", &output)
	}
	failure := errors.New(fixture.Error + "\nsecond line")
	worker := service.Worker(map[queue.JobType]queue.Handler{primary: func(_ context.Context, _ queue.Job) error {
		return failure
	}}, time.Minute, time.Minute)
	if processed, err := worker.ProcessOne(ctx, fixture.Queue); !processed || !errors.Is(err, failure) {
		t.Fatalf("the worker did not retry the manual run: %v", err)
	}
	output.Reset()
	if err := service.RunCommand(ctx, []string{"scheduler:history", "--limit", strconv.Itoa(fixture.HistoryLimit), "--status=retrying"}, &output); err != nil {
		t.Fatal(err)
	}
	fields := strings.Split(strings.TrimSuffix(output.String(), "\n"), "\t")
	if len(fields) != 6 || fields[1] != fixture.Schedule || fields[2] != "retrying" ||
		fields[3] != first[0].JobID || fields[4] != "1" || fields[5] != fixture.Error {
		t.Fatalf("history did not describe the retained retry: %q", output.String())
	}
	if _, err := service.Keep(ctx); err != nil {
		t.Fatal(err)
	}
	accepted, err := service.RunNow(ctx, fixture.Schedule)
	if err != nil {
		t.Fatal(err)
	}
	work, err := queue.New(pool)
	if err != nil {
		t.Fatal(err)
	}
	if held, err := work.Claim(ctx, fixture.Queue, time.Minute); err != nil || held == nil || held.ID != accepted.JobID {
		t.Fatalf("could not hold the manual job under a live lease: %+v, %v", held, err)
	}
	ordinary, err := work.Dispatch(ctx, fixture.Queue, fixture.Job, 1, json.RawMessage(`{}`), queue.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if count, err := service.CancelWaiting(ctx, fixture.NonmatchingPrefix); err != nil || count != 0 {
		t.Fatalf("the job prefix was matched as a pattern: %d %v", count, err)
	}
	if _, err := pool.ExecContext(ctx, `CREATE TRIGGER refuse_schedule_delete BEFORE DELETE ON db3_go_scheduled_occurrences
		FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture refused cancellation'`); err != nil {
		t.Fatal(err)
	}
	if _, err := service.CancelWaiting(ctx, fixture.Prefix, fixture.KeepJob); err == nil || len(history(t, ctx, service, "queued")) != 2 {
		t.Fatalf("failed cancellation split a job from its occurrence: %v", err)
	}
	if _, err := pool.ExecContext(ctx, "DROP TRIGGER refuse_schedule_delete"); err != nil {
		t.Fatal(err)
	}
	if count, err := service.CancelWaiting(ctx, fixture.Prefix, fixture.KeepJob); err != nil || count != 1 {
		t.Fatalf("cancellation did not remove exactly one waiting occurrence: %d %v", count, err)
	}
	queued := history(t, ctx, service, "queued")
	if len(queued) != 1 || queued[0].Name != fixture.KeepSchedule || len(history(t, ctx, service, "retrying")) != 1 ||
		len(history(t, ctx, service, "running")) != 1 {
		t.Fatalf("cancellation affected a started or excepted run: %+v", queued)
	}
	var exists bool
	if err := pool.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM db3_go_jobs WHERE id=?)", ordinary).Scan(&exists); err != nil || !exists {
		t.Fatalf("cancellation touched unscheduled work: %v", err)
	}
	if runs, err := service.QueueNextRuns(ctx, fixture.Job); err != nil || len(runs) != 1 || runs[0].Name != fixture.Schedule {
		t.Fatalf("refused maintenance could not restore the waiting run: %+v %v", runs, err)
	}
}
