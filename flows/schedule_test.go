package flows

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// scheduleFixture holds portable recurrence and durable start cases.
type scheduleFixture struct {
	Definition Definition
	Child      Definition
	Calendar   []struct {
		Name   string
		Config Values
		After  time.Time
		Due    *time.Time
	}
	Occurrence struct {
		Name        string
		SeedAfter   time.Time
		Due         time.Time
		LatestLabel string
		Output      string
	}
}

// verifyScheduledFlows checks the authored cadence, concurrent admission, and
// late delivery through a separately constructed queue worker.
func verifyScheduledFlows(t *testing.T, pool *sql.DB, compiler *Compiler) {
	t.Helper()
	source, err := os.ReadFile(filepath.Join(os.Getenv("DB3_CONTRACTS_DIR"), "fixtures", "notes-schedules.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture scheduleFixture
	if err := json.Unmarshal(source, &fixture); err != nil {
		t.Fatal(err)
	}
	for _, test := range fixture.Calendar {
		t.Run(test.Name, func(t *testing.T) {
			definition := fixture.Definition
			definition.Triggers = map[string]Trigger{"test": {Type: "trigger.schedule", Config: test.Config}}
			calendar, err := ScheduleTriggers(definition)
			if test.Due == nil {
				if err == nil {
					t.Fatal("invalid calendar was accepted")
				}
				return
			}
			if err != nil || len(calendar) != 1 {
				t.Fatalf("calendar = %+v; error %v", calendar, err)
			}
			due, err := calendar[0].NextAfter(test.After)
			if err != nil || !due.Equal(*test.Due) {
				t.Fatalf("due = %v, want %v; error %v", due, test.Due, err)
			}
		})
	}
	expected := fixture.Occurrence
	latest := fixture.Definition
	latest.Steps = append([]Step(nil), latest.Steps...)
	latest.Steps[0].Config = Values{"label": expected.LatestLabel}
	options := DurableOptions{
		Queue:          "scheduled-workflows",
		ScheduledFlows: []Definition{fixture.Definition},
		ResolveFlow: func(_ context.Context, id string) (Definition, error) {
			switch id {
			case latest.ID:
				return latest, nil
			case fixture.Child.Name:
				return fixture.Child, nil
			default:
				return Definition{}, fmt.Errorf("unknown workflow %q", id)
			}
		},
	}
	producer, err := NewDurable(pool, compiler, options)
	if err != nil {
		t.Fatal(err)
	}
	worker, err := NewDurable(pool, compiler, options)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	type result struct {
		receipts []ScheduleOccurrence
		err      error
	}
	accepted := make(chan result, 2)
	for _, service := range []*Durable{producer, worker} {
		go func() {
			receipts, err := service.KeepSchedulesAt(ctx, expected.SeedAfter)
			accepted <- result{receipts, err}
		}()
	}
	first, second := <-accepted, <-accepted
	if first.err != nil || second.err != nil || len(first.receipts) != 1 || len(second.receipts) != 1 {
		t.Fatalf("concurrent schedule admissions = %+v and %+v", first, second)
	}
	receipt := first.receipts[0]
	if receipt.JobID == "" || receipt.JobID != second.receipts[0].JobID || receipt.Name != expected.Name || !receipt.ScheduledFor.Equal(expected.Due) {
		t.Fatalf("schedule receipt = %+v and %+v", receipt, second.receipts[0])
	}
	before, err := worker.scheduleTime(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// The run, queue acknowledgement and retained receipt share a transaction.
	if _, err := pool.ExecContext(ctx, `CREATE TRIGGER reject_scheduled_start BEFORE UPDATE ON db3_go_queue_receipts FOR EACH ROW
		BEGIN IF OLD.job_name='db3.flows.v2.start' AND NEW.status='succeeded' THEN
		SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='scheduled acknowledgement unavailable'; END IF; END`); err != nil {
		t.Fatal(err)
	}
	_, refused := worker.ProcessOne(ctx, nil)
	if _, err := pool.ExecContext(ctx, "DROP TRIGGER reject_scheduled_start"); err != nil {
		t.Fatal(err)
	}
	if refused == nil || !strings.Contains(refused.Error(), "scheduled acknowledgement unavailable") {
		t.Fatalf("scheduled start acknowledgement should have been refused: %v", refused)
	}
	interrupted, err := worker.queue.Find(ctx, options.Queue, receipt.JobID)
	if err != nil || interrupted.State != "running" {
		t.Fatalf("refused receipt settled the queue job: %+v %v", interrupted, err)
	}
	var parents int
	if err := pool.QueryRowContext(ctx, "SELECT COUNT(*) FROM db3_go_flow_runs WHERE flow_id=?", latest.ID).Scan(&parents); err != nil || parents != 0 {
		t.Fatalf("interrupted scheduled start left %d runs: %v", parents, err)
	}
	if _, err := pool.ExecContext(ctx, "UPDATE db3_go_jobs SET lease_until=UTC_TIMESTAMP(6) WHERE id=?", receipt.JobID); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if processed, err := worker.ProcessOne(ctx, nil); !processed || err != nil {
			t.Fatalf("replacement worker could not accept the scheduled run and its child: %t %v", processed, err)
		}
	}
	claimed, err := worker.queue.Claim(ctx, options.Queue, 30*time.Second)
	if err != nil || claimed == nil {
		t.Fatalf("could not claim child work before worker replacement: %+v %v", claimed, err)
	}
	if _, err := pool.ExecContext(ctx, "UPDATE db3_go_jobs SET lease_until=UTC_TIMESTAMP(6) WHERE id=?", claimed.ID); err != nil {
		t.Fatal(err)
	}
	drainSteps(t, worker)
	after, err := worker.scheduleTime(ctx)
	if err != nil {
		t.Fatal(err)
	}
	receipts, err := worker.ScheduleOccurrences(ctx, expected.Name, 10)
	if err != nil || len(receipts) != 2 {
		t.Fatalf("a late job should have opened only the next future slot: %+v, %v", receipts, err)
	}
	next, completed := receipts[0], receipts[1]
	if next.RunID != "" || !next.ScheduledFor.After(before) || next.ScheduledFor.After(after.Truncate(time.Minute).Add(time.Minute)) ||
		completed.JobID != receipt.JobID || completed.RunID == "" {
		t.Fatalf("occurrence history = %+v", receipts)
	}
	run, err := worker.Read(ctx, completed.RunID)
	if err != nil || run.Status != "completed" || run.FlowID != fixture.Definition.ID || run.Output["saved"] != expected.Output {
		t.Fatalf("latest scheduled run = %+v, error %v", run, err)
	}
	child, err := worker.Read(ctx, run.Steps["accept"].NestedRunID)
	if err != nil || child.FlowID != fixture.Child.ID || child.ParentRunID != run.ID || child.Output["saved"] != expected.Output {
		t.Fatalf("recovered child = %+v, error %v", child, err)
	}
	if err := pool.QueryRowContext(ctx, "SELECT COUNT(*) FROM db3_go_flow_runs WHERE flow_id=?", latest.ID).Scan(&parents); err != nil || parents != 1 {
		t.Fatalf("scheduled delivery created %d parent runs: %v", parents, err)
	}
	var children int
	if err := pool.QueryRowContext(ctx, "SELECT COUNT(*) FROM db3_go_flow_runs WHERE parent_run_id=?", run.ID).Scan(&children); err != nil || children != 1 {
		t.Fatalf("resuming child work left %d child runs: %v", children, err)
	}
	if _, err := pool.ExecContext(ctx, "DELETE FROM db3_go_jobs WHERE id=? AND state='succeeded'", completed.JobID); err != nil {
		t.Fatal(err)
	}
	history, err := worker.History(ctx, "succeeded", 10)
	if err != nil || len(history) != 1 || history[0].JobID != completed.JobID || history[0].Attempts != 2 {
		t.Fatalf("history after queue cleanup = %+v %v", history, err)
	}
}
