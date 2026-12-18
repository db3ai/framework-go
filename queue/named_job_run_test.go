package queue_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/queue"
)

// TestNamedRecordedDispatch proves stable dedupe, compatible ordinary jobs and rollback on real MariaDB.
func TestNamedRecordedDispatch(t *testing.T) {
	pool, work := setupRecordedQueue(t)
	ctx := t.Context()
	lane, err := db.NewID()
	if err != nil {
		t.Fatal(err)
	}
	payload := json.RawMessage(`{"tenant":"named","subject":"note"}`)
	legacyOptions := queue.Options{IdempotencyKey: "legacy-summary"}
	legacy, err := work.Dispatch(ctx, lane, recordedExample.Name, 1, payload, legacyOptions)
	if err != nil {
		t.Fatal(err)
	}
	work = work.WithRecordedJobs(map[queue.JobType]queue.RecordedJobFactory{
		recordedExample: func(_ context.Context, payload json.RawMessage) (queue.NewJobRun, error) {
			var input map[string]any
			if err := json.Unmarshal(payload, &input); err != nil {
				return queue.NewJobRun{}, err
			}
			tenant, _ := input["tenant"].(string)
			return queue.NewJobRun{TenantID: tenant, Input: input}, nil
		},
	})
	sameLegacy, err := work.Dispatch(ctx, lane, recordedExample.Name, 1, payload, legacyOptions)
	if err != nil || sameLegacy != legacy {
		t.Fatalf("registration changed the receipt for existing work: %q (%v)", sameLegacy, err)
	}
	options := queue.Options{IdempotencyKey: "first-summary"}
	id, err := work.Dispatch(ctx, lane, recordedExample.Name, 1, payload, options)
	if err != nil {
		t.Fatal(err)
	}
	same, err := work.Dispatch(ctx, lane, recordedExample.Name, 1, payload, options)
	if err != nil || same != id {
		t.Fatalf("duplicate acceptance returned %q: %v", same, err)
	}
	if _, err := work.Dispatch(ctx, lane, recordedExample.Name, 1, []byte(`{"tenant":"named","subject":"other"}`), options); !errors.Is(err, queue.ErrIdempotencyConflict) {
		t.Fatalf("changed input should conflict: %v", err)
	}
	job, err := work.Find(ctx, lane, id)
	if err != nil {
		t.Fatal(err)
	}
	var reference map[string]string
	if err := json.Unmarshal(job.Payload, &reference); err != nil || len(reference) != 2 ||
		reference["runId"] != job.RunID || reference["deliveryKey"] != id {
		t.Fatalf("expected a portable recorded reference: %s (%v)", job.Payload, err)
	}
	run, err := work.FindJobRun(ctx, "named", job.RunID)
	if err != nil || run.Input["subject"] != "note" || run.Status != queue.JobRunWaiting {
		t.Fatalf("named acceptance lost its input: %+v (%v)", run, err)
	}
	txn, err := work.Begin(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer txn.SQL().Rollback()
	if _, err := txn.Dispatch(ctx, lane, recordedExample.Name, 1, []byte(`{"subject":"missing tenant"}`), queue.Options{}); err == nil {
		t.Fatal("accepted a run without an authorized tenant")
	}
	plain, err := txn.Dispatch(ctx, lane, recordedExample.Name, 2, payload, queue.Options{})
	if err != nil {
		t.Fatal(err)
	}
	transactional, err := txn.Dispatch(ctx, lane, recordedExample.Name, 1, payload, queue.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := txn.SQL().Commit(); err != nil {
		t.Fatal(err)
	}
	ordinary, err := work.Find(ctx, lane, plain)
	if err != nil || ordinary.RunID != "" || string(ordinary.Payload) != string(payload) {
		t.Fatalf("unregistered version did not retain the original payload: %+v (%v)", ordinary, err)
	}
	accepted, err := work.Find(ctx, lane, transactional)
	if err != nil || accepted.RunID == "" {
		t.Fatalf("transaction did not retain the run: %+v (%v)", accepted, err)
	}
	var deliveries int
	if err := pool.QueryRowContext(ctx, "SELECT COUNT(*) FROM db3_go_jobs WHERE queue_name=?", lane).Scan(&deliveries); err != nil || deliveries != 4 {
		t.Fatalf("expected two recorded jobs, a legacy receipt and an unregistered delivery: %d (%v)", deliveries, err)
	}
	rollback, err := work.Begin(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer rollback.SQL().Rollback()
	rolledBack, err := rollback.Dispatch(ctx, lane, recordedExample.Name, 1, payload, queue.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := rollback.SQL().Rollback(); err != nil {
		t.Fatal(err)
	}
	var runs int
	if err := pool.QueryRowContext(ctx, "SELECT COUNT(*) FROM job_runs WHERE delivery_key=?", rolledBack).Scan(&runs); err != nil || runs != 0 {
		t.Fatalf("rolled-back acceptance leaked a run: %d (%v)", runs, err)
	}
}
