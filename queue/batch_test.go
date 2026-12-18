package queue_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/queue"
)

// TestBatchReturnsAcknowledgedPrefix checks ordinary and recorded dispatch against real SQL.
func TestBatchReturnsAcknowledgedPrefix(t *testing.T) {
	pool, work := setupRecordedQueue(t)
	ctx := t.Context()
	lane, err := db.NewID()
	if err != nil {
		t.Fatal(err)
	}
	work = work.WithRecordedJobs(map[queue.JobType]queue.RecordedJobFactory{
		recordedExample: func(_ context.Context, data json.RawMessage) (queue.NewJobRun, error) {
			var input map[string]any
			err := json.Unmarshal(data, &input)
			return queue.NewJobRun{TenantID: "batch-workspace", Input: input}, err
		},
	})
	requests := []queue.DispatchRequest{
		{Queue: lane, Job: recordedExample, Data: json.RawMessage(`{"step":"first"}`), Options: queue.Options{IdempotencyKey: "first"}},
		{Queue: lane, Job: queue.JobType{Name: "ordinary", Version: 1}, Data: json.RawMessage(`{}`)},
		{Queue: lane, Job: queue.JobType{Name: "invalid job name", Version: 1}, Data: json.RawMessage(`{}`)},
		{Queue: lane, Job: queue.JobType{Name: "unattempted", Version: 1}, Data: json.RawMessage(`{}`)},
	}
	accepted, err := work.Batch(ctx, requests)
	if err == nil || len(accepted) != 2 {
		t.Fatalf("batch lost its accepted prefix: %v (%v)", accepted, err)
	}
	recorded, err := work.Find(ctx, lane, accepted[0])
	if err != nil || recorded.RunID == "" {
		t.Fatalf("first receipt lost its recorded run: %+v (%v)", recorded, err)
	}
	run, err := work.FindJobRun(ctx, "batch-workspace", recorded.RunID)
	if err != nil || run.Input["step"] != "first" {
		t.Fatalf("batch did not save named input: %+v (%v)", run, err)
	}
	ordinary, err := work.Find(ctx, lane, accepted[1])
	if err != nil || ordinary.Name != "ordinary" || ordinary.RunID != "" {
		t.Fatalf("second receipt does not identify independent work: %+v (%v)", ordinary, err)
	}
	again, err := work.Batch(ctx, requests[:1])
	if err != nil || len(again) != 1 || again[0] != accepted[0] {
		t.Fatalf("retry did not recover the original receipt: %v (%v)", again, err)
	}
	var count int
	err = pool.QueryRowContext(ctx, "SELECT COUNT(*) FROM db3_go_jobs WHERE queue_name=?", lane).Scan(&count)
	if err != nil || count != 2 {
		t.Fatalf("batch tried work after the rejected item: %d (%v)", count, err)
	}
}
