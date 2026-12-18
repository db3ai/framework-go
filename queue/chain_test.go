package queue_test

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/queue"
	"github.com/db3ai/framework-go/scheduler"
)

// TestQueueChainCommitsSuccessorsWithThePrecedingLease exercises rollback, release and replay on MariaDB.
func TestQueueChainCommitsSuccessorsWithThePrecedingLease(t *testing.T) {
	pool, work := setupRecordedQueue(t)
	ctx := t.Context()
	lane, err := db.NewID()
	if err != nil {
		t.Fatal(err)
	}
	steps := []queue.ChainStep{
		{Job: "source.prepare", PayloadVersion: 1, Data: json.RawMessage(`{"job":"unrelated.action"}`)},
		{Job: "review.check", PayloadVersion: 2, Data: json.RawMessage(`{"state":"ready"}`)},
		{Job: "publish.note", PayloadVersion: 1, Data: json.RawMessage(`{}`)},
	}
	options := queue.Options{IdempotencyKey: "chain", MaxAttempts: 2}
	head, err := work.Chain(ctx, lane, steps, options)
	if err != nil {
		t.Fatal(err)
	}
	if same, err := work.Chain(ctx, lane, steps, options); err != nil || head != same {
		t.Fatalf("identical chain returned %q: %v", same, err)
	}
	edited := append([]queue.ChainStep(nil), steps...)
	edited[2].Data = []byte(`{"revised":true}`)
	if _, err := work.Chain(ctx, lane, edited, options); !errors.Is(err, queue.ErrIdempotencyConflict) {
		t.Fatalf("changed continuation should conflict: %v", err)
	}
	if err := scheduler.CheckAppWork(ctx, pool, []string{"review.check"}, nil); !errors.Is(err, scheduler.ErrOutstandingWork) {
		t.Fatalf("maintenance missed the queued continuation: %v", err)
	}
	if err := scheduler.CheckAppWork(ctx, pool, []string{"unrelated.action"}, nil); err != nil {
		t.Fatalf("maintenance treated application data as a job identity: %v", err)
	}

	first := claimChainStep(t, work, lane, steps[0].Job)
	if first.ID != head {
		t.Fatalf("accepted head changed identity: %s", first.ID)
	}
	tx, err := work.Begin(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.SQL().Rollback()
	if err := tx.Finish(ctx, first, true, 0); err != nil {
		t.Fatal(err)
	}
	if err := tx.SQL().Rollback(); err != nil {
		t.Fatal(err)
	}
	if lease, err := work.Claim(ctx, lane, time.Minute); err != nil || lease != nil {
		t.Fatalf("rollback exposed a successor: %v (%v)", lease, err)
	}
	if err := work.Finish(ctx, first, true, 0); err != nil {
		t.Fatal(err)
	}
	if err := work.Finish(ctx, first, true, 0); !errors.Is(err, queue.ErrLeaseLost) {
		t.Fatalf("repeating a settlement did not lose the original lease: %v", err)
	}

	second := claimChainStep(t, work, lane, steps[1].Job)
	if second.Version != steps[1].PayloadVersion || second.MaxAttempts != options.MaxAttempts {
		t.Fatalf("successor lost its version or inherited attempt limit: %+v", second)
	}
	if err := work.Finish(ctx, second, false, 0); err != nil {
		t.Fatal(err)
	}
	second = claimChainStep(t, work, lane, steps[1].Job)
	if err := work.Finish(ctx, second, false, 0); err != nil {
		t.Fatal(err)
	}
	if lease, err := work.Claim(ctx, lane, time.Minute); err != nil || lease != nil {
		t.Fatalf("failed step released a successor: %v (%v)", lease, err)
	}
	replay, err := work.RetryFailed(ctx, lane, second.ID, queue.RetryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	replacement := claimChainStep(t, work, lane, steps[1].Job)
	if replacement.ID != replay || replacement.RetryOf != second.ID || replacement.Attempts != 1 {
		t.Fatalf("replay lost its lineage or fresh attempt budget: %+v", replacement)
	}
	if err := work.Finish(ctx, replacement, true, 0); err != nil {
		t.Fatal(err)
	}
	third := claimChainStep(t, work, lane, steps[2].Job)
	if err := work.Finish(ctx, third, true, 0); err != nil {
		t.Fatal(err)
	}
	if lease, err := work.Claim(ctx, lane, time.Minute); err != nil || lease != nil {
		t.Fatalf("chain produced extra work: %v (%v)", lease, err)
	}
}

// claimChainStep asserts the next actual reservation on the isolated fixture queue.
func claimChainStep(t *testing.T, work *queue.Queue, lane, name string) queue.Lease {
	t.Helper()
	lease, err := work.Claim(t.Context(), lane, time.Minute)
	if err != nil || lease == nil || lease.Name != name {
		t.Fatalf("expected %s to be claimable: %v (%v)", name, lease, err)
	}
	return *lease
}
