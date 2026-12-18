package ai

import (
	"context"
	"errors"
	"testing"
)

// TestQueuedConversationSettlementRetry preserves the final output and one usage charge after a lost settlement acknowledgement.
func TestQueuedConversationSettlementRetry(t *testing.T) {
	ctx := t.Context()
	pool := queuedTestDatabase(t)
	if _, err := pool.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS usage_charges (
		request_id CHAR(26) PRIMARY KEY, amount DECIMAL(20,8) NOT NULL
	) ENGINE=InnoDB`); err != nil {
		t.Fatal(err)
	}
	const answer = "Provider work already paid for"
	const amount = 0.000106
	scope := ConversationScope{User: "usage-owner", Scope: "note", Agent: "notes"}
	input, output, total := uint64(120), uint64(40), uint64(160)
	cost := amount
	calls := 0
	agent := Agent{
		Model: "fixture",
		Provider: conversationProvider(func(context.Context, Request) (Message, error) {
			calls++
			return Message{Text: answer, Usage: &TokenUsage{
				InputTokens: &input, OutputTokens: &output, TotalTokens: &total, CostUSD: &cost,
			}}, nil
		}),
	}
	var admitted QueuedTurnReceipt
	settlements := 0
	settle := func(ctx context.Context, current QueuedSettlement) error {
		settlements++
		if current.QueuedTurnReceipt != admitted || current.Scope != scope ||
			current.Result.Text != answer || current.Usage.ProviderRequestCount != 1 ||
			current.Usage.CompleteCostUSD == nil || *current.Usage.CompleteCostUSD != amount {
			t.Fatalf("settlement evidence = %+v", current)
		}
		_, err := pool.ExecContext(ctx, `INSERT INTO usage_charges(request_id,amount) VALUES(?,?)
			ON DUPLICATE KEY UPDATE request_id=request_id`, current.RequestID, current.Usage.KnownCostUSD)
		if err == nil && settlements == 1 {
			return errors.New("the caller lost the acknowledgement after the charge committed")
		}
		return err
	}
	options := QueuedAgentOptions{Queue: "ai-usage", MaxAttempts: 2, Settle: settle}
	worker := queuedTestAgent(t, pool, options, agent)
	if err := worker.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	var err error
	admitted, err = worker.Submit(ctx, scope, "", "Explain the note", "usage-key")
	if err != nil {
		t.Fatal(err)
	}
	runOne(t, worker, true)
	status, err := worker.ReadRun(ctx, scope, admitted.ConversationID, admitted.RequestID)
	if err != nil || status.Status != "queued" || status.Text != nil || calls != 1 {
		t.Fatalf("pending settlement status = %+v, calls %d (%v)", status, calls, err)
	}
	history, err := worker.store.Messages(ctx, scope, admitted.ConversationID, 0, 10)
	if err != nil || len(history) != 1 || history[0].Message.Role != "user" {
		t.Fatalf("settlement published premature assistant output: %+v (%v)", history, err)
	}
	restarted := queuedTestAgent(t, pool, options, agent)
	runOne(t, restarted, true)
	requireQueuedResult(t, restarted, scope, admitted, "completed", answer)
	if calls != 1 || settlements != 2 {
		t.Fatalf("provider calls = %d, settlement attempts = %d", calls, settlements)
	}
	var charges int
	var paid float64
	if err := pool.QueryRowContext(ctx, "SELECT COUNT(*),SUM(amount) FROM usage_charges WHERE request_id=?", admitted.RequestID).
		Scan(&charges, &paid); err != nil || charges != 1 || paid != amount {
		t.Fatalf("committed charges = %d, %f (%v)", charges, paid, err)
	}
}
