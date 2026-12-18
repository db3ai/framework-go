package ai

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

// TestQueuedConversationCheckpoint exercises receipts, one active turn,
// a failed provider attempt after saving tool output and steering, then execution under a new worker.
func TestQueuedConversationCheckpoint(t *testing.T) {
	pool := queuedTestDatabase(t)
	ctx := t.Context()
	scope := ConversationScope{User: "fixture-user", Scope: "a-note", Agent: "notes"}
	reads, modelAfterTool := 0, 0
	var producer *QueuedAgents
	var initial QueuedTurnReceipt
	agent := Agent{
		Model: "fixture",
		Tools: []Tool{{
			ToolDefinition: ToolDefinition{Name: "read_note", Parameters: json.RawMessage(`{"type":"object","properties":{}}`)},
			Call: func(context.Context, json.RawMessage) (any, error) {
				reads++
				return "Stored context", nil
			},
		}},
		Provider: conversationProvider(func(_ context.Context, request Request) (Message, error) {
			last := request.Messages[len(request.Messages)-1]
			switch {
			case last.Text == "Only the saved context, please":
				previous := request.Messages[len(request.Messages)-2]
				if previous.Role != "tool" || previous.Text != `"Stored context"` {
					return Message{}, errors.New("steering was restored out of order")
				}
				modelAfterTool++
				if modelAfterTool == 1 {
					return Message{}, errors.New("provider interrupted after the tool")
				}
				return Message{Text: "First response"}, nil
			case last.Text == "First question":
				for _, message := range request.Messages {
					if message.Text == "Second question" {
						return Message{}, errors.New("future question entered the active turn")
					}
				}
				steered, err := producer.Steer(ctx, scope, initial.ConversationID, "Only the saved context, please", "guidance")
				if err != nil || !steered.Accepted {
					return Message{}, errors.New("could not steer the active model call")
				}
				return Message{Calls: []ToolCall{{ID: "read-1", Name: "read_note", Argument: json.RawMessage("{}")}}}, nil
			case last.Text == "Second question":
				if request.Messages[len(request.Messages)-2].Text == "First response" {
					return Message{Text: "Second response"}, nil
				}
			}
			return Message{}, errors.New("misordered conversation history")
		}),
	}
	options := QueuedAgentOptions{Queue: "ai-checkpoints", RetryAfter: time.Minute, MaxAttempts: 2}
	producer = queuedTestAgent(t, pool, options, agent)
	if err := producer.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	type submission struct {
		receipt QueuedTurnReceipt
		err     error
	}
	admitted := make(chan submission, 2)
	for range 2 {
		go func() {
			receipt, err := producer.Submit(ctx, scope, "", "First question", "test-send")
			admitted <- submission{receipt, err}
		}()
	}
	first, duplicate := <-admitted, <-admitted
	if first.err != nil || duplicate.err != nil || first.receipt != duplicate.receipt {
		t.Fatalf("concurrent acceptances = %+v and %+v", first, duplicate)
	}
	initial = first.receipt
	if _, err := producer.Submit(ctx, scope, "", "Another question", "test-send"); !errors.Is(err, ErrSubmissionConflict) {
		t.Fatalf("changed submission = %v", err)
	}
	next, err := producer.Submit(ctx, scope, initial.ConversationID, "Second question", "test-follow")
	if err != nil {
		t.Fatal(err)
	}
	runOne(t, producer, true)
	if reads != 1 || modelAfterTool != 1 {
		t.Fatalf("first attempt did not save the expected tool: %d, %d", reads, modelAfterTool)
	}
	worker := queuedTestAgent(t, pool, options, agent)
	runOne(t, worker, false)
	job, err := worker.store.jobs.Find(ctx, options.Queue, next.JobID)
	if err != nil || job.Attempts != 0 {
		t.Fatalf("blocked follower spent an attempt: %+v, %v", job, err)
	}
	if _, err := pool.ExecContext(ctx, "UPDATE db3_go_jobs SET available_at=UTC_TIMESTAMP(6) WHERE id=?", initial.JobID); err != nil {
		t.Fatal(err)
	}
	runOne(t, worker, true)
	runOne(t, worker, true)
	requireQueuedResult(t, worker, scope, initial, "completed", "First response")
	requireQueuedResult(t, worker, scope, next, "completed", "Second response")
	if reads != 1 || modelAfterTool != 2 {
		t.Fatalf("worker replayed a saved tool: %d, %d", reads, modelAfterTool)
	}
}

// TestQueuedConversationExpiredCheckpoint resumes saved tool output and steering after the final claimed lease expires.
func TestQueuedConversationExpiredCheckpoint(t *testing.T) {
	pool := queuedTestDatabase(t)
	ctx := t.Context()
	scope := ConversationScope{User: "lease-owner", Scope: "note", Agent: "notes"}
	var producer *QueuedAgents
	var accepted QueuedTurnReceipt
	reads, calls := 0, 0
	agent := Agent{
		Model: "fixture",
		Tools: []Tool{{
			ToolDefinition: ToolDefinition{Name: "read_note", Parameters: json.RawMessage(`{"type":"object","properties":{}}`)},
			// Call reads the stored note once so any accidental replay is observable.
			Call: func(context.Context, json.RawMessage) (any, error) {
				reads++
				return "Stored note", nil
			},
		}},
		Provider: conversationProvider(func(ctx context.Context, request Request) (Message, error) {
			calls++
			if calls == 1 {
				receipt, err := producer.Steer(ctx, scope, accepted.ConversationID, "Use the saved note", "expiry-steering")
				if err != nil || !receipt.Accepted {
					return Message{}, errors.New("could not steer the first model call")
				}
				return Message{Calls: []ToolCall{{ID: "read-1", Name: "read_note", Argument: json.RawMessage("{}")}}}, nil
			}
			if count := len(request.Messages); count < 2 ||
				request.Messages[count-1].Text != "Use the saved note" || request.Messages[count-2].Text != `"Stored note"` {
				return Message{}, errors.New("saved tool output and steering were not restored in order")
			}
			if calls == 2 {
				// Expire the physical lease after the checkpoints commit and before the old worker returns.
				if _, err := pool.ExecContext(ctx, "UPDATE db3_go_jobs SET lease_until=UTC_TIMESTAMP(6) WHERE id=?", accepted.JobID); err != nil {
					return Message{}, err
				}
				return Message{Text: "Expired answer"}, nil
			}
			return Message{Text: "Recovered answer"}, nil
		}),
	}
	options := QueuedAgentOptions{Queue: "ai-expiry-checkpoint", MaxAttempts: 1}
	producer = queuedTestAgent(t, pool, options, agent)
	if err := producer.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	var err error
	accepted, err = producer.Submit(ctx, scope, "", "Read the note", "expiry-checkpoint")
	if err != nil {
		t.Fatal(err)
	}
	runOne(t, producer, true)
	requireQueuedResult(t, producer, scope, accepted, "running", "")
	replacement := queuedTestAgent(t, pool, options, agent)
	runOne(t, replacement, true)
	requireQueuedResult(t, replacement, scope, accepted, "completed", "Recovered answer")
	job, err := replacement.store.jobs.Find(ctx, options.Queue, accepted.JobID)
	if err != nil || job.Attempts != 2 || reads != 1 || calls != 3 {
		t.Fatalf("replacement did not resume the abandoned checkpoint: attempts=%d, reads=%d, calls=%d, error=%v",
			job.Attempts, reads, calls, err)
	}
	runOne(t, replacement, false)
}

// TestQueuedConversationExpiry releases the follower and promotes unread steering after a worker loss.
func TestQueuedConversationExpiry(t *testing.T) {
	pool := queuedTestDatabase(t)
	ctx := t.Context()
	scope := ConversationScope{User: "expiry-owner", Scope: "note", Agent: "notes"}
	agent := Agent{Model: "fixture", Provider: conversationProvider(func(_ context.Context, request Request) (Message, error) {
		switch request.Messages[len(request.Messages)-1].Text {
		case "Second":
			return Message{Text: "Replacement ran"}, nil
		case "Unread guidance":
			if request.Messages[len(request.Messages)-2].Text == "Replacement ran" {
				return Message{Text: "Follow-up ran"}, nil
			}
		}
		return Message{}, errors.New("exhausted conversation lost its FIFO order")
	})}
	service := queuedTestAgent(t, pool, QueuedAgentOptions{Queue: "ai-expiry", MaxAttempts: 1}, agent)
	if err := service.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	first, err := service.Submit(ctx, scope, "", "First", "")
	if err != nil {
		t.Fatal(err)
	}
	// Rows accepted before the policy column existed retain final-expiry settlement.
	if _, err := pool.ExecContext(ctx, "UPDATE db3_go_jobs SET fail_on_expired_final_attempt=NULL WHERE id=?", first.JobID); err != nil {
		t.Fatal(err)
	}
	follow, err := service.Submit(ctx, scope, first.ConversationID, "Second", "")
	if err != nil {
		t.Fatal(err)
	}
	lease, err := service.store.jobs.Claim(ctx, service.options.Queue, time.Minute)
	if err != nil || lease == nil || lease.ID != first.JobID {
		t.Fatalf("first claim = %+v (%v)", lease, err)
	}
	started, err := service.startQueued(ctx, *lease, queuedDelivery{RequestID: first.RequestID})
	if err != nil || started == nil {
		t.Fatalf("admission = %+v (%v)", started, err)
	}
	steered, err := service.Steer(ctx, scope, first.ConversationID, "Unread guidance", "unread")
	if err != nil || !steered.Accepted {
		t.Fatalf("steering = %+v (%v)", steered, err)
	}
	if _, err := pool.ExecContext(ctx, "UPDATE db3_go_jobs SET lease_until=TIMESTAMPADD(SECOND,-1,UTC_TIMESTAMP(6)) WHERE id=?", first.JobID); err != nil {
		t.Fatal(err)
	}
	runOne(t, service, true)
	requireQueuedResult(t, service, scope, first, "failed", "")
	requireQueuedResult(t, service, scope, follow, "completed", "Replacement ran")
	var followup QueuedTurnReceipt
	followup.ConversationID = first.ConversationID
	if err := pool.QueryRowContext(ctx, `SELECT q.request_id,q.job_id FROM db3_go_ai_steering s
		JOIN db3_go_ai_queued_runs q ON q.request_id=s.followup_id WHERE s.request_id=?`, first.RequestID).
		Scan(&followup.RequestID, &followup.JobID); err != nil {
		t.Fatal(err)
	}
	runOne(t, service, true)
	requireQueuedResult(t, service, scope, followup, "completed", "Follow-up ran")
}

// TestQueuedConversationRecovery refuses to replay an interrupted tool and
// allows an application to restore its result explicitly.
func TestQueuedConversationRecovery(t *testing.T) {
	pool := queuedTestDatabase(t)
	for _, name := range []string{"with-recovery", "without-recovery"} {
		t.Run(name, func(t *testing.T) {
			scope := ConversationScope{User: "recovery-user", Scope: name, Agent: "notes"}
			calls, recoveries := 0, 0
			tool := Tool{ToolDefinition: ToolDefinition{Name: "read_note", Parameters: json.RawMessage(`{"type":"object","properties":{}}`)},
				Call: func(context.Context, json.RawMessage) (any, error) {
					calls++
					return nil, errors.New("the saved result was interrupted")
				}}
			if name == "with-recovery" {
				tool.Recover = func(_ context.Context, call ToolCall) (any, error) {
					recoveries++
					if call.ID != "read-1" {
						return nil, errors.New("wrong durable call")
					}
					return "Recovered", nil
				}
			}
			agent := Agent{Model: "fixture", Tools: []Tool{tool}, Provider: conversationProvider(func(_ context.Context, request Request) (Message, error) {
				if request.Messages[len(request.Messages)-1].Role == "tool" {
					return Message{Text: "Recovered answer"}, nil
				}
				return Message{Calls: []ToolCall{{ID: "read-1", Name: "read_note", Argument: json.RawMessage("{}")}}}, nil
			})}
			options := QueuedAgentOptions{Queue: "ai-" + name, MaxAttempts: 3}
			service := queuedTestAgent(t, pool, options, agent)
			if err := service.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			receipt, err := service.Submit(t.Context(), scope, "", "Read the note", "")
			if err != nil {
				t.Fatal(err)
			}
			runOne(t, service, true)
			worker := queuedTestAgent(t, pool, options, agent)
			runOne(t, worker, true)
			runOne(t, worker, false)
			if name == "with-recovery" {
				requireQueuedResult(t, worker, scope, receipt, "completed", "Recovered answer")
				if recoveries != 1 {
					t.Fatalf("recoveries = %d", recoveries)
				}
			} else {
				requireQueuedResult(t, worker, scope, receipt, "failed", "")
			}
			if calls != 1 {
				t.Fatalf("interrupted effect was called %d times", calls)
			}
		})
	}
}

// TestQueuedConversationDirectHandoff verifies that a direct turn hands off
// queued followers promptly after its durable completion.
func TestQueuedConversationDirectHandoff(t *testing.T) {
	pool := queuedTestDatabase(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	scope := ConversationScope{User: "handoff-owner", Scope: "note", Agent: "notes"}
	started, release := make(chan struct{}), make(chan struct{})
	agent := Agent{Model: "fixture", Provider: conversationProvider(func(ctx context.Context, request Request) (Message, error) {
		prompt := request.Messages[len(request.Messages)-1].Text
		if prompt == "Direct" {
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
				return Message{}, ctx.Err()
			}
		}
		return Message{Text: prompt + " answered"}, nil
	})}
	service := queuedTestAgent(t, pool, QueuedAgentOptions{Queue: "ai-handoff"}, agent)
	if err := service.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	first, err := service.store.Run(ctx, agent, scope, "", "Seed")
	if err != nil {
		t.Fatal(err)
	}
	direct := make(chan error, 1)
	go func() {
		_, err := service.store.Run(ctx, agent, scope, first.ConversationID, "Direct")
		direct <- err
	}()
	select {
	case <-started:
	case err := <-direct:
		t.Fatalf("direct turn did not start: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var receipts []QueuedTurnReceipt
	for _, prompt := range []string{"Queued one", "Queued two"} {
		receipt, err := service.Submit(ctx, scope, first.ConversationID, prompt, "")
		if err != nil {
			t.Fatal(err)
		}
		receipts = append(receipts, receipt)
	}
	runOne(t, service, false)
	close(release)
	if err := <-direct; err != nil {
		t.Fatal(err)
	}
	runOne(t, service, true)
	runOne(t, service, true)
	requireQueuedResult(t, service, scope, receipts[0], "completed", "Queued one answered")
	requireQueuedResult(t, service, scope, receipts[1], "completed", "Queued two answered")
}

// TestQueuedConversationRemoteStop fences a late task even when another host owns its provider.
func TestQueuedConversationRemoteStop(t *testing.T) {
	pool := queuedTestDatabase(t)
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	scope := ConversationScope{User: "stop-owner", Scope: "note", Agent: "notes"}
	started, release := make(chan struct{}), make(chan struct{})
	agent := Agent{Model: "fixture", Provider: conversationProvider(func(ctx context.Context, request Request) (Message, error) {
		switch request.Messages[len(request.Messages)-1].Text {
		case "Blocked":
			close(started)
			select {
			case <-release:
				return Message{Text: "Late result"}, nil
			case <-ctx.Done():
				return Message{}, ctx.Err()
			}
		case "Fresh":
			return Message{Text: "Fresh result"}, nil
		default:
			return Message{}, errors.New("cancelled follower reached the model")
		}
	})}
	options := QueuedAgentOptions{Queue: "ai-stop-remote"}
	owner := queuedTestAgent(t, pool, options, agent)
	worker := queuedTestAgent(t, pool, options, agent)
	if err := owner.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	first, err := owner.Submit(ctx, scope, "", "Blocked", "")
	if err != nil {
		t.Fatal(err)
	}
	follower, err := owner.Submit(ctx, scope, first.ConversationID, "Pending", "")
	if err != nil {
		t.Fatal(err)
	}
	settled := make(chan error, 1)
	go func() {
		_, err := worker.ProcessOne(ctx)
		settled <- err
	}()
	select {
	case <-started:
	case err := <-settled:
		t.Fatalf("remote worker did not start: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := owner.store.Stop(ctx, scope, first.ConversationID); err != nil {
		t.Fatal(err)
	}
	requireQueuedResult(t, owner, scope, first, "cancelled", "")
	requireQueuedResult(t, owner, scope, follower, "cancelled", "")
	fresh, err := owner.store.Run(ctx, agent, scope, first.ConversationID, "Fresh")
	if err != nil || fresh.Text != "Fresh result" {
		t.Fatalf("fresh turn = %+v (%v)", fresh, err)
	}
	close(release)
	if err := <-settled; err != nil {
		t.Fatal(err)
	}
	runOne(t, owner, true)
	runOne(t, owner, false)
	history, err := owner.store.Messages(ctx, scope, first.ConversationID, 0, 100)
	if err != nil || len(history) != 4 || history[3].Message.Text != "Fresh result" {
		t.Fatalf("late remote writer changed history: %+v (%v)", history, err)
	}
}

// TestQueuedConversationStopDuringDirect signals the direct caller and releases its waiting job.
func TestQueuedConversationStopDuringDirect(t *testing.T) {
	pool := queuedTestDatabase(t)
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	scope := ConversationScope{User: "direct-stop-owner", Scope: "note", Agent: "notes"}
	started, stopped := make(chan struct{}), make(chan error, 1)
	agent := Agent{Model: "fixture", Provider: conversationProvider(func(ctx context.Context, request Request) (Message, error) {
		switch request.Messages[len(request.Messages)-1].Text {
		case "Seed":
			return Message{Text: "Seed result"}, nil
		case "Direct":
			close(started)
			<-ctx.Done()
			stopped <- context.Cause(ctx)
			return Message{Text: "Late result"}, nil
		}
		return Message{}, errors.New("cancelled follower reached the model")
	})}
	service := queuedTestAgent(t, pool, QueuedAgentOptions{Queue: "ai-stop-direct"}, agent)
	if err := service.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	seed, err := service.store.Run(ctx, agent, scope, "", "Seed")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := service.store.Run(ctx, agent, scope, seed.ConversationID, "Direct")
		done <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	pending, err := service.Submit(ctx, scope, seed.ConversationID, "Pending", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := service.store.Stop(ctx, scope, seed.ConversationID); err != nil {
		t.Fatal(err)
	}
	if cause := <-stopped; !errors.Is(cause, ErrConversationStopped) {
		t.Fatalf("direct provider stopped with %v", cause)
	}
	if err := <-done; !errors.Is(err, ErrConversationStopped) {
		t.Fatalf("stopped direct turn returned %v", err)
	}
	runOne(t, service, true)
	runOne(t, service, false)
	requireQueuedResult(t, service, scope, pending, "cancelled", "")
	history, err := service.store.Messages(ctx, scope, seed.ConversationID, 0, 100)
	if err != nil || len(history) != 4 || history[3].Message.Text != "Pending" {
		t.Fatalf("stopped direct writer changed history: %+v (%v)", history, err)
	}
}

// queuedTestDatabase restricts these worker tests to the isolated Go schema.
func queuedTestDatabase(t *testing.T) *sql.DB {
	t.Helper()
	dsn := os.Getenv("DB3_TEST_DSN")
	if dsn == "" {
		t.Skip("set DB3_TEST_DSN for durable queued conversations")
	}
	options, err := mysql.ParseDSN(dsn)
	if err != nil || !strings.HasPrefix(options.DBName, "db3_go_test_") {
		t.Fatal("a disposable db3_go_test_ database is required")
	}
	pool, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pool.Close() })
	return pool
}

// queuedTestAgent opens a stand-alone worker with only the trusted fixture agent.
func queuedTestAgent(t *testing.T, pool *sql.DB, options QueuedAgentOptions, agent Agent) *QueuedAgents {
	t.Helper()
	store, err := NewConversationStore(pool)
	if err != nil {
		t.Fatal(err)
	}
	service, err := NewQueuedAgents(store, options, map[string]ResolveQueuedAgent{
		"notes": func(context.Context, ConversationScope) (Agent, error) { return agent, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	return service
}

// runOne asserts native delivery without depending on a polling loop.
func runOne(t *testing.T, service *QueuedAgents, want bool) {
	t.Helper()
	worked, err := service.ProcessOne(t.Context())
	if err != nil || worked != want {
		t.Fatalf("queue worked = %v, want %v (%v)", worked, want, err)
	}
}

// requireQueuedResult reads a terminal state using the same trusted scope as admission.
func requireQueuedResult(t *testing.T, service *QueuedAgents, scope ConversationScope, receipt QueuedTurnReceipt, status, text string) {
	t.Helper()
	run, err := service.ReadRun(t.Context(), scope, receipt.ConversationID, receipt.RequestID)
	if err != nil || run.Status != status || (text != "" && (run.Text == nil || *run.Text != text)) ||
		(text == "" && run.Text != nil) {
		t.Fatalf("run = %+v, want %s %q (%v)", run, status, text, err)
	}
}
