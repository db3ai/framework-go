package ai

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/db3ai/framework-go/queue"
)

type queuedAttempt struct {
	turn          conversationTurn
	scope         ConversationScope
	prompt        Message
	history       *promptHistory
	checkpoint    []Message
	finalized     *Result
	past          *agentHistory
	creditPending bool
	constructor   []byte
	lifecycle     QueuedRunScope
	usage         RunUsage
	creditCost    *uint32
}

// finalizedTurn stores private provider context with paid output across settlement retries.
// Its embedded result keeps the earlier finalized JSON format readable during rollout.
type finalizedTurn struct {
	Result
	Context   json.RawMessage `json:"context,omitempty"`
	DisplayID string          `json:"assistantItemId,omitempty"`
}

// WorkLocal processes the named queue using committed local wakeups and
// database retry or lease deadlines. Start it at the normal app worker boundary.
func (service *QueuedAgents) WorkLocal(ctx context.Context) error {
	return service.store.jobs.WorkLocal(ctx, service.options.Queue, service.wake, service.ProcessOne)
}

// ProcessOne handles one leased delivery or reconciles one exhausted conversation.
func (service *QueuedAgents) ProcessOne(ctx context.Context) (bool, error) {
	lease, err := service.store.jobs.Claim(ctx, service.options.Queue, service.options.LeaseFor)
	if err != nil {
		return false, err
	}
	if lease == nil {
		worked, err := service.recoverExpired(ctx)
		if err != nil {
			return worked, fmt.Errorf("recover an expired agent turn: %w", err)
		}
		return worked, nil
	}
	return service.processClaimed(ctx, *lease)
}

// LeaseHandler executes queued turns through their conversation and queue transaction fences.
func (service *QueuedAgents) LeaseHandler() queue.LeaseHandler {
	return queue.LeaseHandler{LeaseFor: service.options.LeaseFor, Handle: func(ctx context.Context, lease queue.Lease) (bool, error) {
		worked, err := service.processClaimed(ctx, lease)
		return worked && err == nil, err
	}}
}

// ExpiredRecovery restores conversation state when a final lease expired without a successor.
func (service *QueuedAgents) ExpiredRecovery() queue.QueueRecovery { return service.recoverExpired }

// processClaimed handles a delivery already reserved by the selected pool.
func (service *QueuedAgents) processClaimed(ctx context.Context, lease queue.Lease) (bool, error) {
	delivery, err := checkQueuedDelivery(lease)
	if err != nil {
		return true, service.store.jobs.Finish(ctx, lease, false, service.options.RetryAfter)
	}
	attempt, err := service.startQueued(ctx, lease, delivery)
	if err != nil || attempt == nil {
		if err = ignoreLostWriter(err); err != nil {
			return true, fmt.Errorf("start a queued agent turn: %w", err)
		}
		return true, nil
	}
	defer func() { attempt.lifecycle.close() }()
	service.store.notifyCommitted(ctx, attempt.turn.conversationID)
	deadline, cancel := context.WithDeadline(ctx, lease.Deadline())
	defer cancel()
	execution, unregister := service.store.trackTurn(deadline, attempt.turn.requestID)
	defer unregister()
	var outcome Result
	err = service.store.checkWriter(execution, attempt.turn)
	if err == nil {
		outcome, err = service.executeQueued(execution, lease, attempt)
	}
	if err == nil {
		err = execution.Err()
	}
	commit, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer stop()
	finished := service.finishQueued(commit, lease, attempt, outcome, err, err != nil && ctx.Err() != nil)
	if err := ignoreLostWriter(finished); err != nil {
		return true, fmt.Errorf("finish a queued agent turn: %w", err)
	}
	if finished == nil && err == nil {
		attempt.past.summarizeCompleted(ctx)
	}
	return true, nil
}

// startQueued binds the worker's lease to the admitted request and builds fresh
// history. The conversation lock serializes domain writes, including direct turns.
func (service *QueuedAgents) startQueued(ctx context.Context, lease queue.Lease, delivery queuedDelivery) (*queuedAttempt, error) {
	transaction, err := service.store.jobs.Begin(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, err
	}
	tx := transaction.SQL()
	defer tx.Rollback()
	var id string
	var before uint64
	var finalized []byte
	var constructor []byte
	var scope ConversationScope
	var creditPending bool
	err = tx.QueryRowContext(ctx, `SELECT q.conversation_id,q.input_sequence,c.user_id,c.scope_id,c.agent,q.finalized_result,q.credit_pending,q.constructor_state
		FROM db3_go_ai_queued_runs q JOIN db3_go_ai_conversations c ON c.id=q.conversation_id
		WHERE q.request_id=? AND q.job_id=? AND q.queue_name=?`, delivery.RequestID, lease.ID, lease.Queue).
		Scan(&id, &before, &scope.User, &scope.Scope, &scope.Agent, &finalized, &creditPending, &constructor)
	if errors.Is(err, sql.ErrNoRows) {
		if err := transaction.Fail(ctx, lease); err != nil {
			return nil, err
		}
		return nil, tx.Commit()
	}
	if err != nil {
		return nil, err
	}
	state, err := lockConversation(ctx, tx, scope, id)
	if err != nil {
		return nil, err
	}
	if err := transaction.CheckLease(ctx, lease); err != nil {
		return nil, err
	}
	var attention *AttentionEvent
	state.sequence, attention, err = settleExpiredRequests(ctx, transaction, state, lease.Queue)
	if err != nil {
		return nil, err
	}
	// A previous writer can settle during admission. Publish only after this
	// transaction commits, including when the selected delivery needs to wait.
	commit := func() error {
		if err := tx.Commit(); err != nil {
			return err
		}
		service.store.publishAttention(ctx, attention)
		return nil
	}
	var status string
	if err := tx.QueryRowContext(ctx, "SELECT status FROM db3_go_ai_requests WHERE id=?", delivery.RequestID).Scan(&status); err != nil {
		return nil, err
	}
	turn := conversationTurn{conversationID: id, requestID: delivery.RequestID}
	if status != "queued" && status != "running" {
		if creditPending {
			if err := commit(); err != nil {
				return nil, err
			}
			return nil, service.acknowledgeClosedCredits(ctx, lease, turn, scope, status)
		}
		if err := transaction.Finish(ctx, lease, status == "completed" || status == "cancelled", 0); err != nil {
			return nil, err
		}
		return nil, commit()
	}
	_, paid := service.queuedWallet(scope)
	if creditPending && !paid {
		if err := transaction.Defer(ctx, lease, service.creditRetryDelay()); err != nil {
			return nil, err
		}
		return nil, commit()
	}
	if state.remaining > 0 && state.active.String != delivery.RequestID {
		if err := transaction.Defer(ctx, lease, state.remaining); err != nil {
			return nil, err
		}
		return nil, commit()
	}
	head, err := queuedHead(ctx, tx, id, false)
	if err != nil {
		return nil, err
	}
	if head.jobID != lease.ID {
		return nil, errors.New("queue delivery is ahead of its conversation")
	}
	if state.active.Valid && state.active.String != delivery.RequestID {
		if err := finishConversationRequest(ctx, tx, state.active.String, "failed", nil, nil); err != nil {
			return nil, err
		}
		expired := conversationTurn{conversationID: id, requestID: state.active.String}
		if attention == nil {
			attention, err = recordRunAttention(ctx, tx, expired, "failed")
			if err != nil {
				return nil, err
			}
		}
		state.sequence, err = promoteSteering(ctx, transaction, expired, state.sequence)
		if err != nil {
			return nil, err
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE db3_go_ai_conversations SET active_request=?,
		lease_until=NULL,last_sequence=?,updated_at=UTC_TIMESTAMP(6) WHERE id=?`, delivery.RequestID, state.sequence, id); err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE db3_go_ai_requests SET status='running',
		run_attempt=?,started_at=COALESCE(started_at,UTC_TIMESTAMP(6)) WHERE id=?`, lease.Attempts, delivery.RequestID); err != nil {
		return nil, err
	}
	if paid && !creditPending {
		if _, err := tx.ExecContext(ctx, "UPDATE db3_go_ai_queued_runs SET credit_pending=TRUE WHERE request_id=?", turn.requestID); err != nil {
			return nil, err
		}
	}
	if len(finalized) != 0 {
		var result finalizedTurn
		if err := json.Unmarshal(finalized, &result); err != nil ||
			(strings.TrimSpace(result.Text) == "" && !hasCompletedHostedImage(result.HostedImages)) ||
			len(result.Context) > conversationHistoryBytes {
			return nil, errors.New("saved queued AI result is invalid")
		}
		result.Result.contextCheckpoint = result.Context
		result.Result.displayID = result.DisplayID
		if err := commit(); err != nil {
			return nil, err
		}
		return &queuedAttempt{turn: turn, scope: scope, finalized: &result.Result, creditPending: paid, constructor: constructor}, nil
	}
	history, err := readPromptHistory(ctx, tx, id, before)
	if err != nil {
		return nil, err
	}
	items, err := readQueuedItems(ctx, tx, turn)
	if err != nil {
		return nil, err
	}
	if err := commit(); err != nil {
		return nil, err
	}
	return &queuedAttempt{turn: turn, scope: scope, prompt: items[0], history: history, checkpoint: items[1:], creditPending: paid, constructor: constructor}, nil
}

// executeQueued resolves current application access, then runs the provider or resumes a saved settlement.
func (service *QueuedAgents) executeQueued(ctx context.Context, lease queue.Lease, attempt *queuedAttempt) (_ Result, failure error) {
	defer func() {
		if recover() != nil {
			failure = errors.New("queued agent callback panicked")
		}
	}()
	agent, err := service.resolveQueuedAgent(ctx, attempt)
	if err != nil {
		return Result{}, err
	}
	identity := RunIdentity{Scope: attempt.scope, ConversationID: attempt.turn.conversationID, RequestID: attempt.turn.requestID}
	binding := QueuedAttempt{RunIdentity: identity, JobID: lease.ID, Attempt: lease.Attempts, ProviderFinalized: attempt.finalized != nil}
	if agent.BeforeQueuedRun != nil {
		if err := agent.BeforeQueuedRun(ctx, binding); err != nil {
			return Result{}, err
		}
	}
	if agent.OpenQueuedRun != nil {
		attempt.lifecycle, err = agent.OpenQueuedRun(ctx, binding, &agent)
		if err != nil {
			return Result{}, err
		}
	}
	attempt.past = service.store.newAgentHistory(agent, attempt.scope, attempt.turn)
	policy := service.options.Credits
	wallet, paid := service.queuedWallet(attempt.scope)
	result := attempt.finalized
	if result == nil {
		if err := attempt.past.prepare(ctx, &agent); err != nil {
			return Result{}, err
		}
		providerContext := ctx
		if paid && !policy.startsWithoutCredits(attempt.scope) {
			providerContext = context.WithValue(ctx, agentCreditBudgetKey{}, &agentCreditBudget{
				policy: policy, store: service.store, turn: attempt.turn, scope: attempt.scope, wallet: wallet,
			})
		}
		produced, err := service.runQueuedProvider(providerContext, lease, attempt, agent)
		if err != nil {
			return Result{}, err
		}
		if err := agent.approveFinalOutput(ctx, identity, &produced); err != nil {
			return Result{}, err
		}
		if err := service.finalizeQueuedProvider(ctx, lease, attempt.turn, produced); err != nil {
			return Result{}, err
		}
		result = &produced
	}
	if paid || service.options.Settle != nil || attempt.lifecycle.Complete != nil || attempt.lifecycle.Observe != nil {
		usage, err := service.store.Usage(ctx, attempt.scope, attempt.turn.conversationID, attempt.turn.requestID)
		if err != nil {
			return Result{}, err
		}
		attempt.usage = usage
		if paid {
			credits, err := policy.settle(ctx, wallet, attempt.scope.Agent, attempt.turn.requestID, usage.KnownCostUSD)
			if err != nil {
				return Result{}, err
			}
			attempt.creditCost = &credits
		}
		settlement := QueuedSettlement{
			QueuedTurnReceipt: QueuedTurnReceipt{ConversationID: identity.ConversationID, RequestID: identity.RequestID, JobID: lease.ID},
			Scope:             identity.Scope, Result: *result, Usage: usage,
		}
		if service.options.Settle != nil {
			if err := service.options.Settle(ctx, settlement); err != nil {
				return Result{}, err
			}
		}
		if attempt.lifecycle.Complete != nil {
			if err := attempt.lifecycle.Complete(ctx, settlement); err != nil {
				return Result{}, fmt.Errorf("complete queued agent application checks: %v", err)
			}
		}
	}
	return *result, nil
}

// resolveQueuedAgent restores the admitted constructor or resolves an existing legacy turn.
func (service *QueuedAgents) resolveQueuedAgent(ctx context.Context, attempt *queuedAttempt) (Agent, error) {
	if attempt.constructor != nil {
		return service.options.Registry.resolve(ctx, QueuedAgentBinding{
			Scope: attempt.scope, ConversationID: attempt.turn.conversationID,
		}, attempt.constructor, service.store.pool)
	}
	resolve := service.agents[attempt.scope.Agent]
	if resolve == nil {
		return Agent{}, ErrQueuedAgentState
	}
	return resolve(ctx, attempt.scope)
}

// runQueuedProvider records real calls and tool effects under the job's active fence.
func (service *QueuedAgents) runQueuedProvider(ctx context.Context, lease queue.Lease, attempt *queuedAttempt, agent Agent) (Result, error) {
	if agent.Provider == nil {
		return Result{}, errors.New("queued agent requires a provider")
	}
	agent, err := service.store.withAttentionTool(agent, attempt.turn, &lease)
	if err != nil {
		return Result{}, err
	}
	var applicationStream *agentStream
	if attempt.lifecycle.Observe != nil {
		applicationStream = &agentStream{turn: attempt.turn, emit: func(event AgentStreamEvent) error {
			attempt.lifecycle.observe(ctx, event)
			return nil
		}}
	}
	stream := service.store.observeStream(applicationStream, attempt.turn, uint64(lease.Attempts))
	agent.Provider = recordedProvider{Provider: bindProviderRun(agent.Provider), store: service.store, turn: attempt.turn, lease: &lease,
		scope: attempt.scope, windowTokens: agent.ContextWindowTokens, stream: stream}
	checkpoint := &turnCheckpoint{items: attempt.checkpoint, save: func(message Message) error {
		return service.saveQueuedTool(ctx, lease, attempt.turn, message)
	}}
	result, err := agent.runWithCheckpoint(trackToolRun(ctx, attempt.turn), attempt.prompt, attempt.history, nil, checkpoint, func() ([]Message, error) {
		return service.store.takeSteering(ctx, attempt.turn, &lease, attempt.lifecycle)
	}, stream)
	if err == nil && strings.TrimSpace(result.Text) == "" && !hasCompletedHostedImage(result.HostedImages) {
		return Result{}, errors.New("AI provider returned no final text")
	}
	return result, err
}

// finalizeQueuedProvider saves the output before external settlement so another worker cannot replay paid work.
func (service *QueuedAgents) finalizeQueuedProvider(ctx context.Context, lease queue.Lease, turn conversationTurn, result Result) error {
	if _, err := encodeConversationMessage(result.assistantMessage()); err != nil {
		return err
	}
	data, err := json.Marshal(finalizedTurn{Result: result, Context: result.contextCheckpoint, DisplayID: result.displayID})
	if err != nil || len(data) > conversationMessageBytes+conversationHistoryBytes {
		return errors.New("queued AI result exceeds its durable size limit")
	}
	// The lease check and immutable result must share one commit before settlement can run.
	transaction, err := service.store.jobs.Begin(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	tx := transaction.SQL()
	defer tx.Rollback()
	if _, err := lockQueuedWriter(ctx, transaction, turn, lease); err != nil {
		return err
	}
	saved, err := tx.ExecContext(ctx, `UPDATE db3_go_ai_queued_runs SET finalized_result=?
		WHERE request_id=? AND finalized_result IS NULL`, data, turn.requestID)
	if err != nil {
		return err
	}
	if count, err := saved.RowsAffected(); err != nil || count != 1 {
		return errors.Join(ErrConversationLeaseLost, err)
	}
	return tx.Commit()
}

// saveQueuedTool publishes one canonical call or result under the active lease.
func (service *QueuedAgents) saveQueuedTool(ctx context.Context, lease queue.Lease, turn conversationTurn, message Message) error {
	transaction, err := service.store.jobs.Begin(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	tx := transaction.SQL()
	defer tx.Rollback()
	sequence, err := lockQueuedWriter(ctx, transaction, turn, lease)
	if err != nil {
		return err
	}
	next, err := writeConversationMessages(ctx, tx, turn, sequence, []Message{message})
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE db3_go_ai_conversations
		SET last_sequence=?,updated_at=UTC_TIMESTAMP(6) WHERE id=?`, next, turn.conversationID); err != nil {
		return err
	}
	if err := transaction.CheckLease(ctx, lease); err != nil {
		return err
	}
	return tx.Commit()
}

// acknowledgeStopped releases a stopped delivery without writing any output.
func (service *QueuedAgents) acknowledgeStopped(ctx context.Context, transaction *queue.Transaction, attempt *queuedAttempt, lease queue.Lease) error {
	tx := transaction.SQL()
	turn := attempt.turn
	var status string
	if err := tx.QueryRowContext(ctx, "SELECT status FROM db3_go_ai_requests WHERE id=? AND conversation_id=?",
		turn.requestID, turn.conversationID).Scan(&status); err != nil {
		return err
	}
	if status != "cancelled" {
		return ErrConversationLeaseLost
	}
	if attempt.creditPending {
		if err := tx.Commit(); err != nil {
			return err
		}
		return service.acknowledgeClosedCredits(ctx, lease, turn, attempt.scope, status)
	}
	if err := transaction.Finish(ctx, lease, true, 0); err != nil {
		return err
	}
	return tx.Commit()
}

// finishQueued commits the turn outcome and queue acknowledgement together.
func (service *QueuedAgents) finishQueued(ctx context.Context, lease queue.Lease, attempt *queuedAttempt, result Result, failure error, stopping bool) error {
	turn := attempt.turn
	transaction, err := service.store.jobs.Begin(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	tx := transaction.SQL()
	defer tx.Rollback()
	sequence, err := lockQueuedWriter(ctx, transaction, turn, lease)
	if errors.Is(err, ErrConversationLeaseLost) {
		err := service.acknowledgeStopped(ctx, transaction, attempt, lease)
		if err == nil {
			attempt.observeFailure(ctx, ErrConversationStopped)
		}
		return err
	}
	if err != nil {
		return err
	}
	terminal, settleFailure := false, false
	denied := budgetDenied(failure) || errors.Is(failure, ErrAllowanceExceeded)
	var capacity *ProviderCapacityDeferred
	switch {
	case failure == nil:
		sequence, err = writeConversationMessages(ctx, tx, turn, sequence, []Message{result.assistantMessage()})
		if err != nil {
			return err
		}
		if err := saveModelCheckpoint(ctx, tx, turn, result.contextCheckpoint); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "UPDATE db3_go_ai_queued_runs SET result_text=?,credit_pending=FALSE WHERE request_id=?", result.Text, turn.requestID); err != nil {
			return err
		}
		if err := finishConversationRequest(ctx, tx, turn.requestID, "completed", result.OutputMetadata, nil); err != nil {
			return err
		}
		err = transaction.Finish(ctx, lease, true, 0)
		terminal = true
	case stopping && !denied && !errors.Is(failure, ErrContextLimitExceeded) &&
		!errors.Is(failure, ErrAgentOutputRejected) && !providerOutputInterrupted(failure):
		if _, err := tx.ExecContext(ctx, "UPDATE db3_go_ai_requests SET status='queued' WHERE id=?", turn.requestID); err != nil {
			return err
		}
		err = transaction.Defer(ctx, lease, 0)
	case !denied && !allowanceRefused(failure) && errors.As(failure, &capacity):
		if _, err := tx.ExecContext(ctx, "UPDATE db3_go_ai_requests SET status='queued' WHERE id=?", turn.requestID); err != nil {
			return err
		}
		err = transaction.Defer(ctx, lease, min(capacity.RetryAfter, 7*24*time.Hour))
	default:
		terminal = denied || errors.Is(failure, ErrQueuedAgentState) || errors.Is(failure, ErrInterruptedTool) ||
			errors.Is(failure, ErrHostedContinuationUnavailable) || errors.Is(failure, ErrContextLimitExceeded) ||
			errors.Is(failure, ErrHostedImageRetention) || errors.Is(failure, ErrComputerInterrupted) || errors.Is(failure, ErrAgentOutputRejected) ||
			providerOutputInterrupted(failure)
		if !terminal {
			retried, retryErr := transaction.Retry(ctx, lease, service.options.RetryAfter)
			if retryErr != nil {
				return retryErr
			}
			terminal = !retried
		}
		if terminal {
			if err := finishConversationRequest(ctx, tx, turn.requestID, "failed", nil, failure); err != nil {
				return err
			}
			// Publish the failure before charging it. If charging fails, the same
			// delivery can finish accounting from the terminal row without executing.
			settleFailure = attempt.creditPending
			if !settleFailure {
				err = transaction.Fail(ctx, lease)
			}
		} else {
			_, err = tx.ExecContext(ctx, "UPDATE db3_go_ai_requests SET status='queued' WHERE id=?", turn.requestID)
		}
	}
	if err != nil {
		return err
	}
	var attention *AttentionEvent
	if terminal {
		status := "completed"
		if failure != nil {
			status = "failed"
		}
		attention, err = recordRunAttention(ctx, tx, turn, status)
		if err != nil {
			return err
		}
		sequence, err = promoteSteering(ctx, transaction, turn, sequence)
		if err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE db3_go_ai_conversations SET last_sequence=?,active_request=NULL,
		lease_until=NULL,updated_at=UTC_TIMESTAMP(6) WHERE id=?`, sequence, turn.conversationID); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	defer service.store.publishAttention(ctx, attention)
	service.store.notifyQueue(ctx, lease.Queue)
	service.store.notifyCommitted(ctx, turn.conversationID)
	if terminal {
		if failure == nil {
			attempt.observeCompletion(ctx, result)
		} else {
			attempt.observeFailure(ctx, failure)
		}
	}
	if settleFailure {
		return service.acknowledgeClosedCredits(ctx, lease, turn, attempt.scope, "failed")
	}
	return nil
}

// observeCompletion reports the saved assistant message and usage before releasing the attempt's resources.
func (attempt *queuedAttempt) observeCompletion(ctx context.Context, result Result) {
	if attempt.lifecycle.Observe == nil {
		return
	}
	id := result.displayID
	if id == "" {
		id = attempt.turn.requestID + ":assistant"
	}
	stream := agentStream{emit: func(event AgentStreamEvent) error {
		attempt.lifecycle.observe(ctx, event)
		return nil
	}}
	_ = stream.message(id, "assistant", result.Text, result.Citations, result.FileCitations)
	attempt.lifecycle.observe(ctx, AgentStreamEvent{
		"type": "run.completed", "conversationId": attempt.turn.conversationID, "aiRequestId": attempt.turn.requestID,
		"traceId": attempt.turn.requestID, "usage": attempt.usage, "costUSD": attempt.usage.CompleteCostUSD,
		"creditCost": attempt.creditCost, "finalOutput": result.Text,
	})
}

// observeFailure passes only a stable failure code and summary after the terminal write.
func (attempt *queuedAttempt) observeFailure(ctx context.Context, failure error) {
	if attempt.lifecycle.Observe == nil {
		return
	}
	code, message := streamError(failure)
	result := ConversationResult{ConversationID: attempt.turn.conversationID, RequestID: attempt.turn.requestID}
	attempt.lifecycle.observe(ctx, AgentRunError(result, code, message))
}

// lockQueuedWriter follows the same conversation-then-queue lock order as admission.
func lockQueuedWriter(ctx context.Context, transaction *queue.Transaction, turn conversationTurn, lease queue.Lease) (uint64, error) {
	var sequence uint64
	err := transaction.SQL().QueryRowContext(ctx, `SELECT last_sequence FROM db3_go_ai_conversations
		WHERE id=? AND active_request=? FOR UPDATE`, turn.conversationID, turn.requestID).Scan(&sequence)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrConversationLeaseLost
	}
	if err != nil {
		return 0, err
	}
	return sequence, transaction.CheckLease(ctx, lease)
}

// recoverExpired settles a final expired delivery even when it had no follower.
func (service *QueuedAgents) recoverExpired(ctx context.Context) (bool, error) {
	var turn conversationTurn
	var scope ConversationScope
	var creditPending bool
	err := service.store.pool.QueryRowContext(ctx, `SELECT q.conversation_id,q.request_id,c.user_id,c.scope_id,c.agent,q.credit_pending
		FROM db3_go_ai_queued_runs q JOIN db3_go_ai_conversations c ON c.id=q.conversation_id
		JOIN db3_go_ai_requests r ON r.id=q.request_id JOIN db3_go_jobs j ON j.id=q.job_id
		WHERE q.queue_name=? AND j.state='failed' AND (r.status IN ('queued','running') OR q.credit_pending) LIMIT 1`,
		service.options.Queue).Scan(&turn.conversationID, &turn.requestID, &scope.User, &scope.Scope, &scope.Agent, &creditPending)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	transaction, err := service.store.jobs.Begin(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, err
	}
	tx := transaction.SQL()
	defer tx.Rollback()
	conversation := turn.conversationID
	state := lockedConversation{id: conversation}
	if err := tx.QueryRowContext(ctx, "SELECT active_request,last_sequence FROM db3_go_ai_conversations WHERE id=? FOR UPDATE", conversation).Scan(&state.active, &state.sequence); err != nil {
		return false, err
	}
	_, attention, err := settleExpiredRequests(ctx, transaction, state, service.options.Queue)
	if err != nil {
		return false, err
	}
	if state.active.Valid {
		if _, err := tx.ExecContext(ctx, `UPDATE db3_go_ai_conversations c JOIN db3_go_ai_requests r ON r.id=c.active_request
			SET c.active_request=NULL,c.lease_until=NULL WHERE c.id=? AND r.status='failed'`, conversation); err != nil {
			return false, err
		}
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	defer service.store.publishAttention(ctx, attention)
	service.store.notifyQueue(ctx, service.options.Queue)
	service.store.notifyCommitted(ctx, conversation)
	if creditPending {
		if err := service.settleClosedCredits(ctx, turn, scope); err != nil {
			return true, err
		}
		if _, err := service.store.pool.ExecContext(ctx, "UPDATE db3_go_ai_queued_runs SET credit_pending=FALSE WHERE request_id=?", turn.requestID); err != nil {
			return true, err
		}
	}
	return true, nil
}

// settleExpiredRequests reconciles final queue expiry and hands unread steering to the next worker.
func settleExpiredRequests(ctx context.Context, transaction *queue.Transaction, state lockedConversation, name string) (uint64, *AttentionEvent, error) {
	tx := transaction.SQL()
	rows, err := tx.QueryContext(ctx, `SELECT r.id,q.finalized_result IS NOT NULL FROM db3_go_ai_requests r JOIN db3_go_ai_queued_runs q ON q.request_id=r.id
		JOIN db3_go_jobs j ON j.id=q.job_id WHERE q.conversation_id=? AND q.queue_name=? AND j.state='failed'
		AND r.status IN ('queued','running') ORDER BY q.input_sequence`, state.id, name)
	if err != nil {
		return state.sequence, nil, err
	}
	type expiredRun struct {
		id         string
		paidOutput bool
	}
	var expired []expiredRun
	for rows.Next() {
		var run expiredRun
		if err := rows.Scan(&run.id, &run.paidOutput); err != nil {
			rows.Close()
			return state.sequence, nil, err
		}
		expired = append(expired, run)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return state.sequence, nil, err
	}
	var attention *AttentionEvent
	for _, run := range expired {
		if _, err := tx.ExecContext(ctx, "UPDATE db3_go_ai_requests SET status='failed',finished_at=UTC_TIMESTAMP(6) WHERE id=?", run.id); err != nil {
			return state.sequence, nil, err
		}
		turn := conversationTurn{conversationID: state.id, requestID: run.id}
		if state.active.Valid && state.active.String == run.id {
			status := "failed"
			if run.paidOutput {
				status = "blocked"
			}
			attention, err = recordRunAttention(ctx, tx, turn, status)
			if err != nil {
				return state.sequence, nil, err
			}
		}
		next, err := promoteSteering(ctx, transaction, turn, state.sequence)
		if err != nil {
			return state.sequence, nil, err
		}
		state.sequence = next
	}
	if len(expired) != 0 {
		_, err = tx.ExecContext(ctx, "UPDATE db3_go_ai_conversations SET last_sequence=? WHERE id=?", state.sequence, state.id)
	}
	return state.sequence, attention, err
}

// readQueuedItems retains this entire bounded turn independently of earlier history.
func readQueuedItems(ctx context.Context, tx *sql.Tx, turn conversationTurn) ([]Message, error) {
	rows, err := tx.QueryContext(ctx, `SELECT item FROM db3_go_ai_messages
		WHERE request_id=? AND conversation_id=? ORDER BY sequence_number LIMIT 101`, turn.requestID, turn.conversationID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var items []Message
	remaining := 4 * conversationHistoryBytes
	extended := 0
	for rows.Next() {
		var data []byte
		if err := rows.Scan(&data); err != nil {
			return nil, err
		}
		// Opt-in larger tool records can reach the full file input limit. Regular
		// messages retain the existing bounded active checkpoint window.
		if len(data) > conversationMessageBytes {
			additional := min(len(data), 12*conversationHistoryBytes-extended)
			extended += additional
			remaining += additional
		}
		remaining -= len(data)
		var stored storedConversationMessage
		if remaining < 0 || len(items) >= 100 || json.Unmarshal(data, &stored) != nil {
			return nil, errors.New("saved AI turn exceeds the checkpoint limit or is invalid")
		}
		message, err := stored.queuedMessage()
		if err != nil {
			return nil, err
		}
		items = append(items, message)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(items) == 0 || items[0].Role != "user" || !validConversationPrompt(items[0].Text) {
		return nil, errors.New("saved AI question is invalid")
	}
	return items, nil
}

// ignoreLostWriter leaves a successor responsible for a replaced or expired lease.
func ignoreLostWriter(err error) error {
	if errors.Is(err, queue.ErrLeaseLost) || errors.Is(err, ErrConversationLeaseLost) {
		return nil
	}
	return err
}
