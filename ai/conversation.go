package ai

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/queue"
)

// ErrConversationUnavailable applies equally to a missing conversation and an
// identity mismatch. Applications can return the same response for both cases.
var ErrConversationUnavailable = errors.New("AI conversation is unavailable")

// ErrConversationBusy indicates that a current writer still owns the next turn.
var ErrConversationBusy = errors.New("the AI conversation already has an active turn")

// ErrConversationLeaseLost indicates that a former writer can no longer commit.
var ErrConversationLeaseLost = errors.New("the AI conversation writer expired or was replaced")

const (
	conversationTimeout      = 5 * time.Minute
	conversationHistoryLimit = 100
	conversationHistoryBytes = 1024 * 1024
	conversationMessageBytes = 256 * 1024
)

// ConversationScope is the trusted identity of a conversation. Empty User or
// Scope identifies an explicitly anonymous or unscoped conversation.
type ConversationScope struct {
	User  string
	Scope string
	Agent string
	// Metadata binds optional trusted project fields when admitting or resuming a turn.
	Metadata *ConversationMetadata
}

// ConversationMetadata names the string or null fields that distinguish a shared family.
type ConversationMetadata map[string]*string

// ConversationResult includes the persisted turn's identities and agent output.
type ConversationResult struct {
	Result
	ConversationID string
	RequestID      string
	// CreditCost is the settled number of credits when this turn was charged.
	CreditCost *uint32 `json:"creditCost,omitempty"`
}

// StoredMessage is one admitted message in the conversation's canonical order.
type StoredMessage struct {
	Sequence uint64
	Message  Message
}

// ConversationStore admits and reads private turns using an application-owned pool.
type ConversationStore struct {
	pool             *sql.DB
	jobs             *queue.Queue
	wakeMu           sync.Mutex
	wake             map[string]chan struct{}
	attemptMu        sync.Mutex
	attempts         map[string]map[*runningTurn]struct{}
	observer         atomic.Pointer[ConversationObserver]
	signals          atomic.Pointer[ConversationSignals]
	attentionHandler atomic.Pointer[AttentionHandler]
}

// conversationTurn is the immutable writer identity checked on every saved batch.
type conversationTurn struct {
	conversationID  string
	requestID       string
	parentRequestID string
}

// NewConversationStore binds a pool. Hosts explicitly apply its schema during setup.
func NewConversationStore(pool *sql.DB) (*ConversationStore, error) {
	if pool == nil {
		return nil, errors.New("AI conversations require an application database")
	}
	jobs, err := queue.New(pool)
	if err != nil {
		return nil, err
	}
	return &ConversationStore{
		pool: pool, jobs: jobs, wake: map[string]chan struct{}{},
		attempts: map[string]map[*runningTurn]struct{}{},
	}, nil
}

// Run starts or resumes a conversation. Admission commits the user message
// before the provider call, and every subsequent write checks the same lease.
func (store *ConversationStore) Run(ctx context.Context, agent Agent, scope ConversationScope, conversationID, prompt string) (ConversationResult, error) {
	return store.run(ctx, agent, scope, conversationID, prompt, nil)
}

// RunWithFiles admits one prompt with application-authorized managed files.
func (store *ConversationStore) RunWithFiles(ctx context.Context, agent Agent, scope ConversationScope, conversationID, prompt string, files []string) (ConversationResult, error) {
	return store.runQuestion(ctx, agent, scope, conversationID, Message{Role: "user", Text: prompt, Files: files}, nil)
}

// run admits and settles a turn under the same lease, with optional console events for this turn only.
func (store *ConversationStore) run(ctx context.Context, agent Agent, scope ConversationScope, conversationID, prompt string, stream *agentStream) (ConversationResult, error) {
	return store.runQuestion(ctx, agent, scope, conversationID, Message{Role: "user", Text: prompt}, stream)
}

// runQuestion checkpoints the admitted message and resolves its file references outside SQL locks.
func (store *ConversationStore) runQuestion(ctx context.Context, agent Agent, scope ConversationScope, conversationID string, prompt Message, stream *agentStream) (result ConversationResult, err error) {
	if err := scope.validate(); err != nil {
		return result, err
	}
	if !validConversationPrompt(prompt.Text) {
		return result, errors.New("an AI conversation requires bounded, nonempty text")
	}
	if err := ValidateUserFiles(prompt.Files); err != nil {
		return result, err
	}
	if agent.Provider == nil || strings.TrimSpace(agent.Model) == "" {
		return result, errors.New("agent requires a provider and model")
	}
	parent, err := toolRequestParent(ctx, "", scope.User, scope.Scope, false)
	if err != nil {
		return result, err
	}
	if parent != "" {
		agent.Usage = nil
	}
	var credits *agentCreditBudget
	if policy := agent.Credits; policy != nil && parent == "" {
		if policy.Credits == nil || policy.Wallet == nil {
			return result, errors.New("agent credits require a credit service and wallet selector")
		}
		if wallet, paid := policy.Wallet(scope); paid {
			credits = &agentCreditBudget{policy: policy, store: store, scope: scope, wallet: wallet}
		}
	}
	prepaid := credits
	if credits != nil && credits.policy.startsWithoutCredits(scope) {
		prepaid = nil
	}
	turn, history, err := store.begin(ctx, scope, conversationID, parent, prompt, prepaid)
	if err != nil {
		return result, err
	}
	result.ConversationID, result.RequestID = turn.conversationID, turn.requestID
	stream = store.observeStream(stream, turn, 1)
	deadline, cancel := context.WithTimeout(ctx, conversationTimeout)
	defer cancel()
	turnContext, unregister := store.trackTurn(deadline, turn.requestID)
	defer unregister()
	if credits != nil {
		credits.turn = turn
	}
	if prepaid != nil {
		turnContext = context.WithValue(turnContext, agentCreditBudgetKey{}, prepaid)
	}
	settled := false
	defer func() {
		if !settled {
			cleanup, release := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			defer release()
			cleanupErr := store.publish(cleanup, turn, nil, "failed", nil, nil, err)
			if !errors.Is(cleanupErr, ErrConversationLeaseLost) {
				err = errors.Join(err, cleanupErr)
			}
			if errors.Is(context.Cause(turnContext), ErrConversationStopped) {
				err = errors.Join(ErrConversationStopped, err)
			}
			if credits != nil {
				credits.settleDirect(ctx)
			}
		}
	}()
	if err := store.checkWriter(turnContext, turn); err != nil {
		return result, err
	}
	agent, err = store.withAttentionTool(agent, turn, nil)
	if err != nil {
		return result, err
	}
	past := store.newAgentHistory(agent, scope, turn)
	if err := past.prepare(turnContext, &agent); err != nil {
		return result, err
	}
	if stream != nil {
		if err := stream.admitted(turn, prompt.Text, agent.Tools); err != nil {
			return result, err
		}
	}
	agent.Provider = recordedProvider{Provider: bindProviderRun(agent.Provider), store: store, turn: turn, scope: scope,
		windowTokens: agent.ContextWindowTokens, stream: stream}
	result.Result, err = agent.runWithCheckpoint(trackToolRun(turnContext, turn), prompt, history, func(tools []Message) error {
		return store.publish(turnContext, turn, tools, "", nil, nil, nil)
	}, nil, func() ([]Message, error) { return store.takeSteering(turnContext, turn, nil, QueuedRunScope{}) }, stream)
	if err != nil {
		return result, err
	}
	if strings.TrimSpace(result.Text) == "" && !hasCompletedHostedImage(result.HostedImages) {
		return result, errors.New("AI provider returned no final output")
	}
	identity := RunIdentity{Scope: scope, ConversationID: turn.conversationID, RequestID: turn.requestID}
	if err = agent.approveFinalOutput(turnContext, identity, &result.Result); err != nil {
		result.Result = Result{}
		return result, err
	}
	if err = store.publish(turnContext, turn, []Message{result.assistantMessage()}, "completed",
		result.contextCheckpoint, result.OutputMetadata, nil); err != nil {
		return result, err
	}
	settled = true
	if credits != nil {
		result.CreditCost = credits.settleDirect(ctx)
	}
	past.summarizeCompleted(ctx)
	return result, nil
}

// validConversationPrompt applies the same bound to direct and queued text input.
func validConversationPrompt(prompt string) bool {
	return strings.TrimSpace(prompt) != "" && utf8.ValidString(prompt) && len(prompt) <= 128*1024
}

// Messages returns a bounded page in ascending sequence order. A caller must
// supply the exact trusted identity. Set before to zero for the latest page.
func (store *ConversationStore) Messages(ctx context.Context, scope ConversationScope, id string, before uint64, limit int) ([]StoredMessage, error) {
	if err := scope.validate(); err != nil {
		return nil, err
	}
	if !db.ValidID(id) {
		return nil, ErrConversationUnavailable
	}
	var allowed string
	err := store.pool.QueryRowContext(ctx, `SELECT id FROM db3_go_ai_conversations
		WHERE id=? AND user_id=? AND scope_id=? AND agent=?`, id, scope.User, scope.Scope, scope.Agent).Scan(&allowed)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrConversationUnavailable
	}
	if err != nil {
		return nil, err
	}
	return readConversationMessages(ctx, store.pool, id, before, max(1, min(limit, conversationHistoryLimit)))
}

// validate bounds exact identities without translating their case or namespace.
func (scope ConversationScope) validate() error {
	if strings.TrimSpace(scope.Agent) == "" {
		return errors.New("an AI conversation requires an agent identity")
	}
	for _, identity := range []string{scope.User, scope.Scope, scope.Agent} {
		if len(identity) > 255 || !utf8.ValidString(identity) {
			return errors.New("AI conversation identity is invalid")
		}
	}
	return nil
}

// begin locks the conversation while checking its scope, selecting history and
// assigning a request. It releases all database locks before calling the model.
func (store *ConversationStore) begin(ctx context.Context, scope ConversationScope, id, parent string, prompt Message, credits *agentCreditBudget) (conversationTurn, *promptHistory, error) {
	request, err := db.NewID()
	if err != nil {
		return conversationTurn{}, nil, err
	}
	transaction, err := store.jobs.Begin(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return conversationTurn{}, nil, err
	}
	tx := transaction.SQL()
	defer tx.Rollback()
	if parent != "" {
		if err := requireRequestOwner(ctx, tx, parent, scope.User, scope.Scope); err != nil {
			return conversationTurn{}, nil, err
		}
	}
	state, err := lockConversation(ctx, tx, scope, id)
	if err != nil {
		return conversationTurn{}, nil, err
	}
	head, err := queuedHead(ctx, tx, state.id, false)
	if err != nil {
		return conversationTurn{}, nil, err
	}
	if state.remaining > 0 || head.jobID != "" {
		return conversationTurn{}, nil, ErrConversationBusy
	}
	if credits != nil {
		if err := credits.policy.admitWallet(ctx, tx, credits.wallet); err != nil {
			return conversationTurn{}, nil, err
		}
	}
	var attention *AttentionEvent
	if state.active.Valid {
		if err := finishConversationRequest(ctx, tx, state.active.String, "failed", nil, nil); err != nil {
			return conversationTurn{}, nil, err
		}
		expired := conversationTurn{conversationID: state.id, requestID: state.active.String}
		attention, err = recordRunAttention(ctx, tx, expired, "failed")
		if err != nil {
			return conversationTurn{}, nil, err
		}
		sequence, err := promoteSteering(ctx, transaction, expired, state.sequence)
		if err != nil {
			return conversationTurn{}, nil, err
		}
		if sequence != state.sequence {
			head, err := queuedHead(ctx, tx, state.id, false)
			if err != nil {
				return conversationTurn{}, nil, err
			}
			if _, err := tx.ExecContext(ctx, `UPDATE db3_go_ai_conversations
				SET active_request=NULL,lease_until=NULL,last_sequence=?,updated_at=UTC_TIMESTAMP(6) WHERE id=?`, sequence, state.id); err != nil {
				return conversationTurn{}, nil, err
			}
			if err := tx.Commit(); err != nil {
				return conversationTurn{}, nil, err
			}
			store.publishAttention(ctx, attention)
			store.notifyQueue(ctx, head.queue)
			store.notifyCommitted(ctx, state.id)
			return conversationTurn{}, nil, ErrConversationBusy
		}
	}
	history, err := readPromptHistory(ctx, tx, state.id, state.sequence+1)
	if err != nil {
		return conversationTurn{}, nil, err
	}
	turn := conversationTurn{conversationID: state.id, requestID: request, parentRequestID: parent}
	next, err := writeQuestion(ctx, tx, turn, state.sequence, prompt, "running")
	if err != nil {
		return conversationTurn{}, nil, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE db3_go_ai_conversations SET active_request=?,
		lease_until=TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(6)),last_sequence=?,updated_at=UTC_TIMESTAMP(6) WHERE id=?`,
		request, conversationTimeout.Microseconds(), next, state.id); err != nil {
		return conversationTurn{}, nil, err
	}
	if err := tx.Commit(); err != nil {
		return conversationTurn{}, nil, err
	}
	store.publishAttention(ctx, attention)
	store.notifyCommitted(ctx, state.id)
	return turn, history, nil
}

// publish commits a complete message batch or settles a turn under its lease.
func (store *ConversationStore) publish(ctx context.Context, turn conversationTurn, messages []Message, status string, checkpoint, outputMetadata []byte, failure error) error {
	transaction, err := store.jobs.Begin(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	tx := transaction.SQL()
	defer tx.Rollback()
	sequence, err := lockDirectWriter(ctx, tx, turn)
	if err != nil {
		return err
	}
	next, err := writeConversationMessages(ctx, tx, turn, sequence, messages)
	if err != nil {
		return err
	}
	if err := saveModelCheckpoint(ctx, tx, turn, checkpoint); err != nil {
		return err
	}
	statement := "UPDATE db3_go_ai_conversations SET last_sequence=?,updated_at=UTC_TIMESTAMP(6)"
	var releasedQueue string
	var attention *AttentionEvent
	if status != "" {
		if err := finishConversationRequest(ctx, tx, turn.requestID, status, outputMetadata, failure); err != nil {
			return err
		}
		attention, err = recordRunAttention(ctx, tx, turn, status)
		if err != nil {
			return err
		}
		next, err = promoteSteering(ctx, transaction, turn, next)
		if err != nil {
			return err
		}
		statement += ",active_request=NULL,lease_until=NULL"
		head, err := queuedHead(ctx, tx, turn.conversationID, false)
		if err != nil {
			return err
		}
		if head.jobID != "" {
			if err := transaction.Expedite(ctx, head.queue, head.jobID); err != nil {
				return err
			}
			releasedQueue = head.queue
		}
	}
	updated, err := tx.ExecContext(ctx, statement+" WHERE id=? AND active_request=? AND lease_until>UTC_TIMESTAMP(6)",
		next, turn.conversationID, turn.requestID)
	if err != nil {
		return err
	}
	count, err := updated.RowsAffected()
	if err != nil {
		return err
	}
	if count != 1 {
		return ErrConversationLeaseLost
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	store.publishAttention(ctx, attention)
	if releasedQueue != "" {
		store.notifyQueue(ctx, releasedQueue)
	}
	if status != "" {
		store.notifyCommitted(ctx, turn.conversationID)
	}
	return nil
}

// lockDirectWriter locks only the live direct lease for the current root.
func lockDirectWriter(ctx context.Context, tx *sql.Tx, turn conversationTurn) (uint64, error) {
	var sequence uint64
	err := tx.QueryRowContext(ctx, `SELECT last_sequence FROM db3_go_ai_conversations
		WHERE id=? AND active_request=? AND lease_until>UTC_TIMESTAMP(6) FOR UPDATE`,
		turn.conversationID, turn.requestID).Scan(&sequence)
	if errors.Is(err, sql.ErrNoRows) {
		err = ErrConversationLeaseLost
	}
	return sequence, err
}

type lockedConversation struct {
	id        string
	active    sql.NullString
	remaining time.Duration
	sequence  uint64
}

// lockConversation creates or locks an exact actor, scope and agent binding.
func lockConversation(ctx context.Context, tx *sql.Tx, scope ConversationScope, id string) (lockedConversation, error) {
	if id == "" {
		id, err := db.NewID()
		if err != nil {
			return lockedConversation{}, err
		}
		var metadata []byte
		if scope.Metadata != nil {
			metadata, err = json.Marshal(scope.Metadata)
			if err != nil {
				return lockedConversation{}, err
			}
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO db3_go_ai_conversations
			(id,user_id,scope_id,agent,metadata,created_at,updated_at) VALUES (?,?,?,?,?,UTC_TIMESTAMP(6),UTC_TIMESTAMP(6))`,
			id, scope.User, scope.Scope, scope.Agent, metadata)
		return lockedConversation{id: id}, err
	}
	if !db.ValidID(id) {
		return lockedConversation{}, ErrConversationUnavailable
	}
	state := lockedConversation{id: id}
	var remaining int64
	var metadata []byte
	err := tx.QueryRowContext(ctx, `SELECT active_request,
		COALESCE(TIMESTAMPDIFF(MICROSECOND,UTC_TIMESTAMP(6),lease_until),0),last_sequence,metadata
		FROM db3_go_ai_conversations WHERE id=? AND user_id=? AND scope_id=? AND agent=? FOR UPDATE`,
		id, scope.User, scope.Scope, scope.Agent).Scan(&state.active, &remaining, &state.sequence, &metadata)
	if errors.Is(err, sql.ErrNoRows) {
		return lockedConversation{}, ErrConversationUnavailable
	}
	if err == nil && scope.Metadata != nil {
		var saved map[string]any
		if len(metadata) != 0 && json.Unmarshal(metadata, &saved) != nil || !pastMetadataMatches(saved, *scope.Metadata) {
			return lockedConversation{}, ErrConversationUnavailable
		}
	}
	state.remaining = time.Duration(remaining) * time.Microsecond
	return state, err
}

// writeQuestion commits the accepted prompt and its stable logical turn order together.
func writeQuestion(ctx context.Context, tx *sql.Tx, turn conversationTurn, sequence uint64, prompt Message, status string) (uint64, error) {
	if _, err := tx.ExecContext(ctx, `INSERT INTO db3_go_ai_requests
		(id,conversation_id,status,input_sequence,created_at,run_attempt,started_at,parent_request_id)
		VALUES (?,?,?,?,UTC_TIMESTAMP(6),IF(?='running',1,0),IF(?='running',UTC_TIMESTAMP(6),NULL),NULLIF(?,''))`,
		turn.requestID, turn.conversationID, status, sequence+1, status, status, turn.parentRequestID); err != nil {
		return sequence, err
	}
	return writeConversationMessages(ctx, tx, turn, sequence, []Message{prompt})
}

// finishConversationRequest records a terminal state in the caller's transaction.
func finishConversationRequest(ctx context.Context, tx *sql.Tx, requestID, status string, outputMetadata []byte, failure error) error {
	_, err := tx.ExecContext(ctx, `UPDATE db3_go_ai_requests SET status=?,error_code=NULLIF(?,''),output_metadata=?,finished_at=UTC_TIMESTAMP(6)
		WHERE id=? AND status='running'`, status, runFailureCode(failure), outputMetadata, requestID)
	return err
}

// writeConversationMessages appends an ordered batch inside the caller's lock.
func writeConversationMessages(ctx context.Context, tx *sql.Tx, turn conversationTurn, sequence uint64, messages []Message) (uint64, error) {
	for _, message := range messages {
		item, err := encodeConversationMessage(message)
		if err != nil {
			return sequence, err
		}
		sequence++
		if _, err := tx.ExecContext(ctx, `INSERT INTO db3_go_ai_messages
			(conversation_id,sequence_number,request_id,item) VALUES (?,?,?,?)`,
			turn.conversationID, sequence, turn.requestID, item); err != nil {
			return sequence, err
		}
	}
	return sequence, nil
}

// encodeConversationMessage enforces the same limit for a saved draft and its published history.
func encodeConversationMessage(message Message) ([]byte, error) {
	limit := conversationMessageBytes
	if message.Role == "tool" {
		limit = 2*maxToolResultBudget + conversationMessageBytes
	} else if len(message.Calls) != 0 {
		limit = maxToolArgumentBudget + conversationMessageBytes
	}
	item, err := json.Marshal(message)
	if err != nil || len(item) > limit {
		return nil, errors.New("AI message exceeds its persistence limit or is invalid")
	}
	if message.hostedContinuation != nil {
		item, err = json.Marshal(storedConversationMessage{Message: message, HostedContinuation: message.hostedContinuation})
		if err != nil || len(item) > limit+conversationHistoryBytes {
			return nil, errors.New("AI hosted tool checkpoint exceeds its persistence limit or is invalid")
		}
	}
	return item, nil
}

type conversationReader interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

// readConversationMessages reads the latest bounded prefix in reverse order
// so older attachments or tool outputs cannot dominate a newer prompt.
func readConversationMessages(ctx context.Context, reader conversationReader, id string, before uint64, limit int) ([]StoredMessage, error) {
	if before == 0 {
		before = ^uint64(0)
	}
	rows, err := reader.QueryContext(ctx, `SELECT sequence_number,item FROM db3_go_ai_messages
		WHERE conversation_id=? AND sequence_number<? ORDER BY sequence_number DESC LIMIT ?`, id, before, limit)
	if err != nil {
		return nil, err
	}
	return latestConversationMessages(rows)
}

// readPromptHistory orders prior items by accepted turn and omits all future prompts.
func readPromptHistory(ctx context.Context, tx *sql.Tx, id string, before uint64) (*promptHistory, error) {
	saved, through, err := readModelCheckpoint(ctx, tx, id, before)
	if err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT COALESCE(r.input_sequence,m.sequence_number),m.item FROM db3_go_ai_messages m
		JOIN db3_go_ai_requests r ON r.id=m.request_id
		WHERE m.conversation_id=? AND COALESCE(r.input_sequence,m.sequence_number)<?
		ORDER BY COALESCE(r.input_sequence,m.sequence_number) DESC,m.sequence_number DESC LIMIT ?`,
		id, before, conversationHistoryLimit)
	if err != nil {
		return nil, err
	}
	history, err := latestConversationMessages(rows)
	if err != nil {
		return nil, err
	}
	prompt := &promptHistory{messages: completedHistory(history), context: saved}
	if saved != nil {
		first := 0
		for first < len(history) && history[first].Sequence <= through {
			first++
		}
		prompt.later = completedHistory(history[first:])
	}
	return prompt, nil
}

// latestConversationMessages reads a bounded prefix ordered newest first.
func latestConversationMessages(rows *sql.Rows) ([]StoredMessage, error) {
	defer rows.Close()
	var messages []StoredMessage
	remaining := conversationHistoryBytes
	for rows.Next() {
		var row StoredMessage
		var item []byte
		if err := rows.Scan(&row.Sequence, &item); err != nil {
			return nil, err
		}
		if len(item) > remaining {
			break
		}
		remaining -= len(item)
		if err := json.Unmarshal(item, &row.Message); err != nil {
			return nil, fmt.Errorf("stored AI message is invalid: %w", err)
		}
		messages = append(messages, row)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	slices.Reverse(messages)
	return messages, nil
}

// completedHistory includes a tool exchange only when all its results
// survived. A context window can start inside a batch and a failed turn can end inside one.
func completedHistory(history []StoredMessage) []Message {
	result := make([]Message, 0, len(history))
	for index := 0; index < len(history); index++ {
		message := history[index].Message
		if message.Role == "tool" {
			continue
		}
		if len(message.Calls) == 0 {
			result = append(result, message)
			continue
		}
		end := index + len(message.Calls)
		if end >= len(history) {
			continue
		}
		complete := true
		for offset, call := range message.Calls {
			tool := history[index+offset+1].Message
			if tool.Role != "tool" || tool.ToolCallID != call.ID {
				complete = false
				break
			}
		}
		if complete {
			calls := message.Calls
			if slices.ContainsFunc(calls, isComputerCall) {
				message.Calls = slices.DeleteFunc(slices.Clone(calls), isComputerCall)
			}
			if message.Text != "" || len(message.Calls) != 0 {
				result = append(result, message)
			}
			for offset, call := range calls {
				if !call.Computer {
					result = append(result, history[index+1+offset].Message)
				}
			}
			index = end
		}
	}
	return result
}
