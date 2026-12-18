package ai

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/queue"
)

// SteeringReceipt identifies the running turn that accepted a message.
type SteeringReceipt struct {
	Accepted  bool    `json:"accepted"`
	RequestID *string `json:"requestId"`
}

type steeringMessage struct {
	id          uint64
	key         string
	input       Message
	queue       string
	maxAttempts int
	constructor []byte
}

// Steer accepts text for the active turn. A duplicate key within that turn
// retains its original message. The named service supplies late follow-up routing.
func (service *QueuedAgents) Steer(ctx context.Context, scope ConversationScope, id, prompt, key string) (SteeringReceipt, error) {
	return service.SteerWithFiles(ctx, scope, id, prompt, key, nil)
}

// SteerWithFiles accepts an active turn's guidance and authorized media IDs.
// The first submission for a key retains both its text and attachment order.
func (service *QueuedAgents) SteerWithFiles(ctx context.Context, scope ConversationScope, id, prompt, key string, files []string) (SteeringReceipt, error) {
	return service.steer(ctx, scope, id, prompt, key, files, nil)
}

// SteerRegistered captures the constructor to use if unread guidance becomes a follow-up turn.
func (service *QueuedAgents) SteerRegistered(ctx context.Context, scope ConversationScope, id, prompt, key string, files []string, agent QueuedAgentState) (SteeringReceipt, error) {
	state, err := service.options.Registry.prepare(scope.Agent, agent)
	if err != nil {
		return SteeringReceipt{}, err
	}
	return service.steer(ctx, scope, id, prompt, key, files, state)
}

// steer saves the first message and its follow-up state under the active conversation lock.
func (service *QueuedAgents) steer(ctx context.Context, scope ConversationScope, id, prompt, key string, files []string, constructor []byte) (SteeringReceipt, error) {
	if err := scope.validate(); err != nil {
		return SteeringReceipt{}, err
	}
	if !db.ValidID(id) {
		return SteeringReceipt{}, ErrConversationUnavailable
	}
	prompt = strings.TrimSpace(prompt)
	if !validConversationPrompt(prompt) || len(utf16.Encode([]rune(prompt))) > 32_000 ||
		!utf8.ValidString(key) || strings.TrimSpace(key) == "" || len(key) > 128 {
		return SteeringReceipt{}, errors.New("invalid steering message or submission key")
	}
	if !service.acceptsAgent(scope.Agent, constructor) {
		return SteeringReceipt{}, errors.New("queued agent is not registered")
	}
	if err := ValidateUserFiles(files); err != nil {
		return SteeringReceipt{}, err
	}
	var encoded []byte
	if len(files) > 0 {
		var err error
		encoded, err = json.Marshal(files)
		if err != nil {
			return SteeringReceipt{}, err
		}
	}
	// Pending input must be inserted under the same lock as the active writer's completion.
	tx, err := service.store.pool.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return SteeringReceipt{}, err
	}
	defer tx.Rollback()
	state, err := lockConversation(ctx, tx, scope, id)
	if err != nil {
		return SteeringReceipt{}, err
	}
	if !state.active.Valid || state.remaining < 0 {
		return SteeringReceipt{}, nil
	}
	var status string
	if err := tx.QueryRowContext(ctx, "SELECT status FROM db3_go_ai_requests WHERE id=?", state.active.String).Scan(&status); err != nil {
		return SteeringReceipt{}, err
	}
	if status != "running" {
		return SteeringReceipt{}, nil
	}
	requestID := state.active.String
	currentQueue, err := steeringQueue(ctx, tx, requestID)
	if err != nil {
		return SteeringReceipt{}, err
	}
	if currentQueue != "" && currentQueue != service.options.Queue {
		return SteeringReceipt{}, ErrConversationBusy
	}
	tail, err := queuedHead(ctx, tx, id, true)
	if err != nil {
		return SteeringReceipt{}, err
	}
	if tail.queue != "" && tail.queue != service.options.Queue {
		return SteeringReceipt{}, ErrConversationBusy
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO db3_go_ai_steering(request_id,submission_key,message,files,queue_name,max_attempts,constructor_state)
		VALUES(?,?,?,?,?,?,COALESCE(?,(SELECT constructor_state FROM db3_go_ai_queued_runs WHERE request_id=?)))
		ON DUPLICATE KEY UPDATE id=id`,
		requestID, key, prompt, encoded, service.options.Queue, service.options.MaxAttempts, constructor, requestID); err != nil {
		return SteeringReceipt{}, err
	}
	if err := tx.Commit(); err != nil {
		return SteeringReceipt{}, err
	}
	return SteeringReceipt{Accepted: true, RequestID: &requestID}, nil
}

// takeSteering saves newly read messages in the active run's checkpoint. A
// replacement worker restores them in message order before its next model call.
func (store *ConversationStore) takeSteering(ctx context.Context, turn conversationTurn, lease *queue.Lease, lifecycle QueuedRunScope) ([]Message, error) {
	transaction, err := store.jobs.Begin(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, err
	}
	tx := transaction.SQL()
	defer tx.Rollback()
	var sequence uint64
	if lease == nil {
		err = tx.QueryRowContext(ctx, `SELECT last_sequence FROM db3_go_ai_conversations WHERE id=? AND active_request=?
			AND lease_until>UTC_TIMESTAMP(6) FOR UPDATE`, turn.conversationID, turn.requestID).Scan(&sequence)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrConversationLeaseLost
		}
	} else {
		sequence, err = lockQueuedWriter(ctx, transaction, turn, *lease)
	}
	if err != nil {
		return nil, err
	}
	pending, err := pendingSteering(ctx, tx, turn.requestID)
	if err != nil || len(pending) == 0 {
		return nil, err
	}
	input := make([]Message, 0, len(pending))
	for _, item := range pending {
		input = append(input, item.input)
	}
	next, err := writeConversationMessages(ctx, tx, turn, sequence, input)
	if err != nil {
		return nil, err
	}
	for index, item := range pending {
		if _, err := tx.ExecContext(ctx, "UPDATE db3_go_ai_steering SET message_sequence=? WHERE id=?", sequence+uint64(index)+1, item.id); err != nil {
			return nil, err
		}
	}
	statement := "UPDATE db3_go_ai_conversations SET last_sequence=?,updated_at=UTC_TIMESTAMP(6) WHERE id=?"
	if lease == nil {
		statement += " AND lease_until>UTC_TIMESTAMP(6)"
	}
	update, err := tx.ExecContext(ctx, statement, next, turn.conversationID)
	if err != nil {
		return nil, err
	}
	if updated, err := update.RowsAffected(); err != nil || updated != 1 {
		return nil, errors.Join(ErrConversationLeaseLost, err)
	}
	if lease != nil {
		if err := transaction.CheckLease(ctx, *lease); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	store.notifyCommitted(ctx, turn.conversationID)
	if lifecycle.Observe != nil {
		taken := make([]TakenSteering, 0, len(pending))
		for _, item := range pending {
			taken = append(taken, TakenSteering{IdempotencyKey: item.key, Message: item.input.Text, Files: append([]string(nil), item.input.Files...)})
		}
		lifecycle.observe(ctx, AgentStreamEvent{"type": "steering.delivered", "messages": taken})
	}
	return input, nil
}

// steeringQueue reserves a conversation's existing queue while a direct turn holds unread input.
func steeringQueue(ctx context.Context, tx *sql.Tx, requestID string) (string, error) {
	var name string
	err := tx.QueryRowContext(ctx, `SELECT queue_name FROM db3_go_ai_steering
		WHERE request_id=? AND message_sequence IS NULL AND followup_id IS NULL ORDER BY id LIMIT 1`, requestID).Scan(&name)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return name, err
}

// promoteSteering converts unread input to ordinary follow-ups in the same
// transaction as the ending turn. The updates prevent loss and duplicate admission.
func promoteSteering(ctx context.Context, transaction *queue.Transaction, turn conversationTurn, sequence uint64) (uint64, error) {
	tx := transaction.SQL()
	pending, err := pendingSteering(ctx, tx, turn.requestID)
	if err != nil {
		return sequence, err
	}
	for _, item := range pending {
		receipt, next, err := enqueueTurn(ctx, transaction, lockedConversation{id: turn.conversationID, sequence: sequence}, item.input,
			QueuedAgentOptions{Queue: item.queue, MaxAttempts: item.maxAttempts}, item.constructor)
		if err != nil {
			return sequence, err
		}
		if _, err := tx.ExecContext(ctx, "UPDATE db3_go_ai_steering SET followup_id=? WHERE id=?", receipt.RequestID, item.id); err != nil {
			return sequence, err
		}
		sequence = next
	}
	return sequence, nil
}

// pendingSteering reads only the messages still owned by the named turn.
func pendingSteering(ctx context.Context, tx *sql.Tx, id string) ([]steeringMessage, error) {
	rows, err := tx.QueryContext(ctx, `SELECT id,submission_key,message,files,queue_name,max_attempts,constructor_state FROM db3_go_ai_steering
		WHERE request_id=? AND message_sequence IS NULL AND followup_id IS NULL ORDER BY id`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var pending []steeringMessage
	for rows.Next() {
		item := steeringMessage{input: Message{Role: "user"}}
		var files []byte
		if err := rows.Scan(&item.id, &item.key, &item.input.Text, &files, &item.queue, &item.maxAttempts, &item.constructor); err != nil {
			return nil, err
		}
		if len(files) > 0 && (json.Unmarshal(files, &item.input.Files) != nil || ValidateUserFiles(item.input.Files) != nil) {
			return nil, ErrUserFiles
		}
		pending = append(pending, item)
	}
	return pending, rows.Err()
}
