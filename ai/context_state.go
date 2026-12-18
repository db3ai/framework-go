package ai

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/queue"
)

// ContextStatus describes the latest model turn's context measurement.
type ContextStatus string

const (
	ContextMeasured   ContextStatus = "measured"
	ContextCompacting ContextStatus = "compacting"
	ContextCompacted  ContextStatus = "compacted"
)

// ContextState is safe to show to a conversation's authorized viewers.
// InputTokens measures one completed call. Compactions counts completed model calls that compacted.
type ContextState struct {
	Model        string        `json:"model"`
	WindowTokens *uint32       `json:"windowTokens"`
	InputTokens  *uint64       `json:"inputTokens"`
	Status       ContextStatus `json:"status"`
	Compactions  uint64        `json:"compactions"`
}

// Context returns the latest supported context observation for an authorized conversation.
// A nil result means the conversation has yet to record a model response or compaction.
func (store *ConversationStore) Context(ctx context.Context, scope ConversationScope, id string) (*ContextState, error) {
	if err := scope.validate(); err != nil {
		return nil, err
	}
	if !db.ValidID(id) {
		return nil, ErrConversationUnavailable
	}
	var saved []byte
	err := store.pool.QueryRowContext(ctx, `SELECT context_state FROM db3_go_ai_conversations
		WHERE id=? AND user_id=? AND scope_id=? AND agent=?`, id, scope.User, scope.Scope, scope.Agent).Scan(&saved)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrConversationUnavailable
	}
	if err != nil {
		return nil, err
	}
	return decodeContextState(saved)
}

// decodeContextState reads typed display fields from the nullable conversation record.
func decodeContextState(data []byte) (*ContextState, error) {
	if len(data) == 0 {
		return nil, nil
	}
	var state ContextState
	if err := json.Unmarshal(data, &state); err != nil {
		return nil, errors.New("saved AI context measurement is invalid")
	}
	return &state, nil
}

// saveContextState increments the cumulative count and verifies the originating writer before committing.
func (store *ConversationStore) saveContextState(ctx context.Context, turn conversationTurn, lease *queue.Lease, state ContextState) (ContextState, error) {
	// Lock the owned conversation and its delivery through the read, count increment and write.
	delivery, err := store.jobs.Begin(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return ContextState{}, err
	}
	tx := delivery.SQL()
	defer tx.Rollback()
	var data []byte
	err = tx.QueryRowContext(ctx, `SELECT context_state FROM db3_go_ai_conversations
		WHERE id=? AND active_request=? AND (lease_until IS NULL OR lease_until>UTC_TIMESTAMP(6))
		FOR UPDATE`, turn.conversationID, turn.requestID).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return ContextState{}, ErrConversationLeaseLost
	}
	if err != nil {
		return ContextState{}, err
	}
	prior, err := decodeContextState(data)
	if err != nil {
		return ContextState{}, err
	}
	if prior != nil {
		state.Compactions = prior.Compactions
	}
	if state.Status == ContextCompacted {
		state.Compactions++
	}
	data, err = json.Marshal(state)
	if err != nil {
		return ContextState{}, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE db3_go_ai_conversations SET context_state=? WHERE id=?`, data, turn.conversationID); err != nil {
		return ContextState{}, err
	}
	if lease != nil {
		if err = delivery.CheckLease(ctx, *lease); err != nil {
			return ContextState{}, err
		}
	}
	return state, tx.Commit()
}

// reportContext projects a committed update to the trusted streaming observer when one is present.
func (provider recordedProvider) reportContext(ctx context.Context, model string, status ContextStatus, input *uint64) error {
	state := ContextState{Model: model, Status: status, InputTokens: tokenValue(input)}
	if provider.windowTokens != 0 {
		window := provider.windowTokens
		state.WindowTokens = &window
	}
	state, err := provider.store.saveContextState(ctx, provider.turn, provider.lease, state)
	if err != nil {
		return err
	}
	if provider.stream != nil {
		return provider.stream.send(AgentStreamEvent{"type": "context.changed", "context": state})
	}
	return nil
}
