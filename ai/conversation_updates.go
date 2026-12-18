package ai

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/db3ai/framework-go/db"
)

// ConversationUpdate is a best-effort frame for an authorized conversation viewer.
type ConversationUpdate struct {
	ConversationID string           `json:"conversationId"`
	View           ConversationView `json:"view"`
	AIRequestID    string           `json:"aiRequestId"`
	Attempt        uint64           `json:"attempt"`
	ItemID         *string          `json:"itemId"`
	Event          AgentStreamEvent `json:"event"`
}

// ConversationObserver accepts frames quickly without making app delivery part of an AI turn.
// Implementations own buffering, socket authorization and transport shutdown.
type ConversationObserver func(ConversationUpdate)

// Observe installs an optional observer for this store and its local worker.
func (store *ConversationStore) Observe(observer ConversationObserver) {
	if observer == nil {
		store.observer.Store(nil)
		return
	}
	store.observer.Store(&observer)
}

// OwnedScope returns the saved scope of a conversation for the exact trusted actor and agent.
// Applications recheck access to that scope before each socket delivery.
func (store *ConversationStore) OwnedScope(ctx context.Context, id, user, agent string) (string, error) {
	if !db.ValidID(id) || user == "" || agent == "" {
		return "", ErrConversationUnavailable
	}
	var scope string
	err := store.pool.QueryRowContext(ctx, `SELECT scope_id FROM db3_go_ai_conversations
		WHERE id=? AND user_id=? AND agent=?`, id, user, agent).Scan(&scope)
	if errors.Is(err, sql.ErrNoRows) {
		err = ErrConversationUnavailable
	}
	return scope, err
}

// notifyCommitted requests a saved-state read after admission, a new attempt or settlement.
// Failure to observe the current turn leaves the just-committed write intact.
func (store *ConversationStore) notifyCommitted(ctx context.Context, id string) {
	observer := store.observer.Load()
	if observer == nil {
		return
	}
	read, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	update := ConversationUpdate{ConversationID: id, View: ConversationTranscript, Event: AgentStreamEvent{"type": "history.changed"}}
	if err := store.pool.QueryRowContext(read, `SELECT r.id,GREATEST(r.run_attempt,IF(r.status='running',1,0))
		FROM db3_go_ai_conversations c JOIN db3_go_ai_requests r ON r.id=`+selectedConversationRun+`
		WHERE c.id=?`, id).Scan(&update.AIRequestID, &update.Attempt); err != nil {
		return
	}
	deliverConversationUpdate(*observer, update)
}

// observeStream taps only display-safe events and keeps console delivery independent.
func (store *ConversationStore) observeStream(stream *agentStream, turn conversationTurn, attempt uint64) *agentStream {
	observer := store.observer.Load()
	if observer == nil {
		return stream
	}
	if stream == nil {
		stream = &agentStream{}
	}
	stream.observe = func(itemID string, event AgentStreamEvent) {
		update := ConversationUpdate{ConversationID: turn.conversationID, View: ConversationTranscript,
			AIRequestID: turn.requestID, Attempt: attempt, Event: event}
		switch event["type"] {
		case "text.delta":
			delta, _ := event["delta"].(string)
			if itemID == "" || delta == "" {
				return
			}
			if len(delta) > 16<<10 {
				update.Event = AgentStreamEvent{"type": "history.changed"}
			} else {
				update.ItemID = &itemID
			}
		case "context.changed":
		default:
			return
		}
		deliverConversationUpdate(*observer, update)
	}
	return stream
}

// deliverConversationUpdate isolates an application observer panic from execution and persistence.
func deliverConversationUpdate(observer ConversationObserver, update ConversationUpdate) {
	defer func() { _ = recover() }()
	observer(update)
}
