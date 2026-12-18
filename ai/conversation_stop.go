package ai

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"

	"github.com/db3ai/framework-go/db"
)

// ErrConversationStopped is the cancellation cause for a stopped conversation turn.
var ErrConversationStopped = errors.New("conversation stopped")

type runningTurn struct{ cancel context.CancelCauseFunc }

// Stop cancels the authorized active turn and all queued follow-ups under the
// conversation lock. Saved history and completed receipts remain available.
func (store *ConversationStore) Stop(ctx context.Context, scope ConversationScope, id string) error {
	if err := scope.validate(); err != nil {
		return err
	}
	if !db.ValidID(id) {
		return ErrConversationUnavailable
	}
	transaction, err := store.jobs.Begin(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	tx := transaction.SQL()
	defer tx.Rollback()
	state, err := lockConversation(ctx, tx, scope, id)
	if err != nil {
		return err
	}
	head, err := queuedHead(ctx, tx, id, false)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE db3_go_ai_requests
		SET status='cancelled',finished_at=UTC_TIMESTAMP(6),attention_notice=NULL WHERE conversation_id=? AND status IN ('queued','running')`, id); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE db3_go_ai_conversations
		SET active_request=NULL,lease_until=NULL,updated_at=UTC_TIMESTAMP(6) WHERE id=?`, id); err != nil {
		return err
	}
	// A follow-up held behind a direct turn becomes ready to acknowledge cancellation.
	if head.jobID != "" {
		if err := transaction.Expedite(ctx, head.queue, head.jobID); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if state.active.Valid {
		store.cancelTurn(state.active.String)
		store.notifyStopped(ctx)
	}
	if head.jobID != "" {
		store.notifyQueue(ctx, head.queue)
	}
	store.notifyCommitted(ctx, id)
	return nil
}

// notifyStopped isolates transport failures from the committed cancellation.
func (store *ConversationStore) notifyStopped(ctx context.Context) {
	if signals := store.signals.Load(); signals != nil && signals.Stopped != nil {
		defer func() { _ = recover() }()
		signals.Stopped(context.WithoutCancel(ctx))
	}
}

// ReconcileStops cancels this store's active turns after checking their durable status.
// Call after a trusted wake-up or after reattaching to its transport. A delayed,
// duplicate or forged wake-up cannot cancel a turn that is still authorized to write.
func (store *ConversationStore) ReconcileStops(ctx context.Context) error {
	store.attemptMu.Lock()
	active := make([]string, 0, len(store.attempts))
	for requestID := range store.attempts {
		active = append(active, requestID)
	}
	store.attemptMu.Unlock()

	for batch := range slices.Chunk(active, 100) {
		if err := store.reconcileStopBatch(ctx, batch); err != nil {
			return err
		}
	}
	return nil
}

// reconcileStopBatch checks a bounded set of admitted request IDs without a writer lock.
func (store *ConversationStore) reconcileStopBatch(ctx context.Context, active []string) error {
	params := make([]any, len(active))
	for index, requestID := range active {
		params[index] = requestID
	}
	markers := strings.Repeat("?,", len(params)-1) + "?"
	rows, err := store.pool.QueryContext(ctx, `SELECT id FROM db3_go_ai_requests
		WHERE status='cancelled' AND id IN (`+markers+`)`, params...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var requestID string
		if err := rows.Scan(&requestID); err != nil {
			return err
		}
		store.cancelTurn(requestID)
	}
	return rows.Err()
}

// trackTurn registers cooperative cancellation before checking the saved writer.
// A stop racing registration is caught either by the notification or that check.
func (store *ConversationStore) trackTurn(ctx context.Context, requestID string) (context.Context, func()) {
	ctx, cancel := context.WithCancelCause(ctx)
	attempt := &runningTurn{cancel: cancel}
	store.attemptMu.Lock()
	active := store.attempts[requestID]
	if active == nil {
		active = make(map[*runningTurn]struct{})
		store.attempts[requestID] = active
	}
	active[attempt] = struct{}{}
	store.attemptMu.Unlock()
	return ctx, func() {
		store.attemptMu.Lock()
		delete(active, attempt)
		if len(active) == 0 {
			delete(store.attempts, requestID)
		}
		store.attemptMu.Unlock()
		cancel(nil)
	}
}

// cancelTurn signals every local attempt only after the durable stop commits.
func (store *ConversationStore) cancelTurn(requestID string) {
	store.attemptMu.Lock()
	defer store.attemptMu.Unlock()
	for attempt := range store.attempts[requestID] {
		attempt.cancel(ErrConversationStopped)
	}
}

// checkWriter closes the registration race before a provider can be invoked.
func (store *ConversationStore) checkWriter(ctx context.Context, turn conversationTurn) error {
	var active bool
	var status string
	err := store.pool.QueryRowContext(ctx, `SELECT COALESCE(c.active_request=r.id
		AND (c.lease_until IS NULL OR c.lease_until>UTC_TIMESTAMP(6)),FALSE),r.status
		FROM db3_go_ai_requests r JOIN db3_go_ai_conversations c ON c.id=r.conversation_id
		WHERE r.id=? AND c.id=?`, turn.requestID, turn.conversationID).Scan(&active, &status)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrConversationLeaseLost
	}
	if err != nil {
		return err
	}
	if status == "cancelled" {
		return ErrConversationStopped
	}
	if !active || status != "running" {
		return ErrConversationLeaseLost
	}
	return nil
}
