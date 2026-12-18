package ai

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/db3ai/framework-go/queue"
)

// AttentionKind names the reason a saved conversation needs its reader.
type AttentionKind string

const (
	AttentionCompleted AttentionKind = "completed"
	AttentionFailed    AttentionKind = "failed"
	AttentionBlocked   AttentionKind = "blocked"
	AttentionApproval  AttentionKind = "approval"
	AttentionInput     AttentionKind = "input"
)

// AttentionUrgency selects the ordinary or expedited notification hold.
type AttentionUrgency string

const (
	AttentionNormal AttentionUrgency = "normal"
	AttentionUrgent AttentionUrgency = "urgent"
)

// AttentionSummary is the public projection sent to an authorized conversation reader.
type AttentionSummary struct {
	ID      string           `json:"id"`
	Kind    AttentionKind    `json:"kind"`
	Urgency AttentionUrgency `json:"urgency"`
	Note    *string          `json:"note"`
}

// ConversationAttention retains one occurrence for delivery by the host.
type ConversationAttention struct {
	AttentionSummary
	CreatedAt  time.Time `json:"createdAt"`
	Recipients []string  `json:"recipients"`
}

// AttentionEvent carries a committed occurrence and its saved conversation scope.
type AttentionEvent struct {
	ConversationID string
	Scope          ConversationScope
	Title, Icon    string
	Attention      ConversationAttention
}

// AttentionHandler delivers an occurrence to recipients the application authorizes.
// Returning an error leaves the committed conversation and turn intact.
type AttentionHandler func(context.Context, AttentionEvent) error

// SetAttentionHandler enables post-commit delivery and the durable notify_user tool.
// A nil handler keeps saving attention for authorized readers.
func (store *ConversationStore) SetAttentionHandler(handler AttentionHandler) {
	if handler == nil {
		store.attentionHandler.Store(nil)
		return
	}
	store.attentionHandler.Store(&handler)
}

// RequestAttention records a trusted application occurrence such as an approval.
// The caller authorizes the conversation and the named recipients before using it.
func (store *ConversationStore) RequestAttention(ctx context.Context, scope ConversationScope, id string, input ConversationAttention) error {
	if id == "" {
		return ErrConversationUnavailable
	}
	if err := scope.validate(); err != nil {
		return err
	}
	if input.Urgency == "" {
		input.Urgency = AttentionNormal
	}
	if input.ID == "" || !boundedAttentionString(input.ID, 160) || !validAttentionKind(input.Kind) ||
		!validAttentionUrgency(input.Urgency) || len(input.Recipients) > 100 ||
		input.Note != nil && !boundedAttentionString(*input.Note, 500) {
		return errors.New("invalid AI attention occurrence")
	}
	recipients := make([]string, 0, len(input.Recipients))
	for _, recipient := range input.Recipients {
		if recipient == "" || !utf8.ValidString(recipient) || len(recipient) > 255 {
			return errors.New("invalid AI attention recipient")
		}
		if !slices.Contains(recipients, recipient) {
			recipients = append(recipients, recipient)
		}
	}
	input.Recipients = recipients
	input.CreatedAt = time.Now().UTC()
	// Lock the conversation so a duplicate producer cannot dispatch an occurrence
	// again or replace the saved state between checking the key and writing it.
	tx, err := store.pool.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := lockConversation(ctx, tx, scope, id); err != nil {
		return err
	}
	var current []byte
	var title, icon sql.NullString
	if err := tx.QueryRowContext(ctx, `SELECT c.attention,`+conversationTitle+`,c.icon FROM db3_go_ai_conversations c WHERE c.id=?`, id).
		Scan(&current, &title, &icon); err != nil {
		return err
	}
	event, err := updateAttention(ctx, tx, current, AttentionEvent{
		ConversationID: id, Scope: scope, Title: title.String, Icon: icon.String, Attention: input,
	})
	if err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	store.publishAttention(ctx, event)
	if event != nil {
		store.notifyCommitted(ctx, id)
	}
	return nil
}

// updateAttention saves the occurrence under the conversation lock held by the caller.
func updateAttention(ctx context.Context, tx *sql.Tx, current []byte, event AttentionEvent) (*AttentionEvent, error) {
	var previous AttentionSummary
	if len(current) != 0 {
		if err := json.Unmarshal(current, &previous); err != nil {
			return nil, errors.New("saved AI attention is invalid")
		}
	}
	if previous.ID == event.Attention.ID {
		return nil, nil
	}
	data, err := json.Marshal(event.Attention)
	if err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, "UPDATE db3_go_ai_conversations SET attention=? WHERE id=?", data, event.ConversationID); err != nil {
		return nil, err
	}
	return &event, nil
}

// publishAttention isolates optional delivery from the committed turn and bounds its connection time.
func (store *ConversationStore) publishAttention(ctx context.Context, event *AttentionEvent) {
	handler := store.attentionHandler.Load()
	if event == nil || handler == nil || len(event.Attention.Recipients) == 0 {
		return
	}
	delivery, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	defer func() {
		if recover() != nil {
			slog.Warn("AI attention delivery callback failed", "conversationId", event.ConversationID)
		}
	}()
	if err := (*handler)(delivery, *event); err != nil {
		slog.Warn("Could not deliver AI attention", "conversationId", event.ConversationID)
	}
}

// validAttentionKind checks the shared conversation attention vocabulary.
func validAttentionKind(kind AttentionKind) bool {
	switch kind {
	case AttentionCompleted, AttentionFailed, AttentionBlocked, AttentionApproval, AttentionInput:
		return true
	}
	return false
}

// validAttentionUrgency checks the shared notification urgency vocabulary.
func validAttentionUrgency(urgency AttentionUrgency) bool {
	return urgency == AttentionNormal || urgency == AttentionUrgent
}

// boundedAttentionString measures the same UTF-16 length used by the TypeScript tool.
func boundedAttentionString(value string, limit int) bool {
	return utf8.ValidString(value) && len(utf16.Encode([]rune(value))) <= limit
}

const notifyUserName = "notify_user"
const notifyUserInstructions = "If the user needs to answer or decide something, call notify_user just before finishing. Use urgent only when waiting would cause harm or cost. A normal completed turn already gets a quiet notice."

// runNotice stores a validated tool result until the current turn settles.
type runNotice struct {
	Note       string           `json:"note"`
	NeedsInput *bool            `json:"needs_input"`
	Urgency    AttentionUrgency `json:"urgency"`
}

// withAttentionTool attaches the tool for the admitted and fenced turn only.
func (store *ConversationStore) withAttentionTool(agent Agent, turn conversationTurn, lease *queue.Lease) (Agent, error) {
	if store.attentionHandler.Load() == nil {
		return agent, nil
	}
	if slices.ContainsFunc(agent.Tools, func(tool Tool) bool { return tool.Name == notifyUserName }) {
		return agent, errors.New("AI conversation attention requires the reserved notify_user tool")
	}
	agent.Tools = append(slices.Clone(agent.Tools), Tool{
		Title: "Notify the user",
		ToolDefinition: ToolDefinition{
			Name:        notifyUserName,
			Description: "Choose the one-sentence notice for the user when this turn ends.",
			Parameters:  json.RawMessage(`{"type":"object","properties":{"note":{"type":"string","minLength":1,"maxLength":300},"needs_input":{"type":"boolean"},"urgency":{"type":"string","enum":["normal","urgent"]}},"required":["note","needs_input","urgency"],"additionalProperties":false}`),
		},
		// Attaches the validated notice to the running root. Replaying the same tool
		// after a lost acknowledgement is an idempotent replacement of that notice.
		Call: func(ctx context.Context, args json.RawMessage) (any, error) {
			var notice runNotice
			if err := json.Unmarshal(args, &notice); err != nil || notice.Note == "" ||
				!boundedAttentionString(notice.Note, 300) || notice.NeedsInput == nil || !validAttentionUrgency(notice.Urgency) {
				return nil, errors.New("invalid notify_user arguments")
			}
			if err := store.saveRunNotice(ctx, turn, lease, notice); err != nil {
				return nil, err
			}
			return map[string]bool{"saved": true}, nil
		},
	})
	tool := &agent.Tools[len(agent.Tools)-1]
	call := tool.Call
	// A saved notice has no provider-side effect. A replacement can save it again.
	tool.Recover = func(ctx context.Context, saved ToolCall) (any, error) {
		return call(ctx, saved.Argument)
	}
	agent.Instructions += "\n\n" + notifyUserInstructions
	return agent, nil
}

// saveRunNotice checks the conversation writer and any queued lease before accepting a model notice.
func (store *ConversationStore) saveRunNotice(ctx context.Context, turn conversationTurn, lease *queue.Lease, notice runNotice) error {
	data, err := json.Marshal(notice)
	if err != nil {
		return err
	}
	// Keep a stopped or replaced writer from writing a notice for its abandoned turn.
	transaction, err := store.jobs.Begin(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	tx := transaction.SQL()
	defer tx.Rollback()
	if lease == nil {
		_, err = lockDirectWriter(ctx, tx, turn)
	} else {
		_, err = lockQueuedWriter(ctx, transaction, turn, *lease)
	}
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "UPDATE db3_go_ai_requests SET attention_notice=? WHERE id=? AND conversation_id=?", data, turn.requestID, turn.conversationID); err != nil {
		return err
	}
	return tx.Commit()
}

// recordRunAttention converts the current turn's saved notice in its terminal transaction.
func recordRunAttention(ctx context.Context, tx *sql.Tx, turn conversationTurn, status string) (*AttentionEvent, error) {
	kind := AttentionKind(status)
	if kind != AttentionCompleted && kind != AttentionFailed && kind != AttentionBlocked {
		return nil, nil
	}
	var scope ConversationScope
	var title, icon sql.NullString
	var current, raw []byte
	err := tx.QueryRowContext(ctx, `SELECT c.user_id,c.scope_id,c.agent,c.attention,r.attention_notice,`+conversationTitle+`,c.icon
		FROM db3_go_ai_conversations c JOIN db3_go_ai_requests r ON r.id=c.active_request
		WHERE c.id=? AND r.id=?`, turn.conversationID, turn.requestID).
		Scan(&scope.User, &scope.Scope, &scope.Agent, &current, &raw, &title, &icon)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	event := ConversationAttention{
		AttentionSummary: AttentionSummary{Kind: kind, Urgency: AttentionNormal},
		CreatedAt:        time.Now().UTC(), Recipients: []string{},
	}
	if scope.User != "" {
		event.Recipients = append(event.Recipients, scope.User)
	}
	if len(raw) != 0 {
		var notice runNotice
		if err := json.Unmarshal(raw, &notice); err != nil || notice.NeedsInput == nil || !validAttentionUrgency(notice.Urgency) {
			return nil, errors.New("saved AI attention notice is invalid")
		}
		if *notice.NeedsInput && kind == AttentionCompleted {
			event.Kind = AttentionInput
		}
		event.Urgency = notice.Urgency
		event.Note = &notice.Note
	}
	event.ID = turn.requestID + ":" + string(event.Kind)
	if _, err := tx.ExecContext(ctx, "UPDATE db3_go_ai_requests SET attention_notice=NULL WHERE id=?", turn.requestID); err != nil {
		return nil, err
	}
	return updateAttention(ctx, tx, current, AttentionEvent{
		ConversationID: turn.conversationID, Scope: scope, Title: title.String, Icon: icon.String, Attention: event,
	})
}
