package ai

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/db3ai/framework-go/db"
)

// ConversationView selects the safe transcript or lifecycle-only projection.
type ConversationView string

const (
	ConversationTranscript ConversationView = "conversation"
	ConversationStatus     ConversationView = "status"
)

// selectedConversationRun selects the active writer, the queue head or the most recently settled run.
const selectedConversationRun = `COALESCE(c.active_request,
	(SELECT q.id FROM db3_go_ai_requests q WHERE q.conversation_id=c.id AND q.status='queued'
	 ORDER BY q.input_sequence,q.id LIMIT 1),
	(SELECT latest.id FROM db3_go_ai_requests latest WHERE latest.conversation_id=c.id
	 ORDER BY COALESCE(latest.finished_at,latest.created_at) DESC,latest.id DESC LIMIT 1))`

// ConversationPage selects a bounded page in database sequence order.
type ConversationPage struct {
	View   ConversationView
	Before *uint64
	Limit  int
}

// ConversationSnapshot is the durable baseline used by an authorized viewer on every attach.
type ConversationSnapshot struct {
	ConversationID string                `json:"conversationId"`
	View           ConversationView      `json:"view"`
	Timeline       []ConversationMessage `json:"timeline"`
	Run            *ConversationRun      `json:"run"`
	Activity       *ConversationActivity `json:"activity"`
	Context        *ContextState         `json:"context"`
	Older          *uint64               `json:"older"`
	Queued         uint64                `json:"queued"`
	Attention      *AttentionSummary     `json:"attention"`
}

// ConversationMessage is a saved user or assistant message, independent of provider input.
type ConversationMessage struct {
	Kind      string `json:"kind"`
	ID        string `json:"id"`
	Role      string `json:"role"`
	Content   string `json:"content"`
	Citations []any  `json:"citations"`
	CreatedAt string `json:"createdAt"`
}

// ConversationRun is the display-safe lifecycle of the selected durable turn.
type ConversationRun struct {
	AIRequestID string      `json:"aiRequestId"`
	Status      string      `json:"status"`
	Attempt     uint64      `json:"attempt"`
	StartedAt   *time.Time  `json:"startedAt"`
	CompletedAt *time.Time  `json:"completedAt"`
	Error       *RunFailure `json:"error"`
}

// ConversationActivity describes current execution without including provider diagnostics.
type ConversationActivity struct {
	Code  string `json:"code"`
	Label string `json:"label"`
}

// Snapshot reads a consistent owner-scoped turn and page in one SQL statement.
// The active writer wins, then the earliest waiting turn, then the last settled turn.
func (store *ConversationStore) Snapshot(ctx context.Context, scope ConversationScope, id string, page ConversationPage) (ConversationSnapshot, error) {
	if err := scope.validate(); err != nil {
		return ConversationSnapshot{}, err
	}
	if !db.ValidID(id) {
		return ConversationSnapshot{}, ErrConversationUnavailable
	}
	if page.View != ConversationTranscript && page.View != ConversationStatus || page.Limit < 0 ||
		page.Before != nil && *page.Before > (1<<53)-1 {
		return ConversationSnapshot{}, errors.New("invalid AI conversation history page")
	}
	limit := page.Limit
	if limit == 0 {
		limit = 40
	}
	limit = min(limit, 100)
	before := uint64(1 << 53)
	if page.Before != nil {
		before = *page.Before
	}
	rows, err := store.pool.QueryContext(ctx, `SELECT c.context_state, c.attention, r.id, r.status, r.run_attempt, r.started_at,
		r.finished_at, r.error_code,
		(SELECT COUNT(*) FROM db3_go_ai_requests pending
		 WHERE pending.conversation_id=c.id AND pending.status='queued' AND pending.id<>r.id),
		m.sequence_number, m.item, mr.created_at
		FROM db3_go_ai_conversations c
		LEFT JOIN db3_go_ai_requests r ON r.id=`+selectedConversationRun+`
		LEFT JOIN db3_go_ai_messages m ON m.conversation_id=c.id AND m.sequence_number<? AND ?
		LEFT JOIN db3_go_ai_requests mr ON mr.id=m.request_id
		WHERE c.id=? AND c.user_id=? AND c.scope_id=? AND c.agent=?
		ORDER BY m.sequence_number DESC LIMIT ?`, before, page.View == ConversationTranscript, id, scope.User, scope.Scope, scope.Agent, limit+1)
	if err != nil {
		return ConversationSnapshot{}, err
	}
	defer rows.Close()
	snapshot := ConversationSnapshot{ConversationID: id, View: page.View, Timeline: []ConversationMessage{}}
	var found bool
	var oldest uint64
	remaining := conversationHistoryBytes
	for count := 0; rows.Next(); count++ {
		var state, attention, item []byte
		var requestID, status, code sql.NullString
		var attempt, sequence sql.NullInt64
		var created, started, finished sql.NullTime
		if err := rows.Scan(&state, &attention, &requestID, &status, &attempt, &started, &finished, &code, &snapshot.Queued, &sequence, &item, &created); err != nil {
			return ConversationSnapshot{}, err
		}
		if !found {
			found = true
			snapshot.Context, err = decodeContextState(state)
			if err != nil {
				return ConversationSnapshot{}, err
			}
			if len(attention) != 0 {
				if err := json.Unmarshal(attention, &snapshot.Attention); err != nil {
					return ConversationSnapshot{}, errors.New("saved AI attention is invalid")
				}
			}
			if requestID.Valid {
				snapshot.Run = projectConversationRun(requestID.String, status.String, uint64(attempt.Int64), started, finished, code.String)
				snapshot.Activity = conversationActivity(snapshot.Run.Status)
			}
		}
		if !sequence.Valid {
			break
		}
		if count == limit || (count > 0 && len(item) > remaining) {
			snapshot.Older = &oldest
			break
		}
		oldest = uint64(sequence.Int64)
		remaining -= len(item)
		var message Message
		if err := json.Unmarshal(item, &message); err != nil {
			return ConversationSnapshot{}, fmt.Errorf("stored AI message is invalid: %w", err)
		}
		if message.Role == "user" || (message.Role == "assistant" && len(message.Calls) == 0) {
			itemID := message.DisplayID
			if itemID == "" {
				itemID = fmt.Sprintf("%s:%d", id, oldest)
			}
			snapshot.Timeline = append(snapshot.Timeline, ConversationMessage{
				Kind: "message", ID: itemID, Role: message.Role,
				Content: message.Text, Citations: displayCitations(itemID, message.Citations, message.FileCitations), CreatedAt: created.Time.UTC().Format(time.RFC3339Nano),
			})
		}
	}
	if err := rows.Err(); err != nil {
		return ConversationSnapshot{}, err
	}
	if !found {
		return ConversationSnapshot{}, ErrConversationUnavailable
	}
	slices.Reverse(snapshot.Timeline)
	return snapshot, nil
}

// projectConversationRun keeps database error details out of the owner projection.
func projectConversationRun(id, status string, attempt uint64, started, finished sql.NullTime, code string) *ConversationRun {
	if status == "queued" && attempt > 0 {
		status = "waiting"
	}
	if status == "running" && attempt == 0 {
		attempt = 1 // Pre-upgrade rows did not retain the attempt.
	}
	run := &ConversationRun{AIRequestID: id, Status: status, Attempt: attempt}
	if started.Valid {
		value := started.Time.UTC()
		run.StartedAt = &value
	}
	if finished.Valid {
		value := finished.Time.UTC()
		run.CompletedAt = &value
	}
	if status == "failed" {
		if code == "" {
			code = "agent_run_failed"
		}
		message := "The agent could not complete this run."
		if code == ProviderInactivityCode {
			message = ProviderInactivityMessage
		}
		run.Error = &RunFailure{Code: code, Message: message}
	}
	return run
}

// conversationActivity supplies a label for the persisted lifecycle state.
func conversationActivity(status string) *ConversationActivity {
	switch status {
	case "queued":
		return &ConversationActivity{Code: "queued", Label: "Queued"}
	case "running":
		return &ConversationActivity{Code: "thinking", Label: "Thinking…"}
	case "waiting":
		return &ConversationActivity{Code: "waiting", Label: "Waiting to retry"}
	case "completed":
		return &ConversationActivity{Code: "completed", Label: "Completed"}
	case "failed":
		return &ConversationActivity{Code: "failed", Label: "Failed"}
	case "cancelled":
		return &ConversationActivity{Code: "cancelled", Label: "Stopped"}
	}
	return nil
}
