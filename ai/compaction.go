package ai

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
)

const maxCompactionItemBytes = 192 << 10

// modelCheckpoint holds the provider-private input prefix and everything produced after it.
// A saved prefix never replaces, edits or becomes part of the public transcript.
type modelCheckpoint struct {
	Account string          `json:"account"`
	Model   string          `json:"model"`
	Item    json.RawMessage `json:"item"`
	Tail    []modelMessage  `json:"tail"`
}

// modelMessage preserves provider IDs and encrypted reasoning outside the public message representation.
type modelMessage struct {
	Message
	Responses []json.RawMessage `json:"responses,omitempty"`
}

// appendTail restores exact provider output only after the saved account and model match.
func (checkpoint *modelCheckpoint) appendTail(messages []Message) []Message {
	for _, entry := range checkpoint.Tail {
		message := entry.Message
		message.responses = entry.Responses
		messages = append(messages, message)
	}
	return messages
}

type promptHistory struct {
	messages []Message
	context  *modelCheckpoint
	later    []Message
}

// compactionTarget resolves the selected OpenAI account and its effective model for opaque context.
func compactionTarget(provider Provider, model string) (string, string) {
	switch provider := provider.(type) {
	case *ChatProvider:
		digest := sha256.Sum256([]byte(provider.baseURL + "\n" + provider.key))
		return hex.EncodeToString(digest[:]), model
	case recordedProvider:
		return compactionTarget(provider.Provider, model)
	case streamProvider:
		return compactionTarget(provider.Provider, model)
	case *providerRun:
		if provider.selected != nil {
			if provider.selected.Name == "openai" {
				return compactionTarget(provider.selected.Connection, provider.selected.Model)
			}
			return "", model
		}
		routes := provider.chain.selectRoutes(nil, model, true, true)
		if len(routes) != 0 {
			return compactionTarget(routes[0].Connection, routes[0].Model)
		}
		return "", model
	default:
		return "", ""
	}
}

// validCompaction checks the bounded wire envelope without interpreting its encrypted content.
func validCompaction(item json.RawMessage) bool {
	if len(item) == 0 || len(item) > maxCompactionItemBytes {
		return false
	}
	var fields struct {
		Type    string
		Content string `json:"encrypted_content"`
	}
	return json.Unmarshal(item, &fields) == nil && fields.Type == "compaction" && fields.Content != ""
}

// readModelCheckpoint returns the latest successful checkpoint before this invocation.
func readModelCheckpoint(ctx context.Context, tx *sql.Tx, id string, before uint64) (*modelCheckpoint, uint64, error) {
	var through uint64
	var data []byte
	err := tx.QueryRowContext(ctx, `SELECT through_turn,input FROM db3_go_ai_model_context
		WHERE conversation_id=? AND through_turn<?`, id, before).Scan(&through, &data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, 0, nil
	}
	if err != nil {
		return nil, 0, err
	}
	var checkpoint modelCheckpoint
	if len(data) > conversationHistoryBytes || json.Unmarshal(data, &checkpoint) != nil ||
		checkpoint.Account == "" || checkpoint.Model == "" || !validCompaction(checkpoint.Item) {
		return nil, 0, errors.New("saved AI compaction checkpoint is invalid")
	}
	return &checkpoint, through, nil
}

// saveModelCheckpoint publishes a finished turn's private context while its caller holds the writer fence.
// The watermark uses admission order, since a pending question can predate the current answer in the transcript.
func saveModelCheckpoint(ctx context.Context, tx *sql.Tx, turn conversationTurn, data []byte) error {
	if len(data) == 0 {
		return nil
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO db3_go_ai_model_context (conversation_id,through_turn,input)
		SELECT conversation_id,input_sequence,? FROM db3_go_ai_requests WHERE id=? AND conversation_id=?
		ON DUPLICATE KEY UPDATE through_turn=VALUES(through_turn),input=VALUES(input)`,
		data, turn.requestID, turn.conversationID)
	return err
}

// compactedState encodes only durable model items within the existing conversation history budget.
func compactedState(checkpoint *modelCheckpoint, tail []Message, final Message) ([]byte, error) {
	if checkpoint == nil {
		return nil, nil
	}
	saved := *checkpoint
	saved.Tail = make([]modelMessage, 0, len(tail)+1)
	for _, item := range tail {
		if len(item.Parts) != 0 {
			text := make([]string, 0, len(item.Parts))
			for _, part := range item.Parts {
				if part.Image != nil {
					text = append(text, "(Private image from an earlier request.)")
				} else {
					text = append(text, part.Text)
				}
			}
			item.Text = strings.Join(text, "\n")
			item.Parts = nil
		}
		saved.Tail = append(saved.Tail, modelMessage{Message: item, Responses: item.responses})
	}
	final.Role = "assistant"
	saved.Tail = append(saved.Tail, modelMessage{Message: final, Responses: final.responses})
	data, err := json.Marshal(saved)
	if err != nil {
		return nil, errors.New("AI compaction checkpoint could not be encoded")
	}
	if len(data) > conversationHistoryBytes {
		return nil, nil
	}
	return data, nil
}
