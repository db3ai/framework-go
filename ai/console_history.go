package ai

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"
	"unicode/utf8"

	"github.com/db3ai/framework-go/db"
)

type consoleConversation struct {
	ID        string   `json:"id"`
	Title     *string  `json:"title"`
	User      *string  `json:"user"`
	Messages  uint64   `json:"messages"`
	CostUSD   *float64 `json:"costUSD"`
	CreatedAt string   `json:"createdAt"`
	UpdatedAt string   `json:"updatedAt"`
}

type consoleMessage struct {
	ID        string  `json:"id"`
	Role      string  `json:"role"`
	Content   *string `json:"content"`
	ToolName  *string `json:"toolName"`
	ToolState *string `json:"toolState"`
	Model     *string `json:"model"`
	CreatedAt string  `json:"createdAt"`
}

type consoleLastRun struct {
	AIRequestID  string   `json:"aiRequestId"`
	Model        string   `json:"model"`
	Instructions *string  `json:"instructions"`
	Tools        []string `json:"tools"`
	CreatedAt    string   `json:"createdAt"`
}

// ConsoleHistory reports the app's saved agent activity to a trusted local process operator.
// Application HTTP routes use the owner-scoped conversation methods instead.
func (store *ConversationStore) ConsoleHistory(ctx context.Context, operation, subject string, limit int) (map[string]any, error) {
	if len(subject) == 0 || len(subject) > 255 || !utf8.ValidString(subject) {
		return nil, errors.New("agent history requires a valid name or conversation ID")
	}
	switch operation {
	case "conversations":
		result, err := store.consoleConversations(ctx, subject, max(1, min(100, limit)))
		return map[string]any{"conversations": result}, err
	case "messages":
		result, err := store.consoleMessages(ctx, subject)
		return map[string]any{"messages": result}, err
	case "last-run":
		result, err := store.consoleLastRun(ctx, subject)
		return map[string]any{"lastRun": result}, err
	default:
		return nil, errors.New("select conversations, messages or last-run")
	}
}

// consoleConversations returns recently active conversations and their recorded costs.
func (store *ConversationStore) consoleConversations(ctx context.Context, agent string, limit int) ([]consoleConversation, error) {
	rows, err := store.pool.QueryContext(ctx, `SELECT c.id,NULLIF(c.user_id,''),
		DATE_FORMAT(c.created_at,'%Y-%m-%dT%H:%i:%s.%fZ'),DATE_FORMAT(c.updated_at,'%Y-%m-%dT%H:%i:%s.%fZ'),
		(SELECT COUNT(*) FROM db3_go_ai_messages m WHERE m.conversation_id=c.id),
		(SELECT SUM(COALESCE(p.known_cost_usd,p.cost_usd)) FROM db3_go_ai_provider_attempts p JOIN db3_go_ai_requests r ON r.id=p.request_id WHERE r.conversation_id=c.id),
		(SELECT LEFT(JSON_UNQUOTE(JSON_EXTRACT(m.item,'$.Text')),72) FROM db3_go_ai_messages m WHERE m.conversation_id=c.id ORDER BY m.sequence_number LIMIT 1)
		FROM db3_go_ai_conversations c WHERE c.agent=? ORDER BY c.updated_at DESC,c.id DESC LIMIT ?`, agent, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []consoleConversation{}
	for rows.Next() {
		var entry consoleConversation
		if err := rows.Scan(&entry.ID, &entry.User, &entry.CreatedAt, &entry.UpdatedAt, &entry.Messages, &entry.CostUSD, &entry.Title); err != nil {
			return nil, err
		}
		result = append(result, entry)
	}
	return result, rows.Err()
}

// consoleMessages projects text and tool calls from actual saved messages in sequence order.
func (store *ConversationStore) consoleMessages(ctx context.Context, id string) ([]consoleMessage, error) {
	result := []consoleMessage{}
	if !db.ValidID(id) {
		return result, nil
	}
	rows, err := store.pool.QueryContext(ctx, `SELECT m.sequence_number,m.request_id,m.item,
		DATE_FORMAT(r.created_at,'%Y-%m-%dT%H:%i:%s.%fZ'),DATE_FORMAT(r.finished_at,'%Y-%m-%dT%H:%i:%s.%fZ')
		FROM db3_go_ai_messages m LEFT JOIN db3_go_ai_requests r ON r.id=m.request_id
		WHERE m.conversation_id=? ORDER BY m.sequence_number LIMIT 500`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	tools := make(map[string]ToolCall)
	for rows.Next() {
		var sequence uint64
		var request string
		var data []byte
		var created, finished sql.NullString
		if err := rows.Scan(&sequence, &request, &data, &created, &finished); err != nil {
			return nil, err
		}
		var message Message
		if err := json.Unmarshal(data, &message); err != nil {
			return nil, errors.New("saved AI message is invalid")
		}
		key := id + ":" + strconv.FormatUint(sequence, 10)
		if len(message.Calls) != 0 {
			for index, call := range message.Calls {
				tools[request+":"+call.ID] = call
				content, state := string(call.Argument), "calling"
				result = append(result, consoleMessage{ID: key + ":" + strconv.Itoa(index), Role: "tool", Content: &content, ToolName: &call.Name, ToolState: &state, CreatedAt: created.String})
			}
			continue
		}
		entry := consoleMessage{ID: key, Role: message.Role, Content: &message.Text, CreatedAt: created.String}
		if message.Role == "tool" {
			state := "success"
			entry.ToolState = &state
			if call, found := tools[request+":"+message.ToolCallID]; found {
				entry.ToolName = &call.Name
				if call.ApplyPatch {
					receipt := savedPatchResult(message.Text)
					entry.Content = &receipt.Output
					if receipt.Status == "failed" {
						state = "error"
					}
				}
			}
		}
		if message.Role == "assistant" && finished.Valid {
			entry.CreatedAt = finished.String
		}
		result = append(result, entry)
	}
	return result, rows.Err()
}

// consoleLastRun reads the effective instructions and tools from the provider attempt ledger.
func (store *ConversationStore) consoleLastRun(ctx context.Context, agent string) (*consoleLastRun, error) {
	var entry consoleLastRun
	var tools []byte
	err := store.pool.QueryRowContext(ctx, `SELECT p.id,p.model,p.instructions,p.tool_names,DATE_FORMAT(p.started_at,'%Y-%m-%dT%H:%i:%s.%fZ')
		FROM db3_go_ai_provider_attempts p JOIN db3_go_ai_requests r ON r.id=p.request_id
		JOIN db3_go_ai_conversations c ON c.id=r.conversation_id WHERE c.agent=? ORDER BY p.started_at DESC,p.id DESC LIMIT 1`, agent).
		Scan(&entry.AIRequestID, &entry.Model, &entry.Instructions, &tools, &entry.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	entry.Tools = []string{}
	if len(tools) != 0 && json.Unmarshal(tools, &entry.Tools) != nil {
		return nil, errors.New("saved AI tool names are invalid")
	}
	return &entry, nil
}

// consolePrompt copies bounded metadata without logging the caller's messages or tool arguments again.
func consolePrompt(request Request) (*string, []byte) {
	var instructions *string
	if len(request.Messages) > 0 && request.Messages[0].Role == "system" && len(request.Messages[0].Text) <= conversationMessageBytes {
		instructions = &request.Messages[0].Text
	}
	names := make([]string, 0, len(request.Tools))
	for _, tool := range request.Tools {
		if len(tool.Name) > conversationMessageBytes {
			return instructions, nil
		}
		names = append(names, tool.Name)
	}
	tools, _ := json.Marshal(names)
	if len(tools) > conversationMessageBytes {
		return instructions, nil
	}
	return instructions, tools
}
