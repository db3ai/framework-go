package ai

import "context"

// conversationTitle shares the list's saved title or first-message fallback with notifications.
const conversationTitle = `COALESCE(c.title,(SELECT LEFT(JSON_UNQUOTE(JSON_EXTRACT(m.item,'$.Text')),72)
	 FROM db3_go_ai_messages m WHERE m.conversation_id=c.id AND COALESCE(JSON_UNQUOTE(JSON_EXTRACT(m.item,'$.Role')),'') <> 'system'
	 ORDER BY m.sequence_number LIMIT 1))`

// ConversationListItem identifies an owned conversation without exposing its provider state.
type ConversationListItem struct {
	ID        string  `json:"id"`
	Title     *string `json:"title"`
	UpdatedAt string  `json:"updatedAt"`
}

// List returns a bounded list of the trusted owner's conversations for one scope and agent.
func (store *ConversationStore) List(ctx context.Context, scope ConversationScope, limit int) ([]ConversationListItem, error) {
	if err := scope.validate(); err != nil {
		return nil, err
	}
	if limit == 0 {
		limit = 20
	}
	rows, err := store.pool.QueryContext(ctx, `SELECT c.id,DATE_FORMAT(c.updated_at,'%Y-%m-%dT%H:%i:%s.%fZ'),`+conversationTitle+`
		FROM db3_go_ai_conversations c WHERE c.user_id=? AND c.scope_id=? AND c.agent=?
		ORDER BY c.updated_at DESC,c.id DESC LIMIT ?`, scope.User, scope.Scope, scope.Agent, max(1, min(50, limit)))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []ConversationListItem{}
	for rows.Next() {
		var item ConversationListItem
		if err := rows.Scan(&item.ID, &item.UpdatedAt, &item.Title); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}
