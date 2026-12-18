package ai

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/db3ai/framework-go/db"
)

// ErrConversationPage identifies an invalid conversation or transcript cursor.
var ErrConversationPage = errors.New("invalid conversation history page")

// ConversationFamily matches the exact scope, owner, agent names and optional metadata.
type ConversationFamily struct {
	Scope string
	// User is empty for conversations shared by the application within Scope.
	User     string
	Agents   []string
	Metadata map[string]*string
}

// ConversationReader is the authenticated actor and optional narrower scope restriction.
type ConversationReader struct {
	UserID  string
	ScopeID *string
}

// ConversationReadPolicy grants the conversation view of one row in a trusted family.
type ConversationReadPolicy func(context.Context, ConversationReader, PastConversation) (bool, error)

// PastConversation is the display record for family discovery without provider state.
type PastConversation struct {
	ID        string         `json:"id"`
	Title     *string        `json:"title"`
	Summary   *string        `json:"summary"`
	Icon      *string        `json:"icon"`
	User      *string        `json:"user"`
	Agent     string         `json:"agent"`
	Metadata  map[string]any `json:"metadata"`
	Status    *string        `json:"status"`
	CreatedAt string         `json:"createdAt"`
	UpdatedAt string         `json:"updatedAt"`
	Cursor    string         `json:"cursor"`
}

// PastConversationPage selects literal search terms and a newest-first page of saved records.
type PastConversationPage struct {
	Search  string
	Before  string
	Exclude string
	Limit   int
}

// PastTranscriptPage selects a page of user and assistant text by exclusive sequence.
type PastTranscriptPage struct {
	Before *uint64
	Limit  int
}

// PastTranscriptMessage projects one visible text item without prompts, attachments or tool data.
type PastTranscriptMessage struct {
	Role    string  `json:"role"`
	Content string  `json:"content"`
	At      *string `json:"at"`
}

// PastTranscript contains one oldest-first page and the cursor to the next older page.
type PastTranscript struct {
	ID       string                  `json:"id"`
	Title    *string                 `json:"title"`
	Messages []PastTranscriptMessage `json:"messages"`
	Older    *uint64                 `json:"older"`
}

// FindPastConversations lists a family for trusted application and agent code.
func (store *ConversationStore) FindPastConversations(ctx context.Context, family ConversationFamily, page PastConversationPage) ([]PastConversation, error) {
	return store.findPastConversations(ctx, family, page, "")
}

// ListPastConversations applies the application's conversation-view policy to every candidate.
func (store *ConversationStore) ListPastConversations(ctx context.Context, reader ConversationReader, family ConversationFamily, page PastConversationPage, authorize ConversationReadPolicy) ([]PastConversation, error) {
	if !reader.eligible(family, authorize) {
		return []PastConversation{}, nil
	}
	items, err := store.FindPastConversations(ctx, family, page)
	if err != nil {
		return nil, err
	}
	allowed := items[:0]
	for _, item := range items {
		visible, err := authorize(ctx, reader, item)
		if err != nil {
			return nil, err
		}
		if visible {
			allowed = append(allowed, item)
		}
	}
	return allowed, nil
}

// eligible rejects requests with no authenticated reader, matching scope or access policy.
func (reader ConversationReader) eligible(family ConversationFamily, authorize ConversationReadPolicy) bool {
	return reader.UserID != "" && authorize != nil && (reader.ScopeID == nil || *reader.ScopeID == family.Scope)
}

// findPastConversations binds every family predicate before applying the bounded metadata scan.
func (store *ConversationStore) findPastConversations(ctx context.Context, family ConversationFamily, page PastConversationPage, id string) ([]PastConversation, error) {
	updated, after, err := pastCursor(page.Before)
	if err != nil {
		return nil, err
	}
	items := []PastConversation{}
	if len(family.Agents) == 0 {
		return items, nil
	}
	limit := pastPageLimit(page.Limit, 20, 50)
	var query strings.Builder
	query.WriteString(`SELECT c.id,c.title,c.summary,c.icon,NULLIF(c.user_id,''),c.agent,c.metadata,
		IF(r.status='queued' AND r.run_attempt>0,'waiting',r.status),c.created_at,c.updated_at
		FROM db3_go_ai_conversations c LEFT JOIN db3_go_ai_requests r ON r.id=` + selectedConversationRun + ` AND r.direct_operation IS NULL
		WHERE c.scope_id=? AND c.user_id=? AND c.agent IN (`)
	query.WriteString(strings.Repeat("?,", len(family.Agents)-1) + "?)")
	args := []any{family.Scope, family.User}
	for _, agent := range family.Agents {
		args = append(args, agent)
	}
	if id != "" {
		query.WriteString(" AND c.id=?")
		args = append(args, id)
	}
	if page.Exclude != "" {
		query.WriteString(" AND c.id<>?")
		args = append(args, page.Exclude)
	}
	if after != "" {
		query.WriteString(" AND (c.updated_at<? OR (c.updated_at=? AND c.id<?))")
		args = append(args, updated, updated, after)
	}
	words := strings.Fields(strings.ToLower(page.Search))
	literal := strings.NewReplacer("=", "==", "%", "=%", "_", "=_")
	for _, word := range words[:min(8, len(words))] {
		pattern := "%" + literal.Replace(word) + "%"
		query.WriteString(` AND (LOWER(COALESCE(c.title,'')) LIKE ? ESCAPE '=' OR LOWER(COALESCE(c.summary,'')) LIKE ? ESCAPE '=')`)
		args = append(args, pattern, pattern)
	}
	scanLimit := limit
	if len(family.Metadata) != 0 && id == "" {
		scanLimit = 500
	}
	query.WriteString(" ORDER BY c.updated_at DESC,c.id DESC LIMIT ?")
	rows, err := store.pool.QueryContext(ctx, query.String(), append(args, scanLimit)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for len(items) < limit && rows.Next() {
		var item PastConversation
		var metadata []byte
		var created, updated time.Time
		if err := rows.Scan(&item.ID, &item.Title, &item.Summary, &item.Icon, &item.User,
			&item.Agent, &metadata, &item.Status, &created, &updated); err != nil {
			return nil, err
		}
		if len(metadata) > 0 && json.Unmarshal(metadata, &item.Metadata) != nil {
			return nil, errors.New("invalid saved conversation metadata")
		}
		if !pastMetadataMatches(item.Metadata, family.Metadata) {
			continue
		}
		if item.Metadata == nil {
			item.Metadata = map[string]any{}
		}
		item.CreatedAt, item.UpdatedAt = created.UTC().Format(time.RFC3339Nano), updated.UTC().Format(time.RFC3339Nano)
		item.Cursor = item.UpdatedAt + "|" + item.ID
		items = append(items, item)
	}
	return items, rows.Err()
}

// pastCursor preserves the database timestamp and id tie-breaker without rounding.
func pastCursor(cursor string) (time.Time, string, error) {
	if cursor == "" {
		return time.Time{}, "", nil
	}
	stamp, id, found := strings.Cut(cursor, "|")
	updated, err := time.Parse(time.RFC3339Nano, stamp)
	if !found || err != nil || !db.ValidID(id) || updated.Year() < 1000 || updated.Year() > 9999 {
		return time.Time{}, "", ErrConversationPage
	}
	return updated.UTC(), id, nil
}

// pastPageLimit applies the common default and inclusive page size bounds.
func pastPageLimit(requested, fallback, maximum int) int {
	if requested == 0 {
		return fallback
	}
	return min(maximum, max(1, requested))
}

// pastMetadataMatches treats an absent key as null and requires exact string equality otherwise.
func pastMetadataMatches(saved map[string]any, expected map[string]*string) bool {
	for key, wanted := range expected {
		if wanted == nil {
			if saved[key] != nil {
				return false
			}
		} else if actual, ok := saved[key].(string); !ok || actual != *wanted {
			return false
		}
	}
	return true
}

// ReadPastConversation verifies the same family and policy before selecting displayable messages.
func (store *ConversationStore) ReadPastConversation(ctx context.Context, reader ConversationReader, family ConversationFamily, id string, page PastTranscriptPage, authorize ConversationReadPolicy) (PastTranscript, error) {
	if !reader.eligible(family, authorize) || !db.ValidID(id) {
		return PastTranscript{}, ErrConversationUnavailable
	}
	items, err := store.findPastConversations(ctx, family, PastConversationPage{Limit: 1}, id)
	if err != nil {
		return PastTranscript{}, err
	}
	if len(items) == 0 {
		return PastTranscript{}, ErrConversationUnavailable
	}
	allowed, err := authorize(ctx, reader, items[0])
	if err != nil {
		return PastTranscript{}, err
	}
	if !allowed {
		return PastTranscript{}, ErrConversationUnavailable
	}
	return store.pastTranscript(ctx, items[0], family, page)
}

// pastTranscript pages display roles before removing blank text, as in the TypeScript transcript.
func (store *ConversationStore) pastTranscript(ctx context.Context, conversation PastConversation, family ConversationFamily, page PastTranscriptPage) (PastTranscript, error) {
	before := uint64(1 << 53)
	if page.Before != nil {
		if *page.Before >= before {
			return PastTranscript{}, ErrConversationPage
		}
		before = *page.Before
	}
	limit := pastPageLimit(page.Limit, 30, 60)
	rows, err := store.pool.QueryContext(ctx, `SELECT m.sequence_number,JSON_UNQUOTE(JSON_EXTRACT(m.item,'$.Role')),
		JSON_UNQUOTE(JSON_EXTRACT(m.item,'$.Text')),r.created_at
		FROM db3_go_ai_messages m JOIN db3_go_ai_conversations c ON c.id=m.conversation_id
		LEFT JOIN db3_go_ai_requests r ON r.id=m.request_id
		WHERE c.id=? AND c.scope_id=? AND c.user_id=? AND c.agent=? AND m.sequence_number<?
		AND JSON_UNQUOTE(JSON_EXTRACT(m.item,'$.Role')) IN ('user','assistant')
		AND (COALESCE(JSON_TYPE(JSON_EXTRACT(m.item,'$.Calls')),'NULL')='NULL' OR JSON_LENGTH(JSON_EXTRACT(m.item,'$.Calls'))=0)
		AND COALESCE(JSON_UNQUOTE(JSON_EXTRACT(m.item,'$.ToolCallID')),'')=''
		ORDER BY m.sequence_number DESC LIMIT ?`, conversation.ID, family.Scope, family.User, conversation.Agent, before, limit+1)
	if err != nil {
		return PastTranscript{}, err
	}
	defer rows.Close()
	result := PastTranscript{ID: conversation.ID, Title: conversation.Title, Messages: []PastTranscriptMessage{}}
	var oldest uint64
	for count := 0; rows.Next(); count++ {
		var sequence uint64
		var item PastTranscriptMessage
		var content sql.NullString
		var created sql.NullTime
		if err := rows.Scan(&sequence, &item.Role, &content, &created); err != nil {
			return PastTranscript{}, err
		}
		if count == limit {
			result.Older = &oldest
			break
		}
		oldest = sequence
		if strings.TrimSpace(content.String) != "" {
			item.Content = content.String
			if created.Valid {
				stamp := created.Time.UTC().Format(time.RFC3339Nano)
				item.At = &stamp
			}
			result.Messages = append(result.Messages, item)
		}
	}
	slices.Reverse(result.Messages)
	return result, rows.Err()
}
