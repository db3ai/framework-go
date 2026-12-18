package ai

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/db3ai/framework-go/internal/testdb"
	"github.com/go-sql-driver/mysql"
)

type conversationProvider func(context.Context, Request) (Message, error)

// Complete invokes the isolated provider fixture through the normal agent loop.
func (provider conversationProvider) Complete(ctx context.Context, request Request) (Message, error) {
	return provider(ctx, request)
}

// TestConversationAttention verifies that duplicate approvals notify once, that
// delivery sees committed data, and that a foreign caller cannot replace it.
func TestConversationAttention(t *testing.T) {
	pool := testdb.Open(t, "ai_attention")
	store, err := NewConversationStore(pool)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if err := store.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	scope := ConversationScope{User: "owner", Scope: "note", Agent: "fixture"}
	agent := Agent{Model: "fixture", Provider: conversationProvider(func(context.Context, Request) (Message, error) {
		return Message{Text: "Answer"}, nil
	})}
	var observed []string
	store.SetAttentionHandler(func(ctx context.Context, event AttentionEvent) error {
		snapshot, err := store.Snapshot(ctx, scope, event.ConversationID, ConversationPage{View: ConversationStatus})
		if err != nil || snapshot.Attention == nil || snapshot.Attention.ID != event.Attention.ID {
			t.Errorf("delivery must observe committed attention: %+v, %v", snapshot.Attention, err)
		}
		observed = append(observed, event.Attention.ID)
		return errors.New("fixture delivery is unavailable")
	})
	result, err := store.Run(ctx, agent, scope, "", "Prepare the handoff")
	if err != nil {
		t.Fatal(err)
	}
	approval := ConversationAttention{
		AttentionSummary: AttentionSummary{ID: "approval-1", Kind: AttentionApproval, Urgency: AttentionUrgent},
		Recipients:       []string{"owner", "owner"},
	}
	if err := store.RequestAttention(ctx, scope, result.ConversationID, approval); err != nil {
		t.Fatal(err)
	}
	if err := store.RequestAttention(ctx, scope, result.ConversationID, approval); err != nil {
		t.Fatal(err)
	}
	stranger := scope
	stranger.User = "stranger"
	if err := store.RequestAttention(ctx, stranger, result.ConversationID, approval); !errors.Is(err, ErrConversationUnavailable) {
		t.Fatalf("foreign attention returned %v", err)
	}
	if !reflect.DeepEqual(observed, []string{result.RequestID + ":completed", approval.ID}) {
		t.Fatalf("post-commit deliveries = %v", observed)
	}
}

// TestDurableConversationFencing verifies actual SQL admission, durable tool
// history, takeover of an expired writer and rejection of its late response.
func TestDurableConversationFencing(t *testing.T) {
	dsn := os.Getenv("DB3_TEST_DSN")
	if dsn == "" {
		t.Skip("set DB3_TEST_DSN for the durable AI conversation test")
	}
	connection, err := mysql.ParseDSN(dsn)
	if err != nil || !strings.HasPrefix(connection.DBName, "db3_go_test_") {
		t.Fatal("a disposable db3_go_test_ database is required")
	}
	pool, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pool.Close() })
	store, err := NewConversationStore(pool)
	if err != nil {
		t.Fatal(err)
	}
	peer, err := NewConversationStore(pool)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	if err := store.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	scope := ConversationScope{User: "owner", Scope: "note", Agent: "fixture"}
	argument := json.RawMessage("{}")
	executions := 0
	initial := Agent{Model: "fixture", Tools: []Tool{{
		ToolDefinition: ToolDefinition{Name: "read_note", Parameters: json.RawMessage(`{"type":"object","properties":{}}`)},
		Call: func(context.Context, json.RawMessage) (any, error) {
			executions++
			return "saved note", nil
		},
	}}, Provider: conversationProvider(func(_ context.Context, request Request) (Message, error) {
		if request.Messages[len(request.Messages)-1].Role == "tool" {
			return Message{Text: "First answer"}, nil
		}
		return Message{Calls: []ToolCall{{ID: "read-1", Name: "read_note", Argument: argument}}}, nil
	})}
	first, err := store.Run(ctx, initial, scope, "", "Read the note")
	if err != nil || first.Text != "First answer" || executions != 1 {
		t.Fatalf("first tool turn = %+v, %v; executions %d", first, err, executions)
	}

	started := make(chan struct{})
	release := make(chan struct{})
	stale := Agent{Model: "stale-fixture", Provider: conversationProvider(func(ctx context.Context, _ Request) (Message, error) {
		close(started)
		select {
		case <-release:
			input := uint64(999)
			return Message{Text: "Stale answer", Usage: &TokenUsage{InputTokens: &input}}, nil
		case <-ctx.Done():
			return Message{}, ctx.Err()
		}
	})}
	result := make(chan error, 1)
	go func() {
		_, err := store.Run(ctx, stale, scope, first.ConversationID, "Interrupted question")
		result <- err
	}()
	select {
	case <-started:
	case err := <-result:
		t.Fatalf("writer did not reach the provider: %v", err)
	case <-ctx.Done():
		t.Fatal("writer did not start")
	}
	replacement := Agent{Model: "fixture", Provider: conversationProvider(func(_ context.Context, request Request) (Message, error) {
		for _, message := range request.Messages {
			if message.Role == "tool" && message.ToolCallID == "read-1" && message.Text == `"saved note"` {
				input := uint64(11)
				return Message{Text: "Replacement answer", Usage: &TokenUsage{InputTokens: &input}}, nil
			}
		}
		return Message{}, errors.New("earlier tool output was not restored")
	})}
	if _, err := peer.Run(ctx, replacement, scope, first.ConversationID, "Competing question"); !errors.Is(err, ErrConversationBusy) {
		t.Fatalf("competing writer = %v", err)
	}
	if _, err := pool.ExecContext(ctx, `UPDATE db3_go_ai_conversations SET lease_until=TIMESTAMPADD(SECOND,-1,UTC_TIMESTAMP(6))
		WHERE id=? AND active_request IS NOT NULL`, first.ConversationID); err != nil {
		t.Fatal(err)
	}
	next, err := peer.Run(ctx, replacement, scope, first.ConversationID, "Replacement question")
	if err != nil || next.Text != "Replacement answer" || next.RequestID == first.RequestID || executions != 1 {
		t.Fatalf("replacement turn = %+v, %v; tool executions %d", next, err, executions)
	}
	close(release)
	if err := <-result; !errors.Is(err, ErrConversationLeaseLost) {
		t.Fatalf("expired writer = %v", err)
	}
	state, err := peer.Context(ctx, scope, first.ConversationID)
	if err != nil || state == nil || state.Model != "fixture" || state.InputTokens == nil || *state.InputTokens != 11 {
		t.Fatalf("a late writer changed the replacement measurement: %+v (%v)", state, err)
	}
	history, err := peer.Messages(ctx, scope, first.ConversationID, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	var texts []string
	for index, row := range history {
		if row.Sequence != uint64(index+1) {
			t.Fatalf("unexpected sequence: %+v", row)
		}
		texts = append(texts, row.Message.Text)
	}
	expected := []string{"Read the note", "", `"saved note"`, "First answer", "Interrupted question", "Replacement question", "Replacement answer"}
	if !reflect.DeepEqual(texts, expected) {
		t.Fatalf("durable messages = %q, want %q", texts, expected)
	}
}
