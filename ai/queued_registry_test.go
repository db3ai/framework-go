package ai

import (
	"context"
	"errors"
	"testing"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/internal/testdb"
)

type registeredNoteFixture struct {
	owner    string
	style    string
	note     *db.Record
	provider Provider
}

// ConstructorState saves a nested record reference and the caller's chosen style.
func (fixture *registeredNoteFixture) ConstructorState() (any, error) {
	return map[string]any{"owner": fixture.owner, "style": fixture.style, "note": fixture.note}, nil
}

// Resolve applies the saved policy to the current row only after matching the admission.
func (fixture *registeredNoteFixture) Resolve(_ context.Context, binding QueuedAgentBinding) (Agent, error) {
	if fixture.note == nil || fixture.owner != binding.Scope.User || fixture.note.Key() != binding.Scope.Scope {
		return Agent{}, ErrQueuedAgentState
	}
	title, _ := fixture.note.Value("title")
	return Agent{Model: "fixture", Provider: fixture.provider, Instructions: fixture.style + " " + title.(string)}, nil
}

// TestRegisteredQueuedAgent uses a replacement worker, a real database and a scripted provider.
func TestRegisteredQueuedAgent(t *testing.T) {
	ctx := t.Context()
	pool := testdb.Open(t, "queued_constructor")
	_, err := pool.ExecContext(ctx, "CREATE TABLE fixture_agent_notes (id CHAR(26) PRIMARY KEY,title VARCHAR(80) NOT NULL)")
	mustQueueState(t, err)
	model, err := db.DefineModel(db.ModelOptions{Table: "fixture_agent_notes", Primary: "id", Fields: []db.Field{
		db.ULID("id", "", true),
		db.Text("title", db.TextOptions{Required: true, Max: 80}),
	}})
	mustQueueState(t, err)
	const name = "fixture.agent"
	calls := 0
	provider := conversationProvider(func(_ context.Context, request Request) (Message, error) {
		calls++
		if len(request.Messages) == 0 || request.Messages[0].Role != "system" || request.Messages[0].Text != "brief Current record" {
			return Message{}, errors.New("agent constructor did not restore the saved style and current row")
		}
		return Message{Text: "Restored answer"}, nil
	})
	// Each process independently installs the type, its factory and the model.
	open := func() *QueuedAgents {
		t.Helper()
		registry := new(QueuedAgentRegistry)
		mustQueueState(t, RegisterQueuedAgent(registry, name, func(state any) (*registeredNoteFixture, error) {
			object, _ := state.(map[string]any)
			owner, _ := object["owner"].(string)
			style, _ := object["style"].(string)
			note, _ := object["note"].(*db.Record)
			if owner == "" || style == "" || note == nil {
				return nil, ErrQueuedAgentState
			}
			return &registeredNoteFixture{owner: owner, style: style, note: note, provider: provider}, nil
		}))
		mustQueueState(t, registry.RegisterModel("fixture.note", model))
		store, err := NewConversationStore(pool)
		mustQueueState(t, err)
		queue, err := NewQueuedAgents(store, QueuedAgentOptions{Registry: registry}, map[string]ResolveQueuedAgent{
			name: func(context.Context, ConversationScope) (Agent, error) {
				return Agent{Model: "fixture", Provider: conversationProvider(func(context.Context, Request) (Message, error) {
					return Message{Text: "Legacy answer"}, nil
				})}, nil
			},
		})
		mustQueueState(t, err)
		return queue
	}
	producer := open()
	mustQueueState(t, producer.Migrate(ctx))
	record, err := model.New(pool)
	mustQueueState(t, err)
	mustQueueState(t, record.Set("title", "Earlier record"))
	instance := &registeredNoteFixture{owner: "fixture-owner", style: "brief", note: record}
	scope := ConversationScope{User: instance.owner, Scope: "01ARZ3NDEKTSV4RRFFQ69G5FAV", Agent: name}
	if _, err := producer.SubmitRegistered(ctx, scope, "", "Read this note", "before-save", nil, instance); !errors.Is(err, ErrQueuedAgentState) {
		t.Fatalf("unsaved reference was not rejected before admission: %v", err)
	}
	var admitted int
	mustQueueState(t, pool.QueryRowContext(ctx, "SELECT COUNT(*) FROM db3_go_ai_requests").Scan(&admitted))
	if admitted != 0 {
		t.Fatal("invalid constructor state admitted a request")
	}
	mustQueueState(t, record.Set("id", scope.Scope))
	mustQueueState(t, record.Save(ctx))
	accepted, err := producer.SubmitRegistered(ctx, scope, "", "Read this note", "same-input", nil, instance)
	mustQueueState(t, err)
	instance.style = "detailed"
	if _, err := producer.SubmitRegistered(ctx, scope, "", "Read this note", "same-input", nil, instance); !errors.Is(err, ErrSubmissionConflict) {
		t.Fatalf("changed constructor state should conflict: %v", err)
	}
	instance.style = "brief"
	mustQueueState(t, record.Set("title", "Current record"))
	mustQueueState(t, record.Save(ctx))
	worker := open()
	runOne(t, worker, true)
	requireQueuedResult(t, worker, scope, accepted, "completed", "Restored answer")

	legacy, err := producer.Submit(ctx, scope, "", "Use the old job", "legacy-key")
	mustQueueState(t, err)
	retried, err := producer.SubmitRegistered(ctx, scope, "", "Use the old job", "legacy-key", nil, instance)
	mustQueueState(t, err)
	if retried != legacy {
		t.Fatal("a legacy retry must keep its original admission")
	}
	runOne(t, worker, true)
	requireQueuedResult(t, worker, scope, legacy, "completed", "Legacy answer")

	instance.owner = "different-owner"
	mismatch, err := producer.SubmitRegistered(ctx, scope, "", "Wrong scope", "", nil, instance)
	mustQueueState(t, err)
	runOne(t, worker, true)
	requireQueuedResult(t, worker, scope, mismatch, "failed", "")
	if calls != 1 {
		t.Fatalf("expected one authorized provider call, got %d", calls)
	}
}

// mustQueueState reports a failed constructor-state fixture operation.
func mustQueueState(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
