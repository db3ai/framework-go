package ai

import (
	"context"
	"errors"
	"testing"

	"github.com/db3ai/framework-go/db"
)

type pastTextProvider struct{}

// CompleteText simulates the external model while all admission and history use real storage.
func (pastTextProvider) CompleteText(context.Context, TextInput, *TextSchema) (Message, error) {
	return Message{Text: "Saved answer."}, nil
}

// TestAgentFamilyAdmission rejects another saved project before writing its prompt or dispatching a provider.
func TestAgentFamilyAdmission(t *testing.T) {
	ctx := t.Context()
	store, err := NewConversationStore(queuedTestDatabase(t))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	scopeID, err := db.NewID()
	if err != nil {
		t.Fatal(err)
	}
	shop, blog := "shop", "blog"
	allowed := ConversationScope{User: "author", Scope: scopeID, Agent: "Planning", Metadata: &ConversationMetadata{"project": &shop}}
	wrong := allowed
	wrong.Metadata = &ConversationMetadata{"project": &blog}
	calls := 0
	agent := Agent{Model: "fixture", Provider: conversationProvider(func(context.Context, Request) (Message, error) {
		calls++
		return Message{Text: "Saved answer"}, nil
	})}
	first, err := store.Run(ctx, agent, allowed, "", "Plan the project")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Run(ctx, agent, wrong, first.ConversationID, "Different project"); !errors.Is(err, ErrConversationUnavailable) || calls != 1 {
		t.Fatalf("different direct family accepted or dispatched: %v, %d", err, calls)
	}
	worker, err := NewQueuedAgents(store, QueuedAgentOptions{Queue: "family-admission"}, map[string]ResolveQueuedAgent{
		"Planning": func(context.Context, ConversationScope) (Agent, error) { return agent, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := worker.Submit(ctx, wrong, first.ConversationID, "Different queued project", scopeID); !errors.Is(err, ErrConversationUnavailable) {
		t.Fatalf("different queued family accepted: %v", err)
	}
	if _, err := worker.Submit(ctx, allowed, first.ConversationID, "Same queued project", scopeID); err != nil {
		t.Fatal(err)
	}
}

// TestPastConversationFamily verifies exact shared-family selection before an arbitrary reader sees text.
func TestPastConversationFamily(t *testing.T) {
	ctx := t.Context()
	store, err := NewConversationStore(queuedTestDatabase(t))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	service, err := NewTextService(store, pastTextProvider{}, "fixture")
	if err != nil {
		t.Fatal(err)
	}
	scope, err := db.NewID()
	if err != nil {
		t.Fatal(err)
	}
	// write creates a real tracked transcript with the requested family identity.
	write := func(agent, user string, metadata map[string]any) string {
		t.Helper()
		result, err := service.GenerateTextWithResponse(ctx, TextInput{Instructions: "Private system prompt.", Input: "Saved question."}, TextOptions{
			GenerationOptions: GenerationOptions{User: user, Scope: scope}, Agent: agent, Title: "Shared work", Metadata: metadata,
		})
		if err != nil || result.ConversationID == nil {
			t.Fatalf("save tracked conversation: %v", err)
		}
		return *result.ConversationID
	}
	shop := "shop"
	first := write("Planning", "", map[string]any{"project": shop})
	second := write("Review", "", map[string]any{"project": shop, "region": nil})
	wrong := write("Planning", "", map[string]any{"project": shop, "region": "west"})
	write("Review", "someone", map[string]any{"project": shop})
	family := ConversationFamily{Scope: scope, Agents: []string{"Planning", "Review"}, Metadata: map[string]*string{"project": &shop, "region": nil}}
	reader := ConversationReader{UserID: "member", ScopeID: &scope}
	// allow grants a non-owner one approved shared conversation within the given scope.
	allow := func(_ context.Context, actor ConversationReader, item PastConversation) (bool, error) {
		return actor.UserID == "member" && item.User == nil && item.ID != second, nil
	}
	trusted, err := store.FindPastConversations(ctx, family, PastConversationPage{})
	if err != nil || len(trusted) != 2 {
		t.Fatalf("shared family: %+v, %v", trusted, err)
	}
	allowed, err := store.ListPastConversations(ctx, reader, family, PastConversationPage{}, allow)
	if err != nil || len(allowed) != 1 || allowed[0].ID != first {
		t.Fatalf("authorized family: %+v, %v", allowed, err)
	}
	if list, err := store.ListPastConversations(ctx, reader, family, PastConversationPage{}, nil); err != nil || len(list) != 0 {
		t.Fatalf("unconfigured policy exposed history: %+v, %v", list, err)
	}
	other := "other-scope"
	if list, err := store.ListPastConversations(ctx, ConversationReader{UserID: reader.UserID, ScopeID: &other}, family, PastConversationPage{}, allow); err != nil || len(list) != 0 {
		t.Fatalf("different scope exposed history: %+v, %v", list, err)
	}
	for _, id := range []string{wrong, second} {
		if _, err := store.ReadPastConversation(ctx, reader, family, id, PastTranscriptPage{}, allow); !errors.Is(err, ErrConversationUnavailable) {
			t.Fatalf("disallowed transcript returned %v", err)
		}
	}
	page, err := store.ReadPastConversation(ctx, reader, family, first, PastTranscriptPage{Limit: 1}, allow)
	if err != nil || page.Older == nil || len(page.Messages) != 1 || page.Messages[0].Content != "Saved answer." {
		t.Fatalf("newest authorized text: %+v, %v", page, err)
	}
	page, err = store.ReadPastConversation(ctx, reader, family, first, PastTranscriptPage{Before: page.Older, Limit: 1}, allow)
	if err != nil || page.Older != nil || len(page.Messages) != 1 || page.Messages[0].Content != "Saved question." {
		t.Fatalf("oldest authorized text: %+v, %v", page, err)
	}
}
