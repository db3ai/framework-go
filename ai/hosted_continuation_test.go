package ai

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

// TestHostedContinuationBindsRestoredToolBatches checks wire restoration, priority changes and credential revocation.
func TestHostedContinuationBindsRestoredToolBatches(t *testing.T) {
	const model = "saved-model"
	openai, err := NewChatProvider("https://original.example.test/v1", "fixture-original", nil)
	if err != nil {
		t.Fatal(err)
	}
	backup, err := NewChatProvider("https://backup.example.test/v1", "fixture-backup", nil)
	if err != nil {
		t.Fatal(err)
	}
	account, _ := compactionTarget(openai, model)
	action := json.RawMessage(`{"type":"search","query":"saved evidence"}`)
	raw := json.RawMessage(`{"type":"web_search_call","id":"ws_saved","status":"completed","action":{"type":"search","query":"saved evidence"}}`)
	saved, err := encodeConversationMessage(Message{
		Role: "assistant", Calls: []ToolCall{{ID: "call_saved", Name: "read", Argument: json.RawMessage("{}")}},
		HostedSearches: []HostedSearchCall{{ID: "ws_saved", Status: "completed", Action: action}},
		hostedContinuation: &hostedContinuation{
			Provider: "openai", Account: account, Model: model, Responses: []json.RawMessage{raw},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	var stored storedConversationMessage
	if err := json.Unmarshal(saved, &stored); err != nil {
		t.Fatal(err)
	}
	message, err := stored.queuedMessage()
	if err != nil {
		t.Fatal(err)
	}
	var public Message
	if err := json.Unmarshal(saved, &public); err != nil {
		t.Fatal(err)
	}
	view, err := json.Marshal(public)
	if err != nil || strings.Contains(string(view), account) || len(public.responses) != 0 {
		t.Fatalf("public message exposed a native continuation: %s, %v", view, err)
	}
	if len(message.responses) != 1 || string(message.responses[0]) != string(raw) ||
		!(Request{Messages: []Message{message}}).needsResponses() {
		t.Fatal("the replacement worker lost the exact Responses item")
	}
	chain, err := NewProviderChain([]ProviderRoute{
		{Name: "openrouter", Model: "preferred-backup", Connection: backup},
		{Name: "openai", Model: model, Connection: openai},
	}, openai)
	if err != nil {
		t.Fatal(err)
	}
	replacement := &providerRun{chain: chain}
	if err := pinHostedCheckpoint(replacement, model, message.hostedContinuation); err != nil ||
		replacement.selected == nil || replacement.selected.Name != "openai" {
		t.Fatalf("the receipt did not pin the original account: %+v, %v", replacement.selected, err)
	}
	rotated := *openai
	rotated.key = "fixture-revoked"
	if err := pinHostedCheckpoint(&rotated, model, message.hostedContinuation); !errors.Is(err, ErrHostedContinuationUnavailable) {
		t.Fatalf("credential rotation should invalidate the receipt: %v", err)
	}
	if err := pinHostedCheckpoint(&providerRun{chain: chain}, "new-model", message.hostedContinuation); !errors.Is(err, ErrHostedContinuationUnavailable) {
		t.Fatalf("the continuation should not run under another model: %v", err)
	}
}
