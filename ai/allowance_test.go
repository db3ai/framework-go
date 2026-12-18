package ai

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

// TestApplicationAllowanceStopsBeforeProviderBudget checks attribution and pre-dispatch ordering
// on an auxiliary operation that would otherwise proceed to an app-owned hold.
func TestApplicationAllowanceStopsBeforeProviderBudget(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("provider called after the application refused admission")
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()
	provider, err := NewChatProvider(server.URL+"/v1", "synthetic-allowance-key", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	charge := UsageCharge{Bucket: "ai", Credits: 1, IdempotencyKey: "caller-operation"}
	ctx := WithProviderBudgetAttribution(t.Context(), ProviderBudgetAttribution{
		Operation: embeddingOperation, User: "owner", Scope: "note", RequestID: "provider-attempt", RootRequestID: "logical-request",
	})
	ctx = withAllowanceDetails(ctx, allowanceDetails{requestID: "logical-request", usage: &charge, metadata: map[string]any{"task": "fixture"}})
	checks := 0
	provider = provider.WithProviderBudget(func(context.Context, ProviderBudgetInput) (*ProviderBudgetReservation, error) {
		t.Error("provider hold prepared after the application refused admission")
		return nil, nil
	}).WithAllowance(func(_ context.Context, input AllowanceCheckInput) error {
		checks++
		if input.Provider != "openai" || input.Endpoint != "embeddings" || input.Operation != embeddingOperation ||
			input.Model != "test-embedding" || input.User != "owner" || input.Scope != "note" || input.RequestID != "logical-request" ||
			input.EstimatedTokens == 0 || input.Usage == nil || *input.Usage != charge || input.Metadata["task"] != "fixture" {
			t.Errorf("unexpected allowance input: %+v", input)
		}
		return errors.Join(ErrAllowanceExceeded, errors.New("private diagnostic"))
	})
	_, err = provider.Embed(ctx, EmbeddingInput{Model: "test-embedding", Text: "saved note source"})
	if checks != 1 || !errors.Is(err, ErrAllowanceExceeded) || err.Error() != ErrAllowanceExceeded.Error() ||
		providerFailoverable(err) || runFailureCode(err) != AllowanceExceededCode {
		t.Fatalf("expected one safe terminal allowance refusal, got %d checks and %v", checks, err)
	}
}
