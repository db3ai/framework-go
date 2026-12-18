package ai

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"
)

// budgetCase describes one portable transport and application outcome from the shared fixture.
type budgetCase struct {
	Name                 string
	Kind                 string
	Endpoint             string
	Operation            string
	Request              map[string]any
	Replace              map[string]any
	Status               int
	JSON                 map[string]any
	Raw                  string
	Stream               []map[string]any
	Deny                 bool
	CancelBeforeDispatch bool
	ExpiredDeadline      bool
	CancelActiveStream   bool
	TransportFailure     bool
	SettlementFails      bool
	Accepted             bool
	ExpectedText         string
	Outcome              *ProviderBudgetResult
}

// TestSharedProviderBudget uses the TypeScript contract suite's cases against a real Go HTTP adapter.
func TestSharedProviderBudget(t *testing.T) {
	directory := os.Getenv("DB3_CONTRACTS_DIR")
	if directory == "" {
		t.Skip("set DB3_CONTRACTS_DIR to run the shared provider budget fixture")
	}
	raw, err := os.ReadFile(filepath.Join(directory, "fixtures", "ai-provider-budget-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Version int
		Model   string
		User    string
		Scope   string
		Cases   []budgetCase
	}
	if err := json.Unmarshal(raw, &fixture); err != nil || fixture.Version != 1 || len(fixture.Cases) == 0 {
		t.Fatalf("invalid provider budget fixture: %v", err)
	}
	for _, entry := range fixture.Cases {
		t.Run(entry.Name, func(t *testing.T) {
			checkProviderBudgetCase(t, entry, fixture.Model, fixture.User, fixture.Scope)
		})
	}
}

// checkProviderBudgetCase compares the policy inputs, HTTP request and accounting output independently.
func checkProviderBudgetCase(t *testing.T, entry budgetCase, model, user, scope string) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ctx = WithProviderBudgetAttribution(ctx, ProviderBudgetAttribution{
		User: user, Scope: scope, RequestID: "provider-attempt", RootRequestID: "note-request",
	})
	var reserves, dispatches atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		dispatches.Add(1)
		if entry.Deny || entry.CancelBeforeDispatch || entry.ExpiredDeadline {
			t.Error("a refused provider request was dispatched")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var input map[string]any
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
			t.Errorf("read provider request: %v", err)
		}
		if r.URL.Path != entry.Endpoint || r.Header.Get("Authorization") != "Bearer synthetic-go-key" || reserves.Load() != 1 {
			t.Errorf("unexpected dispatched request path or admission sequence")
		}
		expected := maps.Clone(entry.Request)
		expected["model"] = model
		maps.Copy(expected, entry.Replace)
		for key, value := range expected {
			if !reflect.DeepEqual(input[key], value) {
				t.Errorf("wire request %s: expected %v, got %v", key, value, input[key])
			}
		}
		if entry.TransportFailure {
			connection, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Errorf("close simulated provider connection: %v", err)
			} else {
				_ = connection.Close()
			}
			return
		}
		if entry.Stream != nil {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(entry.Status)
			for _, event := range entry.Stream {
				raw, _ := json.Marshal(event)
				_, _ = fmt.Fprintf(w, "data: %s\n\n", raw)
			}
			if entry.CancelActiveStream {
				w.(http.Flusher).Flush()
				<-r.Context().Done()
			}
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(entry.Status)
		if entry.Raw != "" {
			_, _ = io.WriteString(w, entry.Raw)
		} else {
			_ = json.NewEncoder(w).Encode(entry.JSON)
		}
	}))
	t.Cleanup(server.Close)
	provider, err := NewChatProvider(server.URL+"/v1", "synthetic-go-key", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	var outcomes []ProviderBudgetResult
	provider = provider.WithProviderBudget(func(_ context.Context, input ProviderBudgetInput) (*ProviderBudgetReservation, error) {
		reserves.Add(1)
		if dispatches.Load() != 0 || input.Provider != "openai" || input.Endpoint != entry.Endpoint ||
			input.Model != model || input.Operation != entry.Operation || input.User != user || input.Scope != scope ||
			input.RequestID != "provider-attempt" || input.RootRequestID != "note-request" {
			t.Errorf("unexpected attribution or dispatch order: %+v", input.ProviderBudgetAttribution)
		}
		var body map[string]any
		if err := json.Unmarshal(input.Request, &body); err != nil {
			t.Fatal(err)
		}
		for key, value := range entry.Request {
			if !reflect.DeepEqual(body[key], value) {
				t.Errorf("reserved request %s: expected %v, got %v", key, value, body[key])
			}
		}
		if entry.Deny {
			return nil, errProviderTransport
		}
		if entry.CancelBeforeDispatch {
			cancel()
		}
		hold := &ProviderBudgetReservation{Settle: func(cleanup context.Context, outcome ProviderBudgetResult) error {
			if cleanup.Err() != nil {
				t.Errorf("settlement inherited cancellation: %v", cleanup.Err())
			}
			outcomes = append(outcomes, outcome)
			if entry.SettlementFails {
				return errors.New("bookkeeping offline")
			}
			return nil
		}}
		if entry.Replace != nil {
			maps.Copy(body, entry.Replace)
			hold.Request, _ = json.Marshal(body)
		}
		if entry.ExpiredDeadline {
			hold.Deadline = time.Now()
		}
		return hold, nil
	})
	emit := func(string) error { return nil }
	if entry.CancelActiveStream {
		emit = func(string) error {
			cancel()
			return nil
		}
	}
	text, failure := runBudgetProviderCase(ctx, provider, entry.Kind, model, emit)
	if (failure == nil) != entry.Accepted || entry.ExpectedText != "" && text != entry.ExpectedText {
		t.Errorf("provider result text and error: %q, %v", text, failure)
	}
	if entry.Deny && (!errors.Is(failure, errProviderTransport) || providerFailoverable(failure)) {
		t.Errorf("an application refusal should never select another account: %v", failure)
	}
	if entry.TransportFailure && !errors.Is(failure, errProviderTransport) {
		t.Errorf("preserve transport error after settlement: %v", failure)
	}
	if entry.CancelActiveStream && !errors.Is(failure, context.Canceled) {
		t.Errorf("preserve the caller's cancellation after settlement: %v", failure)
	}
	expectedDispatches := int32(1)
	if entry.ExpiredDeadline && !errors.Is(failure, context.DeadlineExceeded) {
		t.Errorf("expired reservation must stop before dispatch: %v", failure)
	}
	if entry.Deny || entry.CancelBeforeDispatch || entry.ExpiredDeadline {
		expectedDispatches = 0
	}
	if reserves.Load() != 1 || dispatches.Load() != expectedDispatches {
		t.Errorf("reserves = %d, HTTP calls = %d", reserves.Load(), dispatches.Load())
	}
	if entry.Outcome == nil {
		if len(outcomes) != 0 {
			t.Error("settled a denied reservation")
		}
		return
	}
	if len(outcomes) != 1 {
		t.Fatalf("expected one settlement, got %d", len(outcomes))
	}
	wantPayload := any(entry.JSON)
	if entry.JSON == nil {
		wantPayload = nil
	}
	if entry.Stream != nil {
		last := entry.Stream[len(entry.Stream)-1]
		wantPayload = any(last)
		if response := last["response"]; response != nil {
			wantPayload = response
		}
	}
	if entry.CancelBeforeDispatch || entry.ExpiredDeadline {
		wantPayload = map[string]any{"error": "Cancelled before provider dispatch."}
	}
	got := outcomes[0]
	var gotPayload any
	if got.Payload != nil {
		if err := json.Unmarshal(got.Payload, &gotPayload); err != nil {
			t.Fatal(err)
		}
	}
	if !reflect.DeepEqual(got.Status, entry.Outcome.Status) || got.Uncertain != entry.Outcome.Uncertain ||
		got.BeforeDispatch != entry.Outcome.BeforeDispatch ||
		!reflect.DeepEqual(gotPayload, wantPayload) {
		t.Errorf("unexpected settlement: %+v with payload %s", got, got.Payload)
	}
}

// runBudgetProviderCase selects the real typed adapter entry point for the fixture operation.
func runBudgetProviderCase(ctx context.Context, provider *ChatProvider, kind, model string, emit func(string) error) (string, error) {
	switch kind {
	case "text", "structured":
		var schema *TextSchema
		if kind == "structured" {
			schema = &TextSchema{Name: "note", Schema: json.RawMessage(`{"type":"object","properties":{},"additionalProperties":false}`)}
		}
		result, err := provider.CompleteText(ctx, TextInput{Model: model, Input: "fixture note", MaxOutputTokens: 64}, schema)
		return result.Text, err
	case "embedding":
		_, err := provider.Embed(ctx, EmbeddingInput{Text: "fixture note", Model: model})
		return "", err
	case "image":
		_, err := provider.GenerateImage(ctx, ImageInput{Model: model, Prompt: "fixture note", OutputFormat: "png"})
		return "", err
	case "responses-stream", "chat-stream":
		request := Request{Model: model, Messages: []Message{{Role: "user", Text: "fixture note"}}}
		if kind == "responses-stream" {
			request.CompactAfterTokens = 1024
		}
		result, err := provider.CompleteStream(ctx, request, emit)
		return result.Text, err
	default:
		return "", errors.New("unknown budget fixture operation")
	}
}
