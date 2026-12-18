package ai

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/db3ai/framework-go/db"
)

// TestDirectGenerationAuditFencesPaidWork checks SQL admission and paid outcomes through the actual HTTP adapter.
func TestDirectGenerationAuditFencesPaidWork(t *testing.T) {
	pool := queuedTestDatabase(t)
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	store, err := NewConversationStore(pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{}, 2)
	release := make(chan struct{})
	var releaseOnce sync.Once
	var embeddings, images atomic.Int64
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch request.URL.Path {
		case "/v1/embeddings":
			embeddings.Add(1)
			start <- struct{}{}
			select {
			case <-release:
			case <-request.Context().Done():
				return
			}
			_, _ = w.Write([]byte(`{"data":[{"embedding":[0.25,-1.5]}],"usage":{"prompt_tokens":12,"total_tokens":12}}`))
		case "/v1/images/generations":
			images.Add(1)
			_, _ = w.Write([]byte(`{"data":[{"b64_json":"iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGOQiVj1HwAD0AIeHL5oNgAAAABJRU5ErkJggg=="}],"usage":{"input_tokens":19,"output_tokens":23,"total_tokens":42}}`))
		default:
			http.NotFound(w, request)
		}
	}))
	defer server.Close()
	defer releaseOnce.Do(func() { close(release) })
	provider, err := NewChatProvider(server.URL+"/v1", "generation-fixture", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	service, err := NewGenerationService(pool, provider)
	if err != nil {
		t.Fatal(err)
	}

	id := generationTestID(t)
	input := EmbeddingInput{Text: "exact saved note", Model: "fixture-embedding"}
	options := EmbeddingOptions{GenerationOptions: GenerationOptions{RequestID: id, User: "owner", Scope: "note"}, RetainResult: true}
	outcome := make(chan error, 1)
	go func() {
		_, err := service.GenerateEmbedding(ctx, input, options)
		outcome <- err
	}()
	select {
	case <-start:
	case <-ctx.Done():
		t.Fatal("the admitted request did not reach the provider")
	}
	if _, err := service.GenerateEmbedding(ctx, input, options); !errors.Is(err, ErrGenerationAlreadyAdmitted) {
		t.Fatalf("duplicate admission returned %v", err)
	}
	releaseOnce.Do(func() { close(release) })
	if err := <-outcome; err != nil {
		t.Fatal(err)
	}
	retained, err := service.RetainedEmbedding(ctx, id, input, "owner", "note")
	if err != nil || retained.RequestID != id || len(retained.Vector) != 2 || embeddings.Load() != 1 {
		t.Fatalf("unexpected recovery: %+v, %v, provider calls %d", retained, err, embeddings.Load())
	}

	rejected := generationTestID(t)
	trigger := "refuse_generation_" + rejected
	if _, err := pool.ExecContext(ctx, `CREATE TRIGGER `+trigger+` BEFORE INSERT ON db3_go_ai_requests FOR EACH ROW
		BEGIN IF NEW.id = '`+rejected+`' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture rejected admission'; END IF; END`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if _, err := pool.ExecContext(cleanup, "DROP TRIGGER IF EXISTS "+trigger); err != nil {
			t.Error(err)
		}
	})
	options.RequestID = rejected
	_, err = service.GenerateEmbedding(ctx, input, options)
	var tracking *GenerationTrackingError
	if !errors.As(err, &tracking) || tracking.Stage != "admission" || embeddings.Load() != 1 {
		t.Fatalf("unexpected failed admission: %v, provider calls %d", err, embeddings.Load())
	}

	storageError := errors.New("fixture media storage refused the image")
	imageID := generationTestID(t)
	image, err := service.GenerateImage(ctx, ImageInput{Model: "fixture-image", Prompt: "saved note"}, ImageOptions{
		GenerationOptions: GenerationOptions{RequestID: imageID, User: "owner", Scope: "note"},
		Store: func(_ context.Context, image ImageResult) (any, error) {
			if image.RequestID != imageID || len(image.Bytes) == 0 {
				t.Errorf("storage callback lacked verified bytes or request identity: %+v", image)
			}
			return nil, storageError
		},
	})
	if !errors.Is(err, storageError) || image.RequestID != imageID || images.Load() != 1 {
		t.Fatalf("unexpected failed storage outcome: %v, image id %s, provider calls %d", err, image.RequestID, images.Load())
	}
	var status string
	var rawUsage []byte
	if err := pool.QueryRowContext(ctx, "SELECT status,direct_usage FROM db3_go_ai_requests WHERE id=?", imageID).Scan(&status, &rawUsage); err != nil {
		t.Fatal(err)
	}
	var usage TokenUsage
	if err := json.Unmarshal(rawUsage, &usage); err != nil || status != "failed" || usage.TotalTokens == nil || *usage.TotalTokens != 42 {
		t.Fatalf("the failed storage audit lost paid usage: %s %s (%v)", status, rawUsage, err)
	}
	invalidReferenceID := generationTestID(t)
	_, err = service.GenerateImage(ctx, ImageInput{Model: "fixture-image", Prompt: "saved note"}, ImageOptions{
		GenerationOptions: GenerationOptions{RequestID: invalidReferenceID, User: "owner", Scope: "note"},
		Store:             func(context.Context, ImageResult) (any, error) { return make(chan struct{}), nil },
	})
	if !errors.As(err, &tracking) || tracking.Stage != "settlement" || images.Load() != 2 {
		t.Fatalf("invalid audit reference returned %v after %d provider calls", err, images.Load())
	}
	if err := pool.QueryRowContext(ctx, "SELECT status,direct_usage FROM db3_go_ai_requests WHERE id=?", invalidReferenceID).Scan(&status, &rawUsage); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(rawUsage, &usage); err != nil || status != "failed" || usage.TotalTokens == nil || *usage.TotalTokens != 42 {
		t.Fatalf("the invalid reference audit lost paid usage: %s %s (%v)", status, rawUsage, err)
	}
}

// TestTrackedToolUsageFollowsOwnedChildren exercises a second durable agent and its embedding.
// A linked request cannot cross the actor or note boundary, and auxiliary usage is counted once.
func TestTrackedToolUsageFollowsOwnedChildren(t *testing.T) {
	pool := queuedTestDatabase(t)
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	store, err := NewConversationStore(pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	var dispatched atomic.Int64
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		dispatched.Add(1)
		if request.URL.Path != "/v1/embeddings" {
			http.NotFound(w, request)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":[{"embedding":[0.25,-1.5]}],"usage":{"prompt_tokens":12,"total_tokens":12}}`))
	}))
	defer server.Close()
	provider, err := NewChatProvider(server.URL+"/v1", "generation-fixture", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	service, err := NewGenerationService(pool, provider)
	if err != nil {
		t.Fatal(err)
	}
	scope := ConversationScope{User: "owner", Scope: generationTestID(t), Agent: "parent"}
	childScope := ConversationScope{User: scope.User, Scope: scope.Scope, Agent: "child"}
	parent := lineageAgent("delegate", func(ctx context.Context, _ json.RawMessage) (any, error) {
		child := lineageAgent("embed", func(ctx context.Context, _ json.RawMessage) (any, error) {
			input := EmbeddingInput{Text: "saved note", Model: "fixture-unpriced-embedding"}
			for _, options := range []GenerationOptions{
				{User: "another-owner", Scope: scope.Scope},
				{User: scope.User, Scope: "another-note"},
			} {
				if _, err := service.GenerateEmbedding(ctx, input, EmbeddingOptions{GenerationOptions: options}); !errors.Is(err, ErrConversationUnavailable) {
					t.Errorf("foreign parent admission returned %v", err)
				}
			}
			result, err := service.GenerateEmbedding(ctx, input, EmbeddingOptions{
				GenerationOptions: GenerationOptions{User: scope.User, Scope: scope.Scope},
			})
			return result.Vector, err
		})
		result, err := store.Run(ctx, child, childScope, "", "Read the note")
		return result.Text, err
	})
	result, err := store.Run(ctx, parent, scope, "", "Get related notes")
	if err != nil {
		t.Fatal(err)
	}
	usage, err := store.Usage(ctx, scope, result.ConversationID, result.RequestID)
	if err != nil || dispatched.Load() != 1 || usage.ProviderRequestCount != 5 || usage.TotalTokens != 32 ||
		usage.KnownCostUSD != 0.008 || usage.UnpricedRequestCount != 1 || usage.CompleteCostUSD != nil {
		t.Fatalf("usage = %+v, embedding calls = %d (%v)", usage, dispatched.Load(), err)
	}
}

// lineageAgent returns one tool call and one answer with known cost on each model turn.
func lineageAgent(name string, call func(context.Context, json.RawMessage) (any, error)) Agent {
	return Agent{Model: "fixture", Tools: []Tool{{
		ToolDefinition: ToolDefinition{Name: name, Description: "Run the owned fixture operation", Parameters: json.RawMessage(`{"type":"object"}`)},
		Call:           call,
	}}, Provider: conversationProvider(func(_ context.Context, request Request) (Message, error) {
		input, output, total, cost := uint64(3), uint64(2), uint64(5), 0.002
		message := Message{Role: "assistant", Usage: &TokenUsage{InputTokens: &input, OutputTokens: &output, TotalTokens: &total, CostUSD: &cost}}
		if request.Messages[len(request.Messages)-1].Role == "tool" {
			message.Text = "Done"
		} else {
			message.Calls = []ToolCall{{ID: "fixture-" + name, Name: name, Argument: json.RawMessage(`{}`)}}
		}
		return message, nil
	})}
}

// generationTestID returns a canonical SQL-safe test identity with no shared fixture state.
func generationTestID(t *testing.T) string {
	t.Helper()
	id, err := db.NewID()
	if err != nil {
		t.Fatal(err)
	}
	return id
}
