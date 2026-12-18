package ai_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/db3ai/framework-go/ai"
)

// transportFunc simulates an external provider without network or paid calls.
type transportFunc func(*http.Request) (*http.Response, error)

// RoundTrip executes the test's provider script.
func (transport transportFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return transport(request)
}

// TestChatProviderContextLimit keeps any measured usage and exposes the same safe failure on JSON and SSE.
func TestChatProviderContextLimit(t *testing.T) {
	const refusal = `{"error":{"code":"context_length_exceeded","message":"private provider diagnostic"},"usage":{"prompt_tokens":31}}`
	provider, err := ai.NewChatProvider("https://models.example.test/v1", "test-provider-key", &http.Client{
		Transport: transportFunc(func(request *http.Request) (*http.Response, error) {
			if request.URL.Path != "/v1/chat/completions" {
				return nil, errors.New("unexpected context-limit request")
			}
			if request.Header.Get("Accept") == "text/event-stream" {
				return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}},
					Body: io.NopCloser(strings.NewReader("data: " + refusal + "\n\n"))}, nil
			}
			return &http.Response{StatusCode: 400, Body: io.NopCloser(strings.NewReader(refusal))}, nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	request := ai.Request{Model: "fixture", Messages: []ai.Message{{Role: "user", Text: "Continue reviewing the report"}}}
	for _, streamed := range []bool{false, true} {
		var message ai.Message
		if streamed {
			message, err = provider.CompleteStream(t.Context(), request, func(string) error { return errors.New("a refusal must not emit text") })
		} else {
			message, err = provider.Complete(t.Context(), request)
		}
		if !errors.Is(err, ai.ErrContextLimitExceeded) || message.Usage == nil || message.Usage.InputTokens == nil || *message.Usage.InputTokens != 31 {
			t.Fatalf("streamed=%t context-limit result=%+v (%v)", streamed, message, err)
		}
	}
}

// TestAgentCompletesAuthorizedToolRound proves the call ceiling and authorized tool-result path.
func TestAgentCompletesAuthorizedToolRound(t *testing.T) {
	requests := 0
	provider, err := ai.NewChatProvider("https://models.example.test/v1", "test-provider-key", &http.Client{
		Transport: transportFunc(func(request *http.Request) (*http.Response, error) {
			requests++
			raw, err := io.ReadAll(request.Body)
			if err != nil || request.URL.Path != "/v1/chat/completions" ||
				request.Header.Get("Authorization") != "Bearer test-provider-key" {
				return nil, errors.New("unexpected request")
			}
			if !strings.Contains(string(raw), `"max_tokens":96`) {
				return nil, errors.New("missing the requested output ceiling")
			}
			response := `{"choices":[{"message":{"role":"assistant","tool_calls":[{"id":"call-1","type":"function","function":{"name":"read_review","arguments":"{}"}}]}}]}`
			if requests == 2 {
				if !strings.Contains(string(raw), `"tool_call_id":"call-1"`) || !strings.Contains(string(raw), "authorized fixture") {
					return nil, errors.New("missing selected report")
				}
				response = `{"choices":[{"message":{"role":"assistant","content":"Review complete"}}]}`
			}
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(response))}, nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	agent := ai.Agent{Provider: provider, Model: "fixture", Instructions: "Review the selected report.", MaxOutputTokens: 96,
		Tools: []ai.Tool{{
			ToolDefinition: ai.ToolDefinition{Name: "read_review", Parameters: json.RawMessage(`{"type":"object","properties":{},"additionalProperties":false}`)},
			Call:           readReview,
		}},
	}
	result, err := agent.Run(t.Context(), "Review the latest findings")
	if err != nil || result.Text != "Review complete" || result.Requests != 2 || result.ToolCalls != 1 {
		t.Fatalf("unexpected agent outcome: %v %v", result, err)
	}
}

// TestChatProviderUserImage proves the typed wire message and the saved-input privacy boundary.
func TestChatProviderUserImage(t *testing.T) {
	png := []byte("\x89PNG\r\n\x1a\nprivate fixture image")
	const fileID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
	message := ai.Message{Role: "user", Text: "Describe this image.", Files: []string{fileID},
		Images: []ai.ModelImage{{MediaType: "image/png", Bytes: png}}}
	audit, err := json.Marshal(message)
	if err != nil || !strings.Contains(string(audit), fileID) ||
		strings.Contains(string(audit), "private fixture image") || strings.Contains(string(audit), "image/png") {
		t.Fatalf("saved input contained model-only data: %s (%v)", audit, err)
	}
	calls := 0
	provider, err := ai.NewChatProvider("https://models.example.test/v1", "fixture", &http.Client{
		Transport: transportFunc(func(request *http.Request) (*http.Response, error) {
			calls++
			var body struct {
				Messages []struct {
					Role    string
					Content []struct {
						Type, Text string
						ImageURL   struct{ URL, Detail string } `json:"image_url"`
					}
				}
			}
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
				return nil, err
			}
			if len(body.Messages) != 1 || body.Messages[0].Role != "user" || len(body.Messages[0].Content) != 2 {
				return nil, errors.New("expected one user message with text and image")
			}
			text, image := body.Messages[0].Content[0], body.Messages[0].Content[1]
			if text.Type != "text" || text.Text != message.Text || image.Type != "image_url" ||
				image.ImageURL.URL != "data:image/png;base64,"+base64.StdEncoding.EncodeToString(png) || image.ImageURL.Detail != "auto" {
				return nil, errors.New("unexpected typed user message")
			}
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(
				`{"choices":[{"message":{"role":"assistant","content":"Image received"}}]}`))}, nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	request := ai.Request{Model: "fixture", Messages: []ai.Message{message}}
	result, err := provider.Complete(t.Context(), request)
	if err != nil || result.Text != "Image received" || calls != 1 {
		t.Fatalf("provider result = %+v (%v)", result, err)
	}
	for range ai.MaxUserFiles {
		request.Messages = append(request.Messages, message)
	}
	if _, err := provider.Complete(t.Context(), request); !errors.Is(err, ai.ErrUserFiles) || calls != 1 {
		t.Fatalf("oversize model input reached the transport (%v, %d calls)", err, calls)
	}
}

// readReview models a tool with server-selected, preauthorized evidence.
func readReview(_ context.Context, input json.RawMessage) (any, error) {
	if string(input) != "{}" {
		return nil, errors.New("unexpected tool arguments")
	}
	return "authorized fixture", nil
}

// TestChatProviderStreamRejectsTruncation keeps an unfinished function call out of the tool runner.
func TestChatProviderStreamRejectsTruncation(t *testing.T) {
	provider, err := ai.NewChatProvider("https://models.example.test/v1", "synthetic-only-key", &http.Client{
		Transport: transportFunc(func(_ *http.Request) (*http.Response, error) {
			body := `data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"unfinished","type":"function","function":{"name":"count","arguments":"{}"}}]},"finish_reason":"tool_calls"}]}` + "\n\n"
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(body))}, nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	result, err := provider.CompleteStream(t.Context(), ai.Request{Model: "fixture"}, func(delta string) error {
		t.Fatalf("unexpected text %q", delta)
		return nil
	})
	if err == nil || len(result.Calls) != 0 {
		t.Fatalf("truncated response exposed a tool call: %+v, %v", result, err)
	}
}

// TestChatProviderUsage proves real provider metadata survives both success and refusal.
func TestChatProviderUsage(t *testing.T) {
	for _, example := range []struct {
		name, cache string
		status      int
		priced      bool
	}{
		{"complete", "20", 200, true},
		{"failed after reporting usage", "20", 400, true},
		{"invalid usage remains unpriced", `{"unexpected":20}`, 200, false},
	} {
		t.Run(example.name, func(t *testing.T) {
			provider, err := ai.NewChatProvider("https://models.example.test/v1", "synthetic-only-key", &http.Client{
				Transport: transportFunc(func(request *http.Request) (*http.Response, error) {
					body := `{"model":"fixture","choices":[{"message":{"role":"assistant","content":"saved"}}],
						"usage":{"prompt_tokens":120,"completion_tokens":40,"total_tokens":160,
						"prompt_tokens_details":{"cached_tokens":` + example.cache + `},"completion_tokens_details":{"reasoning_tokens":3}}}`
					return &http.Response{StatusCode: example.status, Body: io.NopCloser(strings.NewReader(body))}, nil
				}),
			})
			if err != nil {
				t.Fatal(err)
			}
			cached := 0.10
			provider = provider.WithTextPrices(map[string]ai.TextPrice{"fixture": {Input: 0.40, Output: 1.60, CachedInput: &cached}})
			result, failure := provider.Complete(t.Context(), ai.Request{Model: "fixture"})
			if (failure != nil) != (example.status != 200) || example.status == 200 && result.Text != "saved" {
				t.Fatalf("provider output = %+v (%v)", result, failure)
			}
			usage := result.Usage
			if usage == nil || usage.ReasoningTokens == nil || *usage.ReasoningTokens != 3 || usage.TotalTokens == nil || *usage.TotalTokens != 160 {
				t.Fatalf("normalized usage = %+v", usage)
			}
			if (usage.CostUSD != nil) != example.priced || example.priced && *usage.CostUSD != 0.000106 {
				t.Fatalf("cost = %v", usage.CostUSD)
			}
		})
	}
}
