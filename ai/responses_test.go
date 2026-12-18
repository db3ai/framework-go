package ai_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/db3ai/framework-go/ai"
)

// TestChatProviderStreamsDocuments verifies mixed typed content and the Responses terminal event.
func TestChatProviderStreamsDocuments(t *testing.T) {
	const fileID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
	const fileBody = "status\nready\n"
	requests := 0
	client := &http.Client{Transport: transportFunc(func(request *http.Request) (*http.Response, error) {
		requests++
		body, err := io.ReadAll(request.Body)
		if err != nil {
			return nil, err
		}
		switch request.URL.Path {
		case "/v1/files":
			if requests != 1 || !strings.Contains(string(body), fileBody) {
				return nil, errors.New("document bytes did not reach the upload")
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"id":"file-stream-fixture"}`))}, nil
		case "/v1/responses":
			if requests != 2 || request.Header.Get("Accept") != "text/event-stream" {
				return nil, errors.New("expected a streamed Responses request")
			}
			var decoded struct {
				Stream bool
				Input  []struct {
					Content []struct {
						Type, Text string
						FileID     string `json:"file_id"`
						ImageURL   string `json:"image_url"`
					}
				}
			}
			if err := json.Unmarshal(body, &decoded); err != nil || !decoded.Stream || len(decoded.Input) != 1 {
				return nil, errors.New("invalid document request")
			}
			parts := decoded.Input[0].Content
			if len(parts) != 4 || parts[0].Text != "Compare these files." ||
				parts[1].Type != "input_image" || !strings.HasPrefix(parts[1].ImageURL, "data:image/png;base64,") ||
				parts[3].Type != "input_file" || parts[3].FileID != "file-stream-fixture" {
				return nil, errors.New("model did not receive mixed image and document input")
			}
			stream := "data: {\"type\":\"response.output_text.delta\",\"delta\":\"Re\"}\n\n" +
				"data: {\"type\":\"response.output_text.delta\",\"delta\":\"ady.\"}\n\n" +
				"data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":6,\"output_tokens\":2},\"output\":[{\"type\":\"message\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"Ready.\"}]}]}}\n\n"
			return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"text/event-stream"}},
				Body: io.NopCloser(strings.NewReader(stream))}, nil
		default:
			return nil, errors.New("unexpected provider endpoint")
		}
	})}
	provider, err := ai.NewChatProvider("https://models.example.test/v1", "fixture", client)
	if err != nil {
		t.Fatal(err)
	}
	document := ai.ModelDocument{FileID: fileID, Name: "checks.csv", MediaType: "text/csv", Size: int64(len(fileBody)),
		Resolve: func(_ context.Context, _ string, upload func(io.Reader) (string, error)) (string, error) {
			return upload(strings.NewReader(fileBody))
		}}
	request := ai.Request{Model: "fixture", Messages: []ai.Message{{
		Role: "user", Text: "Compare these files.", Files: []string{fileID}, Documents: []ai.ModelDocument{document},
		Images: []ai.ModelImage{{MediaType: "image/png", Bytes: []byte("\x89PNG\r\n\x1a\nprivate fixture")}},
	}}}
	var chunks []string
	result, err := provider.CompleteStream(t.Context(), request, func(text string) error {
		chunks = append(chunks, text)
		return nil
	})
	if err != nil || result.Text != "Ready." || len(chunks) != 2 || strings.Join(chunks, "") != result.Text ||
		result.Usage == nil || result.Usage.InputTokens == nil || *result.Usage.InputTokens != 6 {
		t.Fatalf("document stream = %+v (%v), chunks %v", result, err, chunks)
	}
}
