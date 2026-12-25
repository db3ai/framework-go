package ai

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
)

// TestDocumentPictureInput exercises the provider payload without a network request or a real account.
func TestDocumentPictureInput(t *testing.T) {
	const id = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
	document := ModelDocument{FileID: id, Name: "Quote.docx", MediaType: "application/vnd.openxmlformats-officedocument.wordprocessingml.document", Size: 42}
	document.Resolve = func(context.Context, string, func(io.Reader) (string, error)) (string, error) { return "file-123", nil }
	document.Pictures = func(ctx context.Context, emit func(DocumentPicture) bool) error {
		for range 12 {
			if !emit(DocumentPicture{Image: ModelImage{MediaType: "image/png", Bytes: []byte("\x89PNG\r\n\x1a\n")}, Alt: "Old kitchen"}) {
				break
			}
		}
		return nil
	}
	agent := Agent{ResolveUserFile: func(context.Context, string) (UserAttachment, error) { return UserAttachment{Document: &document}, nil }}
	history := []Message{{Role: "user", Text: "Check the quote", Files: []string{id}}}
	input, err := agent.modelInput(t.Context(), history)
	if err != nil {
		t.Fatal(err)
	}
	if len(input[0].Documents) != 1 || len(input[0].Documents[0].pictures) != MaxUserFiles-1 || len(history[0].Documents) != 0 {
		t.Fatal("attachment budget or durable history changed")
	}
	if err := validateResponsesFiles(input); err != nil {
		t.Fatal(err)
	}
	provider := &ChatProvider{}
	for _, receipt := range []string{"file-123", ""} {
		body, err := provider.responsesUserContent(t.Context(), input[0], map[string]string{id: receipt}, false)
		if err != nil {
			t.Fatal(err)
		}
		parts := body.([]map[string]string)
		if receipt == "" {
			if len(parts) != 2 {
				t.Fatal("missing document exposed pictures")
			}
		} else if len(parts) != 3+2*(MaxUserFiles-1) || parts[2]["type"] != "input_file" || !strings.Contains(parts[3]["text"], "Old kitchen") || parts[4]["type"] != "input_image" {
			t.Fatal("wrong document ordering")
		}
	}
	document.Pictures = func(context.Context, func(DocumentPicture) bool) error { return errors.New("access revoked") }
	if _, err := agent.modelInput(t.Context(), history); !errors.Is(err, ErrUserFiles) {
		t.Fatal("revoked document was admitted")
	}
}
