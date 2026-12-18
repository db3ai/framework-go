package server_test

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/db3ai/framework-go/server"
)

// TestRequestLoggingPreservesStreaming verifies the monitor forwards an SSE
// stream while classifying its payload as omitted in the exchange record.
func TestRequestLoggingPreservesStreaming(t *testing.T) {
	const frame = "data: private-stream-frame\n\n"
	var records bytes.Buffer
	handler := server.WithRequestLogging(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		if _, err := io.WriteString(w, frame); err != nil {
			t.Error(err)
		}
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Error(err)
		}
	}), slog.New(slog.NewJSONHandler(&records, nil)), server.RequestLogOptions{Environment: "development"})

	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/stream", nil))
	if !response.Flushed || response.Code != http.StatusOK || response.Body.String() != frame {
		t.Fatalf("stream changed: status=%d flushed=%v body=%q", response.Code, response.Flushed, response.Body)
	}
	if !strings.Contains(records.String(), `"kind":"stream"`) || strings.Contains(records.String(), "private-stream-frame") {
		t.Fatalf("stream capture retained private frames: %s", records.String())
	}
}
