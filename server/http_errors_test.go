package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/db3ai/framework-go/internal/ulid"
)

// TestHTTPErrorBoundaryRetainsTheOriginalError verifies default protection and deliberate dev diagnostics.
func TestHTTPErrorBoundaryRetainsTheOriginalError(t *testing.T) {
	private := errors.New("driver diagnostic for local fixture")
	for _, profile := range []struct {
		name        string
		development bool
	}{{"production", false}, {"staging", false}, {"unknown", false}, {"", false}, {"development", true}, {"local", true}, {"test", true}} {
		t.Run(profile.name, func(t *testing.T) {
			t.Helper()
			var evidence []ServerErrorContext
			var logs bytes.Buffer
			handler := WithHTTPErrorBoundary(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				RecordHTTPError(w, private)
				w.Header().Set("Content-Encoding", "gzip")
				w.Header().Set("Content-Length", "999")
				w.Header().Set("Trailer", "Diagnostic")
				w.Header().Set(http.TrailerPrefix+"Diagnostic", "private trailer")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("child response"))
			}), HTTPErrorOptions{
				Environment: profile.name,
				Logger:      slog.New(slog.NewJSONHandler(&logs, nil)),
				OnServerError: func(context ServerErrorContext) error {
					evidence = append(evidence, context)
					return errors.New("support observer unavailable")
				},
			})
			reply := httptest.NewRecorder()
			handler.ServeHTTP(reply, httptest.NewRequest(http.MethodGet, "/notes?private-query", nil))
			var body map[string]string
			if err := json.Unmarshal(reply.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			wantMessage := publicFailureMessage
			if profile.development {
				wantMessage = private.Error()
			}
			if reply.Code != 500 || len(body) != 3 || body["error"] != "server_error" ||
				body["message"] != wantMessage || !ulid.Valid(body["reference"]) {
				t.Fatalf("unexpected error response: %d %v", reply.Code, body)
			}
			headers := reply.Result().Header
			if headers.Get("Content-Encoding") != "" || headers.Get("Cache-Control") != "no-store" ||
				headers.Get("Trailer") != "" || headers.Get(http.TrailerPrefix+"Diagnostic") != "" {
				t.Fatalf("stale body headers leaked: %+v", headers)
			}
			if len(evidence) != 1 || evidence[0].Err != private || evidence[0].Reference != body["reference"] ||
				evidence[0].Path != "/notes" {
				t.Fatalf("invalid server evidence: %+v", evidence)
			}
			if strings.Count(logs.String(), "Request failed with server error") != 1 ||
				!strings.Contains(logs.String(), "Server error observer failed") ||
				strings.Contains(reply.Body.String(), "observer unavailable") {
				t.Fatal("observer evidence changed the response or duplicate error logs were produced")
			}
		})
	}
}

// TestHTTPErrorBoundaryPreservesWebSocket exercises hijacking through the normal HTTP transport.
func TestHTTPErrorBoundaryPreservesWebSocket(t *testing.T) {
	host := httptest.NewServer(WithHTTPErrorBoundary(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		stream, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer stream.CloseNow()
		_ = stream.Write(r.Context(), websocket.MessageText, []byte("ready"))
	}), HTTPErrorOptions{}))
	t.Cleanup(host.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	stream, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(host.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.CloseNow()
	kind, payload, err := stream.Read(ctx)
	if err != nil || kind != websocket.MessageText || string(payload) != "ready" {
		t.Fatalf("upgraded response = %v %q %v", kind, payload, err)
	}
}

// TestHTTPErrorBoundaryProtectsFailureFlushes preserves success streaming and sanitizes explicit failures.
func TestHTTPErrorBoundaryProtectsFailureFlushes(t *testing.T) {
	var records []ServerErrorContext
	mux := http.NewServeMux()
	mux.HandleFunc("/failure", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write(bytes.Repeat([]byte("x"), maxErrorEvidenceBytes+32))
		w.(http.Flusher).Flush()
		_, _ = w.Write([]byte("later diagnostic"))
	})
	mux.HandleFunc("/success", func(w http.ResponseWriter, _ *http.Request) {
		w.(http.Flusher).Flush()
		_, _ = w.Write([]byte("complete response"))
	})
	mux.HandleFunc("/public", func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "Choose a note.", 422) })
	handler := WithHTTPErrorBoundary(mux, HTTPErrorOptions{Logger: slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil)), OnServerError: func(record ServerErrorContext) error {
		records = append(records, record)
		return nil
	}})
	reply := httptest.NewRecorder()
	handler.ServeHTTP(reply, httptest.NewRequest(http.MethodGet, "/failure", nil))
	if reply.Code != 503 || !reply.Flushed || strings.Contains(reply.Body.String(), "later diagnostic") ||
		len(records) != 1 || len(records[0].ResponseBody) != maxErrorEvidenceBytes {
		t.Fatalf("flushed failure behavior = %d, flushed=%t, support records=%d", reply.Code, reply.Flushed, len(records))
	}
	ordinary := httptest.NewRecorder()
	handler.ServeHTTP(ordinary, httptest.NewRequest(http.MethodGet, "/success", nil))
	if ordinary.Code != 200 || !ordinary.Flushed || ordinary.Body.String() != "complete response" {
		t.Fatalf("ordinary stream changed: %d, %t", ordinary.Code, ordinary.Flushed)
	}
	client := httptest.NewRecorder()
	handler.ServeHTTP(client, httptest.NewRequest(http.MethodGet, "/public", nil))
	if client.Code != 422 || client.Body.String() != "Choose a note.\n" || len(records) != 1 {
		t.Fatal("a deliberate client response was treated as a server error")
	}
}

// TestHTTPErrorBoundaryCannotRewriteCommittedStream checks that a panic after delivery aborts the stream.
func TestHTTPErrorBoundaryCannotRewriteCommittedStream(t *testing.T) {
	reply := httptest.NewRecorder()
	handler := WithHTTPErrorBoundary(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("committed data"))
		w.(http.Flusher).Flush()
		panic("late private error")
	}), HTTPErrorOptions{Logger: slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil))})
	defer func() {
		if recovered := recover(); recovered != http.ErrAbortHandler {
			t.Fatalf("expected a committed stream abort, got %v", recovered)
		}
		if reply.Code != http.StatusOK || reply.Body.String() != "committed data" {
			t.Fatal("the boundary attempted to rewrite a committed response")
		}
	}()
	handler.ServeHTTP(reply, httptest.NewRequest(http.MethodGet, "/", nil))
}

// TestHTTPErrorBoundaryBeforeCommitPanic verifies private panic diagnostics before any bytes are sent.
func TestHTTPErrorBoundaryBeforeCommitPanic(t *testing.T) {
	var seen ServerErrorContext
	original := errors.New("test panic cause")
	response := httptest.NewRecorder()
	handler := WithHTTPErrorBoundary(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic(original)
	}), HTTPErrorOptions{OnServerError: func(record ServerErrorContext) error {
		seen = record
		return nil
	}})
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/", nil))
	if response.Code != 500 || seen.Err != original || len(seen.Stack) == 0 ||
		strings.Contains(response.Body.String(), original.Error()) {
		t.Fatal("private panic details escaped the support record")
	}
}
