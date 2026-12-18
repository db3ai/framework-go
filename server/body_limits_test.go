package server_test

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/db3ai/framework-go/server"
)

// TestBufferedBodyLimit checks route overrides, byte counting and input rejection before dispatch.
func TestBufferedBodyLimit(t *testing.T) {
	mux := http.NewServeMux()
	calls := 0
	echo := http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		calls++
		if _, err := io.Copy(w, request.Body); err != nil {
			t.Errorf("read admitted request: %v", err)
		}
	})
	mux.Handle("POST /notes/{id}", server.WithBufferedBodyLimit(echo, 8))
	mux.Handle("POST /notes/import", server.WithBufferedBodyLimit(echo, 4))
	mux.Handle("POST /notes/large", server.WithBufferedBodyLimit(echo, 12))

	for _, test := range []struct {
		name     string
		path     string
		body     io.Reader
		declared int64
		status   int
		want     string
	}{
		{"default exact", "/notes/1", strings.NewReader("αβγδ"), -1, 200, "αβγδ"},
		{"smaller named route", "/notes/import", strings.NewReader("αβ"), -1, 200, "αβ"},
		{"actual overflow", "/notes/import", strings.NewReader("αβ!"), -1, 413, "Payload too large."},
		{"larger literal route", "/notes/large", strings.NewReader("αβγδεζ"), 12, 200, "αβγδεζ"},
		{"declared overflow", "/notes/import", iotest.ErrReader(errors.New("should never read")), 5, 413, "Payload too large."},
		{"read failure", "/notes/import", iotest.ErrReader(errors.New("private read failure")), -1, 400, "Invalid request."},
	} {
		t.Run(test.name, func(t *testing.T) {
			before := calls
			request := httptest.NewRequest(http.MethodPost, test.path, test.body)
			request.ContentLength = test.declared
			reply := httptest.NewRecorder()
			mux.ServeHTTP(reply, request)
			if reply.Code != test.status || !strings.Contains(reply.Body.String(), test.want) {
				t.Fatalf("response %d %q, want %d with %q", reply.Code, reply.Body.String(), test.status, test.want)
			}
			if test.status >= 400 && (calls != before || reply.Header().Get("Cache-Control") != "no-store") {
				t.Fatal("invalid input entered the handler or produced a cacheable response")
			}
		})
	}
}
