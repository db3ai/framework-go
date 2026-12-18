package server

import (
	"html/template"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestServePageKeepsPartialHTMLPrivate checks that template errors cannot commit a successful page.
func TestServePageKeepsPartialHTMLPrivate(t *testing.T) {
	document := template.Must(template.New("note").Parse("<h1>private prefix</h1>{{.Missing}}"))
	reply := httptest.NewRecorder()
	reply.Header().Set("Cache-Control", "public, max-age=60")
	ServePage(reply, document, http.StatusOK, struct{}{})
	if reply.Code != http.StatusInternalServerError || strings.Contains(reply.Body.String(), "private prefix") {
		t.Fatalf("render failure exposed a partial document: %d %q", reply.Code, reply.Body.String())
	}
	if cache := reply.Header().Get("Cache-Control"); cache != "private, no-store" {
		t.Fatalf("render failure retained cache policy %q", cache)
	}
}
