package server

import (
	"bytes"
	"fmt"
	"html/template"
	"net/http"
)

// ServePage renders an application-owned HTML template before committing the response.
// Pass request-local data as plain values so html/template can escape it in context.
// Responses default to private, no-store. Set Cache-Control before calling to override it.
// An invalid status or failed render produces a generic, uncacheable 500 and records
// the original error when the HTTP error boundary is installed.
func ServePage(w http.ResponseWriter, document *template.Template, status int, data any) {
	var body bytes.Buffer
	var err error
	switch {
	case status < 200 || status > 599 || status == 204 || status == 205 || status == 304:
		err = fmt.Errorf("SSR status %d cannot carry a page", status)
	case document == nil:
		err = fmt.Errorf("SSR template is required")
	default:
		err = document.Execute(&body, data)
	}
	if err != nil {
		w.Header().Set("Cache-Control", "private, no-store")
		RecordHTTPError(w, err)
		http.Error(w, "Unable to render page", http.StatusInternalServerError)
		return
	}
	if w.Header().Get("Cache-Control") == "" {
		w.Header().Set("Cache-Control", "private, no-store")
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	_, _ = body.WriteTo(w)
}
