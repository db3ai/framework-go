package notes

import (
	"errors"
	"html/template"
	"net/http"

	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/server"
)

var noteDocument = template.Must(template.New("note").Parse(`<!doctype html>
<html lang="en">
<head>
	<meta charset="utf-8">
	<meta name="viewport" content="width=device-width, initial-scale=1">
	<title>{{.Title}}</title>
	<meta name="robots" content="noindex, nofollow">
	<style>main{max-width:42rem;margin:2rem auto;padding:0 1rem;font:1rem/1.6 system-ui}h1,p{overflow-wrap:anywhere}.note-body{white-space:pre-wrap}</style>
</head>
<body><main><a href="/notes/assistant.html">Notes assistant</a><h1>{{.Title}}</h1>{{if .Body}}<p class="note-body">{{.Body}}</p>{{end}}</main></body>
</html>`))

// viewNote renders the current viewer's saved note without embedding browser state.
func (app *HTTP) viewNote(w http.ResponseWriter, request *http.Request) {
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; frame-ancestors 'none'")
	w.Header().Set("Referrer-Policy", "no-referrer")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	user, err := app.requestUser(request)
	if errors.Is(err, auth.ErrSession) {
		server.ServePage(w, noteDocument, http.StatusUnauthorized, Note{Title: "Sign in to view this note"})
		return
	}
	if err != nil {
		report(w, err)
		return
	}
	id := request.PathValue("id")
	if !db.ValidID(id) {
		server.ServePage(w, noteDocument, http.StatusNotFound, Note{Title: "Note not found"})
		return
	}
	note, err := app.notes.Find(request.Context(), user.ID, id)
	if IsMissing(err) {
		server.ServePage(w, noteDocument, http.StatusNotFound, Note{Title: "Note not found"})
		return
	}
	if err != nil {
		report(w, err)
		return
	}
	server.ServePage(w, noteDocument, http.StatusOK, note)
}
