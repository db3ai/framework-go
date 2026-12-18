package notes

import (
	"embed"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/db3ai/framework-go/server"
	"github.com/db3ai/framework-go/websocket"
)

// browserFiles keeps the Notes UI inside the release executable.
//
//go:embed web
var browserFiles embed.FS

// mountNotesBrowser serves the authored Notes UI on exact routes alongside its JSON API.
func mountNotesBrowser(mux *http.ServeMux) {
	if socket := os.Getenv("DB3_VITE_RENDER_SOCKET"); socket != "" {
		mountNotesDevelopmentPage(mux, socket)
	} else {
		mountNotesBrowserFile(mux, "/{$}", "web/notes.html")
	}
	mux.HandleFunc("GET /notes/websocket-client.mjs", serveNotesWebSocketClient)
	for route, file := range map[string]string{
		"/assets/notes.mjs":         "web/notes.mjs",
		"/assets/auth/passkeys.mjs": "web/auth/passkeys.mjs",

		"/auth/recovery.html":   "web/auth/recovery.html",
		"/auth/recovery.mjs":    "web/auth/recovery.mjs",
		"/auth/recovery.css":    "web/auth/recovery.css",
		"/auth/merge.html":      "web/auth/merge.html",
		"/auth/merge.mjs":       "web/auth/merge.mjs",
		"/auth/sessions.html":   "web/auth/sessions.html",
		"/auth/sessions.mjs":    "web/auth/sessions.mjs",
		"/auth/passkeys.html":   "web/auth/passkeys.html",
		"/auth/passkeys.mjs":    "web/auth/passkeys.mjs",
		"/notes/assistant.html": "web/notes/assistant.html",
		"/notes/assistant.css":  "web/notes/assistant.css",
		"/notes/assistant.mjs":  "web/notes/assistant.mjs",
		"/notes/features.html":  "web/notes/features.html",
		"/notes/features.css":   "web/notes/features.css",
		"/notes/features.mjs":   "web/notes/features.mjs",
		"/notes/push.html":      "web/notes/push.html",
		"/notes/push.mjs":       "web/notes/push.mjs",
		"/notes/rooms.html":     "web/notes/rooms.html",
		"/notes/rooms.css":      "web/notes/rooms.css",
		"/notes/rooms.mjs":      "web/notes/rooms.mjs",
		"/push-worker.js":       "web/push-worker.js",
	} {
		mountNotesBrowserFile(mux, route, file)
	}
}

// serveNotesWebSocketClient publishes the package-owned ES module on the rooms page's origin.
func serveNotesWebSocketClient(w http.ResponseWriter, request *http.Request) {
	w.Header().Set("Content-Type", "text/javascript; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Cache-Control", "no-cache")
	http.ServeContent(w, request, "websocket-client.mjs", time.Time{}, strings.NewReader(websocket.BrowserClientSource()))
}

// mountNotesBrowserFile serves an immutable authored file and its route-specific security policy.
func mountNotesBrowserFile(mux *http.ServeMux, route, file string) {
	mux.HandleFunc("GET "+route, func(w http.ResponseWriter, request *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if route == "/auth/merge.html" || route == "/auth/sessions.html" || route == "/auth/passkeys.html" || route == "/notes/features.html" {
			w.Header().Set("Content-Security-Policy", "frame-ancestors 'none'")
		}
		if route == "/auth/merge.html" {
			w.Header().Set("Cross-Origin-Opener-Policy", "same-origin-allow-popups")
		}
		http.ServeFileFS(w, request, browserFiles, file)
	})
}

// mountNotesDevelopmentPage renders the current source shell on the same route as the embedded release page.
func mountNotesDevelopmentPage(mux *http.ServeMux, socket string) {
	renderer, configuration := server.NewViteDevelopmentRenderer(socket)
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, request *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if configuration != nil {
			http.Error(w, "The Notes development renderer is unavailable.", http.StatusServiceUnavailable)
			return
		}
		page, err := renderer.Render(request.Context(), server.ViteDevelopmentInput{URL: request.URL.RequestURI(), BuildID: "notes-development"})
		if err != nil {
			server.RecordHTTPError(w, err)
			http.Error(w, "The Notes development renderer is unavailable.", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if request.Method == http.MethodGet {
			_, _ = io.WriteString(w, page.HTML)
		}
	})
}
