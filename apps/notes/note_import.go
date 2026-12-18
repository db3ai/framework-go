package notes

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/network"
)

const importNoteBytes = 20_000
const importBodyLimit = 8_192

// ConfigureNoteImport selects the trusted source scope before serving requests.
// An explicitly configured loopback origin permits a local fixture within that origin.
func (app *HTTP) ConfigureNoteImport(origin string) error {
	options := network.Options{AllowedOrigin: origin, Timeout: 5 * time.Second, MaxResponseBytes: importNoteBytes}
	if origin != "" {
		allowed, err := network.ValidateURL(origin, true)
		if err != nil {
			return errors.New("DB3_NOTES_IMPORT_ORIGIN must be one exact HTTP(S) origin")
		}
		options.AllowPrivate = allowed.Hostname() == "127.0.0.1" || allowed.Hostname() == "::1"
	}
	client, err := network.NewClient(options)
	if err != nil {
		return err
	}
	if app.importClient != nil {
		app.importClient.CloseIdleConnections()
	}
	app.importClient = client
	return nil
}

// importNote saves a private record after its text has been read in full through the guard.
func (app *HTTP) importNote(w http.ResponseWriter, request *http.Request, user auth.User) {
	var input struct {
		URL   string `json:"url"`
		Title string `json:"title"`
	}
	if !readJSON(w, request, &input, importBodyLimit) {
		importFailure(w, 400, "invalid_link", "Enter a link and a note title.")
		return
	}
	title := strings.TrimSpace(input.Title)
	source := strings.TrimSpace(input.URL)
	if title == "" || len(utf16.Encode([]rune(title))) > 120 || source == "" || len(source) > 2048 {
		importFailure(w, 400, "invalid_link", "Enter a link and a note title.")
		return
	}
	fetched, err := app.importClient.Open(request.Context(), network.Request{
		URL: source, Header: http.Header{"Accept": {"text/plain"}},
	})
	if err != nil {
		importNetworkFailure(w, err)
		return
	}
	defer fetched.Body.Close()
	if fetched.StatusCode < 200 || fetched.StatusCode >= 300 {
		importFailure(w, 502, "link_unavailable", "The source could not be read.")
		return
	}
	contentType, _, _ := strings.Cut(fetched.Header.Get("Content-Type"), ";")
	if !strings.EqualFold(strings.TrimSpace(contentType), "text/plain") {
		importFailure(w, 415, "link_type", "The source must return plain text.")
		return
	}
	bytes, err := io.ReadAll(fetched.Body)
	if err != nil {
		importNetworkFailure(w, err)
		return
	}
	body := strings.TrimSpace(strings.TrimPrefix(string(bytes), "\ufeff"))
	if !utf8.Valid(bytes) || body == "" {
		importFailure(w, 422, "link_text", "The source must contain nonempty UTF-8 text.")
		return
	}
	note, err := app.saveNote(request.Context(), user.ID, title, body)
	if err != nil {
		report(w, err)
		return
	}
	reply(w, http.StatusCreated, map[string]any{"note": note, "sourceUrl": fetched.FinalURL})
}

// importNetworkFailure maps safe service errors to the Notes import contract.
func importNetworkFailure(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, network.ErrInvalidURL), errors.Is(err, network.ErrDestinationDenied), errors.Is(err, network.ErrRedirectLimit):
		importFailure(w, 400, "link_destination", "The link or redirect is outside the allowed destination policy.")
	case errors.Is(err, network.ErrBodyLimit):
		importFailure(w, 413, "link_too_large", "The source text exceeds the note size limit.")
	case errors.Is(err, network.ErrTimeout):
		importFailure(w, 504, "link_timeout", "The source did not respond in time.")
	default:
		importFailure(w, 502, "link_unavailable", "The source could not be read.")
	}
}

// importFailure returns a portable error without exposing the destination or upstream response.
func importFailure(w http.ResponseWriter, status int, code, message string) {
	reply(w, status, map[string]string{"code": code, "message": message})
}
