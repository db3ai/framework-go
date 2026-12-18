package notes

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"

	"github.com/db3ai/framework-go/auth"
)

// PreviewJob is the durable input shared by the Notes Redis workers.
const PreviewJob = "notes.preview"

// PreviewQueueName is the independent queue used for queued note previews.
const PreviewQueueName = "notes-previews"

// ErrInvalidPreview ends a durable job whose request cannot be reconstructed.
var ErrInvalidPreview = errors.New("Invalid preview request.")

// PreviewRequest stores references to the authorized note without copying its body.
type PreviewRequest struct {
	OwnerID  string          `json:"ownerId"`
	NoteID   string          `json:"noteId"`
	Envelope json.RawMessage `json:"request,omitempty"`
}

// Preview is the published projection of a saved note at processing time.
type Preview struct {
	Title     string `json:"title"`
	Excerpt   string `json:"excerpt"`
	BodyBytes int    `json:"bodyBytes"`
}

// PreviewSnapshot carries the submitted scope and the current queue outcome.
type PreviewSnapshot struct {
	Request PreviewRequest
	Status  string
	Result  *Preview
}

// PreviewQueue is the app-owned boundary for independent preview work.
type PreviewQueue interface {
	Push(context.Context, PreviewRequest) (string, error)
	Inspect(context.Context, string) (*PreviewSnapshot, error)
	Run(context.Context, int, func(context.Context, PreviewRequest) (Preview, error), func(context.Context, PreviewRequest, string)) error
	Close() error
}

// WithPreviewQueue mounts optional preview routes on the same application dependencies.
func (app *HTTP) WithPreviewQueue(queue PreviewQueue) *HTTP {
	copy := *app
	copy.previews = queue
	return &copy
}

// RenderPreview rechecks ownership when a worker loads the currently saved note.
func (app *HTTP) RenderPreview(ctx context.Context, request PreviewRequest) (Preview, error) {
	note, err := app.previewNote(ctx, request)
	if err != nil {
		return Preview{}, err
	}
	return Preview{note.Title, previewExcerpt(note.Body), len(note.Body)}, nil
}

// previewExcerpt bounds the excerpt at Unicode scalar boundaries without copying the whole note.
func previewExcerpt(body string) string {
	count := 0
	for index := range body {
		if count == 160 {
			return body[:index]
		}
		count++
	}
	return body
}

// queuePreview accepts a job only after resolving the caller's currently owned note.
func (app *HTTP) queuePreview(w http.ResponseWriter, request *http.Request, user auth.User) {
	input := PreviewRequest{OwnerID: user.ID, NoteID: request.PathValue("id")}
	record, err := app.notes.findRecord(request.Context(), input.OwnerID, input.NoteID)
	if err != nil {
		report(w, err)
		return
	}
	input.Envelope, err = app.serializePreview(input.OwnerID, record)
	if err != nil {
		report(w, err)
		return
	}
	id, err := app.previews.Push(request.Context(), input)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "Preview service unavailable.")
		return
	}
	reply(w, http.StatusAccepted, previewResponse{ID: id, Status: "queued"})
}

type previewResponse struct {
	ID      string   `json:"id"`
	Status  string   `json:"status"`
	Preview *Preview `json:"preview,omitempty"`
}

// readPreview resolves owner and note scope before returning a receipt or pending status.
func (app *HTTP) readPreview(w http.ResponseWriter, request *http.Request, user auth.User) {
	input := PreviewRequest{OwnerID: user.ID, NoteID: request.PathValue("id")}
	id := request.PathValue("preview")
	if !validPreviewID(id) {
		writeError(w, http.StatusBadRequest, "Invalid preview ID.")
		return
	}
	if _, err := app.notes.Find(request.Context(), input.OwnerID, input.NoteID); err != nil {
		report(w, err)
		return
	}
	preview, err := app.previews.Inspect(request.Context(), id)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "Preview service unavailable.")
		return
	}
	if preview == nil || preview.Request.OwnerID != input.OwnerID || preview.Request.NoteID != input.NoteID {
		writeError(w, http.StatusNotFound, "Preview not found.")
		return
	}
	reply(w, http.StatusOK, previewResponse{ID: id, Status: preview.Status, Preview: preview.Result})
}

// validPreviewID accepts a bounded decimal ID created by the Redis queue.
func validPreviewID(id string) bool {
	if len(id) == 0 || len(id) > 19 || id[0] == '0' {
		return false
	}
	for _, digit := range []byte(id) {
		if digit < '0' || digit > '9' {
			return false
		}
	}
	return true
}
