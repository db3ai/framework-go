package notes

import (
	"bytes"
	"errors"
	"net/http"

	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/media"
	"github.com/db3ai/framework-go/network"
)

// ConfigureBrowserCapture installs a trusted local worker and an optional exact source origin.
func (app *HTTP) ConfigureBrowserCapture(worker, token, origin string) error {
	capture, err := network.NewBrowserCapture(worker, token, origin)
	if err != nil {
		return err
	}
	app.browserCapture = capture
	return nil
}

// capturePageAttachment adopts a bounded PNG into a note owned by the signed-in account.
func (app *HTTP) capturePageAttachment(w http.ResponseWriter, request *http.Request, user auth.User) {
	ctx := request.Context()
	noteID := request.PathValue("id")
	if _, err := app.notes.Find(ctx, user.ID, noteID); err != nil {
		report(w, err)
		return
	}
	var input struct {
		URL string `json:"url"`
	}
	if !readJSON(w, request, &input, 4_096) || input.URL == "" {
		importFailure(w, 400, "invalid_capture", "Supply one HTTP or HTTPS page URL.")
		return
	}
	if app.browserCapture == nil || app.media == nil {
		importFailure(w, 503, "capture_unavailable", "Page capture is unavailable.")
		return
	}
	png, err := app.browserCapture.Capture(ctx, input.URL, app.attachmentMaxBytes)
	if err != nil {
		replyCaptureFailure(w, err)
		return
	}
	if _, err := app.notes.Find(ctx, user.ID, noteID); err != nil {
		report(w, err)
		return
	}
	file, err := app.storeNoteAttachment(ctx, noteID, "page-capture.png", "image/png", bytes.NewReader(png), user.ID)
	if err != nil {
		if mysqlCode(err, 1452) {
			writeError(w, 404, "Note not found.")
			return
		}
		report(w, err)
		return
	}
	reply(w, http.StatusCreated, map[string]media.File{"attachment": file})
}

// replyCaptureFailure exposes only the portable error and keeps worker diagnostics private.
func replyCaptureFailure(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, network.ErrInvalidURL):
		importFailure(w, 400, "invalid_capture", "Supply one HTTP or HTTPS page URL.")
	case errors.Is(err, network.ErrDestinationDenied):
		importFailure(w, 400, "capture_destination", "The page is outside the capture destination policy.")
	case errors.Is(err, network.ErrBodyLimit):
		importFailure(w, 413, "capture_too_large", "The screenshot exceeds the attachment limit.")
	case errors.Is(err, network.ErrTimeout):
		importFailure(w, 504, "capture_timeout", "The page did not finish capturing in time.")
	default:
		importFailure(w, 502, "capture_unavailable", "The page could not be captured.")
	}
}
