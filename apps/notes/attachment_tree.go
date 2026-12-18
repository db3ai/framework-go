package notes

import (
	"database/sql"
	"errors"
	"net/http"

	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/media"
)

// attachmentTree lists only the current note's browser placements and adopted files.
func (app *HTTP) attachmentTree(w http.ResponseWriter, request *http.Request, user auth.User) {
	ctx := request.Context()
	note, err := app.notes.Find(ctx, user.ID, request.PathValue("id"))
	if err != nil {
		report(w, err)
		return
	}
	if app.media == nil {
		writeError(w, http.StatusServiceUnavailable, "Attachment storage is unavailable.")
		return
	}
	w.Header().Set("Cache-Control", "private, no-store")
	library, err := app.media.FindLibrary(ctx, attachmentScope, note.ID, attachmentKey)
	if errors.Is(err, sql.ErrNoRows) {
		reply(w, http.StatusOK, map[string][]media.Item{"items": {}})
		return
	}
	if err != nil {
		reportAttachment(w, err)
		return
	}
	items, err := app.media.Items(ctx, library)
	if err != nil {
		reportAttachment(w, err)
		return
	}
	rows, err := app.pool.QueryContext(ctx, "SELECT file_id FROM db3_go_note_attachments WHERE note_id=?", note.ID)
	if err != nil {
		report(w, err)
		return
	}
	defer rows.Close()
	adopted := make(map[string]bool)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			report(w, err)
			return
		}
		adopted[id] = true
	}
	if err := rows.Err(); err != nil {
		report(w, err)
		return
	}
	visible := items[:0]
	for _, item := range items {
		if item.FileID == nil || adopted[*item.FileID] {
			visible = append(visible, item)
		}
	}
	reply(w, http.StatusOK, map[string][]media.Item{"items": visible})
}

// placeAttachment places one adopted file after checking the note and exact attachment scope.
func (app *HTTP) placeAttachment(w http.ResponseWriter, request *http.Request, user auth.User) {
	ctx := request.Context()
	note, err := app.notes.Find(ctx, user.ID, request.PathValue("id"))
	if err != nil {
		report(w, err)
		return
	}
	if app.media == nil {
		writeError(w, http.StatusServiceUnavailable, "Attachment storage is unavailable.")
		return
	}
	fileID := request.PathValue("fileId")
	if !db.ValidID(fileID) {
		writeError(w, http.StatusBadRequest, "Check the supplied fields and their length limits.")
		return
	}
	library, err := app.adoptedLibrary(ctx, note.ID, fileID)
	if err != nil {
		reportAttachment(w, err)
		return
	}
	var input *media.PlacementOptions
	if !readJSON(w, request, &input, 16<<10) || input == nil {
		writeError(w, http.StatusBadRequest, "Invalid attachment placement.")
		return
	}
	item, err := app.media.AttachFile(ctx, library, fileID, *input)
	if errors.Is(err, media.ErrInvalidPlacement) || errors.Is(err, media.ErrFolderConflict) {
		writeError(w, http.StatusBadRequest, "Invalid attachment placement.")
		return
	}
	if err != nil {
		reportAttachment(w, err)
		return
	}
	w.Header().Set("Cache-Control", "private, no-store")
	reply(w, http.StatusCreated, map[string]media.Item{"item": item})
}
