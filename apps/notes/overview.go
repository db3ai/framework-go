package notes

import (
	"context"
	"database/sql"
	"net/http"

	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/db"
)

var noteOverviewProjection = defineNoteOverview()

// defineNoteOverview reuses the note and file identifier fields for the public joined result.
func defineNoteOverview() *db.Projection {
	fields := noteModel.ProjectionFields(db.ModelProjectionOptions{
		Fields:  []string{"id", "title", "createdAt"},
		Aliases: map[string]string{"createdAt": "note_created_at"},
	})
	fileID, err := noteAttachmentModel.ProjectionField("fileId")
	if err != nil {
		panic(err)
	}
	fileID.Name = "attachmentId"
	fileID.Alias = "attachment_id"
	fields = append(fields, fileID, db.ProjectionField{
		Field: db.Text("attachmentName", db.TextOptions{Column: "attachment_name"}),
	})
	projection, err := db.DefineProjection(fields...)
	if err != nil {
		panic(err)
	}
	return projection
}

// overview serves lightweight note metadata scoped to the viewer.
func (app *HTTP) overview(w http.ResponseWriter, request *http.Request, user auth.User) {
	result, err := app.notes.overview(request.Context(), user.ID, request.PathValue("id"))
	if err != nil {
		report(w, err)
		return
	}
	reply(w, http.StatusOK, map[string]db.ProjectedRow{"overview": result})
}

// overview finds the highest-id ready attachment in the note's library in the same SQL snapshot.
func (store *Store) overview(ctx context.Context, owner, id string) (db.ProjectedRow, error) {
	rows, err := store.pool.QueryContext(ctx, `SELECT n.id,n.title,n.created_at AS note_created_at,
		f.id AS attachment_id,f.name AS attachment_name
		FROM db3_go_notes n
		LEFT JOIN db3_go_media_files f ON f.id=(
			SELECT file.id FROM db3_go_note_attachments a
			JOIN db3_go_media_files file ON file.id=a.file_id AND file.status='ready'
			JOIN db3_go_media_libraries l ON l.id=file.library_id
			WHERE a.note_id=? AND l.scope_type=? AND l.scope_id=? AND l.library_key=?
			ORDER BY file.id DESC LIMIT 1
		)
		WHERE n.id=? AND n.owner_id=?`, id, attachmentScope, id, attachmentKey, id, owner)
	if err != nil {
		return db.ProjectedRow{}, err
	}
	defer rows.Close()
	if rows.Next() {
		return noteOverviewProjection.Scan(rows)
	}
	if err := rows.Err(); err != nil {
		return db.ProjectedRow{}, err
	}
	return db.ProjectedRow{}, sql.ErrNoRows
}
