package notes

import (
	"context"
	"net/http"

	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/db"
)

// notesIdentity binds example account fields to the real password and provider registration paths.
func notesIdentity(users *auth.Service, table string) (*auth.Service, error) {
	model, err := auth.DefineIdentityModel(auth.IdentityModelOptions{
		Table: table,
		Fields: []db.Field{
			db.Text("noteView", db.TextOptions{Column: "notes_view", Max: 4}),
			db.Text("lifecycleStage", db.TextOptions{Column: "notes_lifecycle_stage", Max: 32}).Hidden(),
		},
		BeforeCreate: initializeNotesIdentity,
	})
	if err != nil {
		return nil, err
	}
	return users.WithIdentityModel(model)
}

// initializeNotesIdentity writes the first lifecycle stage only on new accounts.
func initializeNotesIdentity(_ context.Context, _ auth.User, record *db.Record) error {
	return record.Set("lifecycleStage", "account_created")
}

// accountPreferences reads or saves the current account's Notes view preference.
func (app *HTTP) accountPreferences(w http.ResponseWriter, request *http.Request, user auth.User) {
	record, err := app.users.IdentityRecord(request.Context(), user.ID)
	if err != nil {
		report(w, err)
		return
	}
	if request.Method == http.MethodPost {
		var input struct {
			NoteView string `json:"noteView"`
		}
		if !readJSON(w, request, &input, 32<<10) || (input.NoteView != "list" && input.NoteView != "grid") {
			writeError(w, http.StatusBadRequest, "Choose list or grid for the Notes view.")
			return
		}
		if err := record.Set("noteView", input.NoteView); err != nil {
			report(w, err)
			return
		}
		if err := record.Save(request.Context()); err != nil {
			report(w, err)
			return
		}
	}
	view := "list"
	if value, _ := record.Value("noteView"); value == "grid" {
		view = "grid"
	}
	reply(w, http.StatusOK, map[string]any{"preferences": map[string]string{"noteView": view}})
}
