package notes

import "github.com/db3ai/framework-go/db"

// ConsoleModels exposes the same field-owned Notes models used by the host's services.
func (app *HTTP) ConsoleModels() map[string]*db.Model {
	return map[string]*db.Model{"Note": app.notes.model, "NoteAttachment": noteAttachmentModel}
}
