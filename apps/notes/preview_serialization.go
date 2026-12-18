package notes

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/serialization"
)

const previewRequestType = "notes.preview.request"

type previewInput struct {
	owner string
	note  *db.Record
}

// newPreviewInput reconstructs a request with its current record and original owner scope.
func newPreviewInput(state any) (*previewInput, error) {
	object, _ := state.(map[string]any)
	owner, _ := object["ownerId"].(string)
	note, _ := object["note"].(*db.Record)
	if len(object) != 2 || !db.ValidID(owner) || note == nil {
		return nil, ErrInvalidPreview
	}
	return &previewInput{owner: owner, note: note}, nil
}

// ConstructorState exports the durable owner and model reference.
func (input *previewInput) ConstructorState() (any, error) {
	return map[string]any{"ownerId": input.owner, "note": input.note}, nil
}

// newPreviewSerializer shares the same registry in the dispatch and worker roles.
func newPreviewSerializer(model *db.Model) (*serialization.Serializer, error) {
	serializer := new(serialization.Serializer)
	if err := serialization.Register(&serializer.Registry, previewRequestType, newPreviewInput); err != nil {
		return nil, err
	}
	if err := serializer.Registry.RegisterModel(noteSerializationModel, model); err != nil {
		return nil, err
	}
	return serializer, nil
}

// serializePreview records only the authorized scope and registered model identity.
func (app *HTTP) serializePreview(owner string, note *db.Record) (json.RawMessage, error) {
	request, err := newPreviewInput(map[string]any{"ownerId": owner, "note": note})
	if err != nil {
		return nil, err
	}
	envelope, err := app.previewSerializer.Serialize(request)
	if err != nil {
		return nil, err
	}
	return json.Marshal(envelope)
}

// previewNote checks a restored row's current ownership and continues reading older queued jobs.
func (app *HTTP) previewNote(ctx context.Context, payload PreviewRequest) (Note, error) {
	if payload.Envelope == nil {
		return app.notes.Find(ctx, payload.OwnerID, payload.NoteID)
	}
	root, err := app.previewSerializer.Deserialize(ctx, payload.Envelope, app.pool)
	if err != nil {
		var failure *serialization.Error
		if errors.As(err, &failure) && (failure.Code == "active_record_restore_failed" || failure.Code == "active_record_not_found") {
			return Note{}, err
		}
		return Note{}, ErrInvalidPreview
	}
	input, ok := root.(*previewInput)
	if !ok || input.owner != payload.OwnerID || input.note.Key() != payload.NoteID {
		return Note{}, ErrInvalidPreview
	}
	owner, _ := input.note.Value("owner")
	if owner != payload.OwnerID {
		return Note{}, sql.ErrNoRows
	}
	return projectNote(input.note)
}
