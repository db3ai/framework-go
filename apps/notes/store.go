// Package notes provides a small app backed by owned records in MariaDB.
package notes

import (
	"context"
	"database/sql"
	"errors"

	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/db/migrations"
)

// Note is the public representation of an owned note.
type Note struct {
	ID        string `json:"id"`
	Owner     string `json:"owner"`
	Title     string `json:"title"`
	Body      string `json:"body"`
	CreatedAt string `json:"createdAt"`
	UpdatedAt string `json:"updatedAt"`
}

var noteModel = defineNoteModel(auth.DefaultIdentityTable)

const noteSerializationModel = "notes.note"

// defineNoteModel binds the notes table to field-owned values and the configured account relation.
func defineNoteModel(identityTable string) *db.Model {
	owner := db.Text("owner", db.TextOptions{Column: "owner_id", Required: true, Max: 26})
	owner.Storage = migrations.SchemaColumn{SQLType: "char(26)", Charset: "ascii", Collation: "ascii_bin"}
	titleLimit, bodyLimit := 120, 20_000
	body := db.LongText("body", db.LongTextOptions{Required: true, MaxLength: &bodyLimit}).WithLabel("Note")
	// The original Notes migration owns this TEXT column. The request cap fits its UTF-8 capacity.
	body.Storage.SQLType = "text"
	model, err := db.DefineModel(db.ModelOptions{
		Table: "db3_go_notes", Primary: "id", Fillable: []string{"title", "body"}, LabelFields: []string{"title"},
		Indexes: []migrations.SchemaIndex{
			{Name: "owner_id", Columns: []string{"owner", "createdAt", "id"}},
		},
		ForeignKeys: []migrations.ForeignKey{
			{Column: "owner", TargetTable: identityTable, TargetColumn: "id", OnDelete: "CASCADE", LegacyUnnamed: true},
		},
		Fields: []db.Field{
			db.ULID("id", "id", true),
			owner,
			db.String("title", db.StringOptions{Required: true, MaxLength: &titleLimit}).WithLabel("Title"),
			body,
			db.TimestampWithOptions("createdAt", db.TimestampOptions{
				Column: "created_at", Required: true, Precision: 3, Datetime: true, Generation: db.CreationTime,
			}),
			db.TimestampWithOptions("updatedAt", db.TimestampOptions{
				Column: "updated_at", Required: true, Precision: 3, Datetime: true, Generation: db.ModificationTime,
			}),
		},
	})
	if err != nil {
		panic(err)
	}
	return model
}

// Store persists private notes using an application-owned pool.
type Store struct {
	pool   *sql.DB
	model  *db.Model
	schema migrations.Set
}

// New prepares a Notes store backed by the default Auth table.
func New(pool *sql.DB) *Store { return &Store{pool: pool, model: noteModel, schema: noteSchema} }

// newStore prepares the owned note records and schema for a table already validated by Auth.
func newStore(pool *sql.DB, identityTable string) (*Store, error) {
	if identityTable == auth.DefaultIdentityTable {
		return New(pool), nil
	}
	model := defineNoteModel(identityTable)
	set, err := migrations.Define("apps/notes", noteMigrations("`"+identityTable+"`"),
		modelTable(model), migrations.RequireTable(identityTable, "notes_view notes_lifecycle_stage"))
	if err != nil {
		return nil, err
	}
	return &Store{pool: pool, model: model, schema: set}, nil
}

// Create validates and inserts a note within the authenticated user's scope.
func (store *Store) Create(ctx context.Context, owner, title, body string) (Note, error) {
	record, err := store.model.New(store.pool)
	if err != nil {
		return Note{}, err
	}
	if err := record.Fill(map[string]any{"title": title, "body": body}); err != nil {
		return Note{}, err
	}
	if err := record.Set("owner", owner); err != nil {
		return Note{}, err
	}
	if err := record.Save(ctx); err != nil {
		return Note{}, err
	}
	return projectNote(record)
}

// Find returns the requested note only when it belongs to the authenticated user.
func (store *Store) Find(ctx context.Context, owner, id string) (Note, error) {
	record, err := store.findRecord(ctx, owner, id)
	if err != nil {
		return Note{}, err
	}
	return projectNote(record)
}

// findRecord loads the canonical note instance under the current account scope.
func (store *Store) findRecord(ctx context.Context, owner, id string) (*db.Record, error) {
	return store.owned(owner).Where("id", id).First(ctx)
}

// List returns one bounded page of the user's own records.
func (store *Store) List(ctx context.Context, owner string) ([]Note, error) {
	page, err := store.listPage(ctx, owner, noteListOptions{limit: notePageLimit})
	return page.Notes, err
}

// Count reads the total for one authorized owner independently of list paging.
func (store *Store) Count(ctx context.Context, owner string) (int64, error) {
	return store.owned(owner).Count(ctx)
}

// Patch changes only the supplied fields on an owned note.
func (store *Store) Patch(ctx context.Context, owner, id string, title, body *string) (Note, error) {
	if title == nil && body == nil {
		return Note{}, &db.FieldError{Field: "note", Code: "required"}
	}
	values := make(map[string]any, 2)
	if title != nil {
		values["title"] = *title
	}
	if body != nil {
		values["body"] = *body
	}
	var note Note
	err := store.mutateOwned(ctx, owner, id, func(query db.Query, record *db.Record) error {
		if err := record.Fill(values); err != nil {
			return err
		}
		if err := record.Save(ctx); err != nil {
			return err
		}
		stored, err := query.First(ctx)
		if err != nil {
			return err
		}
		note, err = projectNote(stored)
		return err
	})
	if err != nil {
		return Note{}, err
	}
	return note, nil
}

// Delete removes a note only within the user's own records.
func (store *Store) Delete(ctx context.Context, owner, id string) error {
	return store.mutateOwned(ctx, owner, id, func(_ db.Query, record *db.Record) error {
		return record.Delete(ctx)
	})
}

// mutateOwned keeps the ownership check and record mutation in the same transaction.
func (store *Store) mutateOwned(ctx context.Context, owner, id string, change func(db.Query, *db.Record) error) error {
	return db.Transaction(ctx, store.pool, func(tx *sql.Tx) error {
		query := store.model.Query(tx).Where("owner", owner).Where("id", id)
		record, err := query.ForUpdate().First(ctx)
		if err != nil {
			return err
		}
		return change(query, record)
	})
}

// owned scopes every Notes read and mutation to the authenticated owner.
func (store *Store) owned(owner string) db.Query {
	return store.model.Query(store.pool).Where("owner", owner)
}

// projectNote adapts field-owned output to the existing typed Notes response.
func projectNote(record *db.Record) (Note, error) {
	var note Note
	for _, field := range []struct {
		name string
		to   *string
	}{
		{"id", &note.ID}, {"owner", &note.Owner}, {"title", &note.Title}, {"body", &note.Body},
		{"createdAt", &note.CreatedAt}, {"updatedAt", &note.UpdatedAt},
	} {
		value, visible := record.Value(field.name)
		text, valid := value.(string)
		if !visible || !valid {
			return Note{}, errors.New("the note is missing a required display field")
		}
		*field.to = text
	}
	return note, nil
}

// IsMissing is useful at the HTTP boundary for uniform owned record failures.
func IsMissing(err error) bool { return errors.Is(err, sql.ErrNoRows) }
