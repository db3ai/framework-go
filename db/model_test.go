package db_test

import (
	"testing"

	"github.com/db3ai/framework-go/db"
)

// TestModelRejectsAmbiguousSchema checks that query identifiers and request scope come from one validated model.
func TestModelRejectsAmbiguousSchema(t *testing.T) {
	id := db.ULID("id", "id", true)
	marker := db.Timestamp("deletedAt", "deleted_at", false, db.ManualTime)
	for _, test := range []struct {
		name    string
		options db.ModelOptions
	}{
		{
			name:    "table identifier with a separator",
			options: db.ModelOptions{Table: "notes archive", Primary: "id", Fields: []db.Field{id}},
		},
		{
			name: "two fields claim the same SQL column",
			options: db.ModelOptions{
				Table: "notes", Primary: "id",
				Fields: []db.Field{id, db.Text("duplicate", db.TextOptions{Column: "ID"})},
			},
		},
		{
			name:    "request filling includes the primary field",
			options: db.ModelOptions{Table: "notes", Primary: "id", Fields: []db.Field{id}, Fillable: []string{"id"}},
		},
		{
			name: "request filling includes the deletion marker",
			options: db.ModelOptions{
				Table: "notes", Primary: "id", Fields: []db.Field{id, marker},
				Fillable: []string{"deletedAt"}, SoftDelete: "deletedAt",
			},
		},
		{
			name: "deletion marker is a generated timestamp",
			options: db.ModelOptions{
				Table: "notes", Primary: "id", SoftDelete: "deletedAt",
				Fields: []db.Field{id, db.Timestamp("deletedAt", "deleted_at", false, db.ModificationTime)},
			},
		},
		{
			name: "link without a target definition",
			options: db.ModelOptions{
				Table: "notes", Primary: "id", Fields: []db.Field{id, db.Link("author", nil, db.LinkOptions{})},
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := db.DefineModel(test.options); err == nil {
				t.Fatal("ambiguous model definition was accepted")
			}
		})
	}
}
