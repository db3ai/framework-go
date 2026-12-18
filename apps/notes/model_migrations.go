package notes

import (
	_ "embed"
	"path/filepath"

	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/db/migrations"
)

// noteModelBaseline records the schema established by the original authored migrations.
//
//go:embed schema.snapshot.json
var noteModelBaseline []byte

// NoteModelMigrations binds the compiled model to its older authored schema and the project's generated history.
func NoteModelMigrations(directory, identityTable string) (migrations.ModelMigrationSource, migrations.Snapshot, error) {
	if identityTable == "" {
		identityTable = auth.DefaultIdentityTable
	}
	desired, err := RecordSchemaForIdentity("apps/notes", identityTable)
	if err != nil {
		return migrations.ModelMigrationSource{}, migrations.Snapshot{}, err
	}
	baseline, err := migrations.ParseSnapshot(noteModelBaseline)
	if err != nil {
		return migrations.ModelMigrationSource{}, migrations.Snapshot{}, err
	}
	relation := identityTable
	if identityTable != auth.DefaultIdentityTable {
		relation = "`" + identityTable + "`"
		// The identity table is chosen before first installation and also binds the original owner link.
		for index, link := range baseline.Tables[0].ForeignKeys {
			if link.Column == "owner_id" {
				for _, current := range desired.Tables[0].ForeignKeys {
					if current.Column == link.Column && current.TargetTable == identityTable {
						baseline.Tables[0].ForeignKeys[index] = current
					}
				}
			}
		}
	}
	return migrations.ModelMigrationSource{
		Directory: filepath.Join(directory, "db3", "model-migrations"),
		Owner:     "apps/notes", Baseline: baseline, Authored: noteMigrations(relation),
	}, desired, nil
}

// WithModelMigrations uses the compiled Notes model and its reviewed migrations for release and runtime admission.
func (app *HTTP) WithModelMigrations(directory string) (*HTTP, error) {
	identity := app.users.IdentityTable()
	source, desired, err := NoteModelMigrations(directory, identity)
	if err != nil {
		return nil, err
	}
	set, err := source.Release(desired, migrations.RequireTable(identity, "notes_view notes_lifecycle_stage"))
	if err != nil {
		return nil, err
	}
	configured, store := *app, *app.notes
	store.schema = set
	configured.notes = &store
	return &configured, nil
}

// MigrationBaseline binds the Notes owner to its modeled table and the account columns the owner installs.
func (app *HTTP) MigrationBaseline() (migrations.Baseline, error) {
	identity := app.users.IdentityTable()
	model, err := RecordSchemaForIdentity("apps/notes", identity)
	if err != nil {
		return migrations.Baseline{}, err
	}
	snapshot, err := model.Inspection()
	if err != nil {
		return migrations.Baseline{}, err
	}
	snapshot.Tables = append(snapshot.Tables, migrations.InspectionTable{
		Name: identity,
		Columns: []migrations.InspectionColumn{
			{Name: "notes_view", Type: "varchar(4)", Nullable: true},
			{Name: "notes_lifecycle_stage", Type: "varchar(32)", Nullable: true},
		},
	})
	return migrations.Baseline{Owner: "apps/notes", Snapshot: snapshot, OwnedTables: []string{"db3_go_notes"}}, nil
}
