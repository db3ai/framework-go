package notes

import (
	"context"
	"fmt"

	"github.com/db3ai/framework-go/ai"
	"github.com/db3ai/framework-go/apps"
	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/billing"
	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/flows"
	"github.com/db3ai/framework-go/inapp"
	"github.com/db3ai/framework-go/media"
	"github.com/db3ai/framework-go/notifications"
	"github.com/db3ai/framework-go/push"
	"github.com/db3ai/framework-go/queue"
	"github.com/db3ai/framework-go/scheduler"
)

// noteSchema preserves the default Notes migration history and owner relationship.
var noteSchema = migrations.MustDefine("apps/notes", noteMigrations(auth.DefaultIdentityTable),
	modelTable(noteModel), migrations.RequireTable(auth.DefaultIdentityTable, "notes_view notes_lifecycle_stage"))

// noteMigrations binds both owned records and app-owned account fields to the same validated identity table.
func noteMigrations(identityRelation string) []migrations.Migration {
	return []migrations.Migration{
		{
			ID: "20261211000000_initial", Phase: migrations.Expand, Up: []string{
				`CREATE TABLE IF NOT EXISTS db3_go_notes (
				id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
				owner_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
				title VARCHAR(120) CHARACTER SET utf8mb4 NOT NULL,
				body TEXT CHARACTER SET utf8mb4 NOT NULL,
				created_at DATETIME(3) NOT NULL,
				updated_at DATETIME(3) NOT NULL,
				INDEX (owner_id, created_at, id),
				FOREIGN KEY (owner_id) REFERENCES ` + identityRelation + `(id) ON DELETE CASCADE
			) ENGINE=InnoDB`,
			},
		},
		{
			ID: "20261213060500_notes_identity_fields", Phase: migrations.Expand, Up: []string{
				`ALTER TABLE ` + identityRelation + ` ADD COLUMN IF NOT EXISTS notes_view VARCHAR(4) NULL,
				ADD COLUMN IF NOT EXISTS notes_lifecycle_stage VARCHAR(32) NULL`,
			},
		},
	}
}

// attachmentSchema checks both foreign keys that coordinate row deletion and file ownership.
var attachmentSchema = migrations.MustDefine("apps/notes/attachments", []migrations.Migration{
	{
		ID: "20261211000000_initial", Phase: migrations.Expand, Up: []string{
			`CREATE TABLE IF NOT EXISTS db3_go_note_attachments (
				file_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
				note_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
				INDEX (note_id,file_id),
				FOREIGN KEY (note_id) REFERENCES db3_go_notes(id) ON DELETE RESTRICT,
				FOREIGN KEY (file_id) REFERENCES db3_go_media_files(id) ON DELETE CASCADE
			) ENGINE=InnoDB`,
		},
	},
}, modelTable(noteAttachmentModel))

// recoverySchema owns the admission cooldown used when delivering private recovery tokens.
var recoverySchema = migrations.MustDefine("apps/notes/recovery", []migrations.Migration{
	{
		ID: "20261211000000_initial", Phase: migrations.Expand, Up: []string{
			`CREATE TABLE IF NOT EXISTS notes_recovery_admissions (
				id CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
				next_at TIMESTAMP(3) NULL DEFAULT NULL,
				INDEX (next_at)
			) ENGINE=InnoDB`,
		},
	},
}, migrations.RequireTable("notes_recovery_admissions", "id next_at"))

// recoveryMailSchema stores only temporarily sealed provider requests alongside bounded delivery admissions.
var recoveryMailSchema = migrations.MustDefine("apps/notes/recovery-mail", []migrations.Migration{{
	ID: "20261212000200_recovery_mail", Phase: migrations.Expand, Up: []string{
		`CREATE TABLE IF NOT EXISTS notes_recovery_deliveries (
			id VARCHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
			deadline_at DATETIME(3) NOT NULL,
			sealed TEXT NULL,
			settled BOOLEAN NOT NULL DEFAULT 0,
			INDEX (deadline_at)
		) ENGINE=InnoDB`,
	},
}}, migrations.RequireTable("notes_recovery_deliveries", "id deadline_at sealed settled"))

// MigrationSets composes dependencies in creation order for the enabled Notes features.
func (app *HTTP) MigrationSets() []migrations.Set {
	sets := []migrations.Set{apps.Migrations(), app.users.Migrations(), queue.Migrations(), queue.JobRunHistoryMigrations(),
		scheduler.Migrations(), ai.Migrations(), billing.Migrations(), billing.CreditMigrations(), billing.InvoiceMigrations(),
		media.Migrations(), inapp.Migrations(), app.notes.schema, attachmentSchema, roomSchema, workspaceSchema,
		outputBudgetSchema, noteSearchSchema}
	if app.notifications != nil {
		sets = append(sets, notifications.Migrations())
	}
	if app.webPush != nil {
		sets = append(sets, push.Migrations())
	}
	if app.recovery != nil {
		sets = append(sets, recoverySchema)
		if app.recovery.mail != nil {
			sets = append(sets, recoveryMailSchema)
		}
	}
	if app.webhooks != nil {
		sets = append(sets, flows.Migrations())
	}
	if app.tableRelease != nil {
		sets = append(sets, app.tableRelease.Set)
	}
	return sets
}

// WithTableRelease admits file-designed models without claiming tables owned by another Notes service.
func (app *HTTP) WithTableRelease(release db.TableRelease) (*HTTP, error) {
	owned := make(map[string]bool)
	for _, set := range app.MigrationSets() {
		for _, name := range set.TableNames() {
			owned[name] = true
		}
	}
	for _, name := range release.Set.TableNames() {
		if owned[name] {
			return nil, fmt.Errorf("table design %s is already owned by a Notes service", name)
		}
	}
	configured := *app
	configured.tableRelease = &release
	return &configured, nil
}

// Migrate installs all enabled schemas through the same database lock and ledger.
func (app *HTTP) Migrate(ctx context.Context) error {
	if _, err := migrations.Apply(ctx, app.pool, migrations.Policy{}, app.MigrationSets()...); err != nil {
		return err
	}
	return app.WriteFieldSettings(ctx)
}

// WriteFieldSettings refreshes Cloud's metadata after the approved Notes migrations.
func (app *HTTP) WriteFieldSettings(ctx context.Context) error {
	models := []*db.Model{app.notes.model, noteAttachmentModel}
	if app.tableRelease != nil {
		models = append(models, app.tableRelease.Models...)
	}
	_, err := db.WriteFieldSettings(ctx, app.pool, models...)
	return err
}

// Migrate installs the Notes table after application Auth migrations.
func (store *Store) Migrate(ctx context.Context) error {
	if _, err := migrations.Apply(ctx, store.pool, migrations.Policy{}, store.schema); err != nil {
		return err
	}
	_, err := db.WriteFieldSettings(ctx, store.pool, store.model)
	return err
}

// RecordSchema collects the fields owned by one Notes migration set for offline generation.
func RecordSchema(owner string) (migrations.Snapshot, error) {
	return RecordSchemaForIdentity(owner, "")
}

// RecordSchemaForIdentity generates a Notes snapshot for the launcher's selected account model.
func RecordSchemaForIdentity(owner, identityTable string) (migrations.Snapshot, error) {
	switch owner {
	case "apps/notes":
		if identityTable == "" || identityTable == auth.DefaultIdentityTable {
			return db.ModelSnapshot(noteModel)
		}
		identity, err := auth.DefineIdentityModel(auth.IdentityModelOptions{Table: identityTable})
		if err != nil {
			return migrations.Snapshot{}, err
		}
		store, err := newStore(nil, identity.Table())
		if err != nil {
			return migrations.Snapshot{}, err
		}
		return db.ModelSnapshot(store.model)
	case "apps/notes/attachments":
		return db.ModelSnapshot(noteAttachmentModel)
	case db.TableDesignOwner:
		designs, err := db.NewFileTableDefinitionStore("db3/tables").Definitions()
		if err != nil {
			return migrations.Snapshot{}, err
		}
		return db.TableSchema(designs)
	default:
		return migrations.Snapshot{}, fmt.Errorf("unknown Notes record migration owner %q", owner)
	}
}

// modelTable binds the explicit migration owner to its model's required live schema.
func modelTable(model *db.Model) migrations.Table {
	snapshot, err := db.ModelSnapshot(model)
	if err != nil {
		panic(err)
	}
	tables, err := snapshot.Requirements()
	if err != nil {
		panic(err)
	}
	return tables[0]
}
