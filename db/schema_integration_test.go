package db_test

import (
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/internal/testdb"
)

type generatedNote struct {
	ID, Title string
}

type generationFixture struct {
	Version             int
	Table               string
	InitialTitleLength  int
	ExpandedTitleLength int
	EditorNoteLength    int
	StatusLength        int
	StatusDefault       string
	Existing            generatedNote
	OlderWriter         generatedNote
}

// TestSharedGeneratedSchema runs the shared evolution case from Go field definitions to real SQL.
func TestSharedGeneratedSchema(t *testing.T) {
	fixture := readGenerationFixture(t)
	pool := testdb.Open(t, "generated_schema")
	ctx := t.Context()
	old := noteSchemaModel(t, fixture, false, false)
	next := noteSchemaModel(t, fixture, true, false)
	oldSchema, err := db.ModelSnapshot(old)
	schemaOK(t, err)
	nextSchema, err := db.ModelSnapshot(next)
	schemaOK(t, err)
	empty, err := migrations.NewSnapshot()
	schemaOK(t, err)
	initial := generateSchemaMigration(t, empty, oldSchema, "20261211000001_initial")
	schemaOK(t, runSchemaMigration(pool, t, oldSchema, initial))
	insertOldSchemaNote(t, old, pool, fixture.Existing)

	blockedModel := noteSchemaModel(t, fixture, true, true)
	blockedSchema, err := db.ModelSnapshot(blockedModel)
	schemaOK(t, err)
	review, err := migrations.PlanSchema(oldSchema, blockedSchema, migrations.SchemaOptions{})
	schemaOK(t, err)
	report := review.Report()
	if !slices.ContainsFunc(report.Blocked, func(change migrations.SchemaChange) bool {
		return change.Operation == "add_column" && change.Object == "required_label"
	}) {
		t.Fatalf("required data change was not blocked: %+v", report)
	}
	report.Blocked = nil
	if _, err := review.Statements(); err == nil {
		t.Fatal("editing a review report allowed SQL from the partially blocked plan")
	}
	var required int
	schemaOK(t, pool.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? AND COLUMN_NAME='required_label'`, fixture.Table).Scan(&required))
	if required != 0 {
		t.Fatal("planning modified the live database")
	}

	expansion := generateSchemaMigration(t, oldSchema, nextSchema, "20261211000002_expand")
	schemaOK(t, runSchemaMigration(pool, t, nextSchema, initial, expansion))
	oldTables, err := oldSchema.Requirements()
	schemaOK(t, err)
	oldSet, err := migrations.Define("schema/fixture", []migrations.Migration{initial}, oldTables...)
	schemaOK(t, err)
	schemaOK(t, migrations.Check(ctx, pool, oldSet))
	insertOldSchemaNote(t, old, pool, fixture.OlderWriter)
	for _, value := range []generatedNote{fixture.Existing, fixture.OlderWriter} {
		record, err := next.Query(pool).Where("id", value.ID).First(ctx)
		schemaOK(t, err)
		assertRecordValue(t, record, "title", value.Title)
		assertRecordValue(t, record, "reviewStatus", fixture.StatusDefault)
		assertRecordValue(t, record, "editorNote", nil)
	}
	unwritten, err := next.New(pool)
	schemaOK(t, err)
	assertRecordValue(t, unwritten, "reviewStatus", fixture.StatusDefault)
	var width int
	schemaOK(t, pool.QueryRowContext(ctx, `SELECT CHARACTER_MAXIMUM_LENGTH FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? AND COLUMN_NAME='title'`, fixture.Table).Scan(&width))
	if width != fixture.ExpandedTitleLength {
		t.Fatalf("stored title width was %d", width)
	}

	assertGeneratedDrift(t, pool, nextSchema, fixture.StatusDefault, initial, expansion)
}

// TestGeneratedLinkedSchema exercises ordered creation and explicitly authorized removal of related tables.
func TestGeneratedLinkedSchema(t *testing.T) {
	pool := testdb.Open(t, "generated_links")
	ctx := t.Context()
	parent, err := db.DefineModel(db.ModelOptions{
		Table: "parent_records", Primary: "id", Fields: []db.Field{db.ULID("id", "id", true)},
	})
	schemaOK(t, err)
	child, err := db.DefineModel(db.ModelOptions{
		Table: "child_records", Primary: "id", Fields: []db.Field{
			db.ULID("id", "id", true),
			db.Link("parent", func() *db.Model { return parent }, db.LinkOptions{Required: true, OnDelete: "CASCADE"}),
		},
	})
	schemaOK(t, err)
	initial, err := migrations.NewSnapshot()
	schemaOK(t, err)
	next, err := db.ModelSnapshot(parent, child)
	schemaOK(t, err)
	ordered, err := db.ModelSnapshot(child, parent)
	schemaOK(t, err)
	hash, err := next.Hash()
	schemaOK(t, err)
	other, err := ordered.Hash()
	schemaOK(t, err)
	if hash != other {
		t.Fatal("manifest enumeration changed the snapshot identity")
	}
	migration := generateSchemaMigration(t, initial, next, "20261211000001_create_links")
	schemaOK(t, runSchemaMigration(pool, t, next, migration))
	p, err := parent.New(pool)
	schemaOK(t, err)
	c, err := child.New(pool)
	schemaOK(t, err)
	schemaOK(t, c.Set("parent", requiredDisplay(t, p, "id")))
	if err := c.Save(ctx); err == nil {
		t.Fatal("the generated foreign key accepted a missing target")
	}
	schemaOK(t, p.Save(ctx))
	schemaOK(t, c.Save(ctx))
	schemaOK(t, p.Delete(ctx))
	count, err := child.Query(pool).Count(ctx)
	schemaOK(t, err)
	if count != 0 {
		t.Fatal("the generated deletion rule lost its cascade")
	}
	blocked, err := migrations.PlanSchema(next, initial, migrations.SchemaOptions{})
	schemaOK(t, err)
	if _, err := blocked.Statements(); err == nil {
		t.Fatal("automatic generation allowed unreviewed table removal")
	}
	reviewed, err := migrations.PlanSchema(next, initial, migrations.SchemaOptions{AllowDestructive: true})
	schemaOK(t, err)
	drop, err := reviewed.Migration("20261211000002_remove_links")
	schemaOK(t, err)
	if drop.Phase != migrations.Contract {
		t.Fatal("a generated removal must require contract permission")
	}
	release, err := migrations.Define("schema/fixture", []migrations.Migration{migration, drop})
	schemaOK(t, err)
	if _, err := migrations.Apply(ctx, pool, migrations.Policy{}, release); !errors.Is(err, migrations.ErrContract) {
		t.Fatalf("expected explicit permission for the generated removal: %v", err)
	}
	_, err = migrations.Apply(ctx, pool, migrations.Policy{AllowContract: true}, release)
	schemaOK(t, err)
	var remaining int
	schemaOK(t, pool.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.TABLES
		WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME IN ('parent_records','child_records')`).Scan(&remaining))
	if remaining != 0 {
		t.Fatal("related tables survived the reviewed removal")
	}
}

// readGenerationFixture loads the same fields and expected row values used in the other editions.
func readGenerationFixture(t *testing.T) generationFixture {
	t.Helper()
	dir := os.Getenv("DB3_CONTRACTS_DIR")
	if dir == "" {
		t.Skip("set DB3_CONTRACTS_DIR for the shared generation case")
	}
	raw, err := os.ReadFile(filepath.Join(dir, "fixtures", "schema-generation-v1.json"))
	schemaOK(t, err)
	var fixture generationFixture
	schemaOK(t, json.Unmarshal(raw, &fixture))
	if fixture.Version != 1 || fixture.Table != "portable_generated_notes" {
		t.Fatal("unsupported schema generation fixture")
	}
	return fixture
}

// noteSchemaModel describes one release with logical fields mapped to physical storage.
func noteSchemaModel(t *testing.T, fixture generationFixture, expanded, blocked bool) *db.Model {
	t.Helper()
	length := fixture.InitialTitleLength
	if expanded {
		length = fixture.ExpandedTitleLength
	}
	options := db.ModelOptions{
		Table: fixture.Table, Primary: "id",
		Fields: []db.Field{db.ULID("id", "id", false), db.Text("title", db.TextOptions{Required: true, Max: length})},
	}
	if expanded {
		options.Fields = append(options.Fields,
			db.Text("editorNote", db.TextOptions{Column: "editor_note", Max: fixture.EditorNoteLength}),
			db.Text("reviewStatus", db.TextOptions{Column: "review_status", Required: true, Max: fixture.StatusLength, Default: &fixture.StatusDefault}),
		)
		options.Indexes = []migrations.SchemaIndex{{Name: "notes_editor_index", Columns: []string{"editorNote"}}}
	}
	if blocked {
		options.Fields = append(options.Fields, db.Text("requiredLabel", db.TextOptions{Column: "required_label", Required: true, Max: 80}))
	}
	result, err := db.DefineModel(options)
	schemaOK(t, err)
	return result
}

// generateSchemaMigration freezes the accepted model plan with a stable migration ID.
func generateSchemaMigration(t *testing.T, previous, next migrations.Snapshot, id string) migrations.Migration {
	t.Helper()
	plan, err := migrations.PlanSchema(previous, next, migrations.SchemaOptions{})
	schemaOK(t, err)
	step, err := plan.Migration(id)
	schemaOK(t, err)
	if step.Phase != migrations.Expand {
		t.Fatalf("expected a compatible expansion, got %s", step.Phase)
	}
	return step
}

// runSchemaMigration composes generated assets with their desired live schema requirements.
func runSchemaMigration(pool *sql.DB, t *testing.T, next migrations.Snapshot, steps ...migrations.Migration) error {
	t.Helper()
	tables, err := next.Requirements()
	schemaOK(t, err)
	manifest, err := migrations.Define("schema/fixture", steps, tables...)
	schemaOK(t, err)
	_, err = migrations.Apply(t.Context(), pool, migrations.Policy{}, manifest)
	return err
}

// insertOldSchemaNote writes a record with the earlier model's columns through the normal save method.
func insertOldSchemaNote(t *testing.T, model *db.Model, pool *sql.DB, value generatedNote) {
	t.Helper()
	record, err := model.New(pool)
	schemaOK(t, err)
	schemaOK(t, record.Set("id", value.ID))
	schemaOK(t, record.Set("title", value.Title))
	schemaOK(t, record.Save(t.Context()))
}

// assertGeneratedDrift checks that metadata admission detects type/default and index changes.
func assertGeneratedDrift(t *testing.T, pool *sql.DB, desired migrations.Snapshot, fallback string, steps ...migrations.Migration) {
	t.Helper()
	ctx := t.Context()
	tables, err := desired.Requirements()
	schemaOK(t, err)
	manifest, err := migrations.Define("schema/fixture", steps, tables...)
	schemaOK(t, err)
	for _, pair := range [][2]string{
		{"ALTER TABLE portable_generated_notes RENAME INDEX notes_editor_index TO other_index", "ALTER TABLE portable_generated_notes RENAME INDEX other_index TO notes_editor_index"},
		{"ALTER TABLE portable_generated_notes ALTER COLUMN review_status SET DEFAULT 'changed'", "ALTER TABLE portable_generated_notes ALTER COLUMN review_status SET DEFAULT 0x" + hex.EncodeToString([]byte(fallback))},
		{"ALTER TABLE portable_generated_notes MODIFY COLUMN title LONGTEXT CHARACTER SET utf8mb4 NOT NULL", "ALTER TABLE portable_generated_notes MODIFY COLUMN title " + desiredTitleType(desired) + " CHARACTER SET utf8mb4 NOT NULL"},
	} {
		_, err := pool.ExecContext(ctx, pair[0])
		schemaOK(t, err)
		if err := migrations.Check(ctx, pool, manifest); !errors.Is(err, migrations.ErrSchema) {
			t.Fatalf("expected the model check to refuse drift: %v", err)
		}
		_, err = pool.ExecContext(ctx, pair[1])
		schemaOK(t, err)
		schemaOK(t, migrations.Check(ctx, pool, manifest))
	}
}

// desiredTitleType returns the fixture's declared title storage type for restoring its disposable table.
func desiredTitleType(desired migrations.Snapshot) string {
	for _, column := range desired.Tables[0].Columns {
		if column.Name == "title" {
			return column.SQLType
		}
	}
	panic("missing title definition in generated schema fixture")
}

// schemaOK fails before an integration test uses an invalid result.
func schemaOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
