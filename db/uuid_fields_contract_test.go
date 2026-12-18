package db_test

import (
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/validation"
)

type uuidWorkspaceFixture struct {
	Version          int
	GeneratedPattern string
	Workspace        struct{ Name, Renamed, ImportedName, ImportedID string }
	Run              struct{ Name, ExternalID, ExternalInput string }
	Defaults         struct{ Literal, Factory string }
	Legacy           struct{ Name, ID, ExternalID, StrictID string }
	Rejected         []struct {
		Field, Code string
		Input       any
	}
}

// TestInteroperableUUIDFields exercises textual keys and links against the shared database.
func TestInteroperableUUIDFields(t *testing.T) {
	pool := modelFieldContractDB(t, "DB3_TEST_UUID_FIELDS_URL", "db3_uuid_")
	data, err := os.ReadFile(filepath.Join(os.Getenv("DB3_CONTRACTS_DIR"), "fixtures", "uuid-fields-v1.json"))
	schemaOK(t, err)
	var fixture uuidWorkspaceFixture
	schemaOK(t, json.Unmarshal(data, &fixture))
	if fixture.Version != 1 {
		t.Fatal("invalid UUID field fixture")
	}
	generated := regexp.MustCompile(fixture.GeneratedPattern)
	switch os.Getenv("DB3_TEST_UUID_FIELDS_PHASE") {
	case "write":
		writeUUIDWorkspaces(t, pool, fixture, generated)
	case "read":
		readUUIDWorkspaces(t, pool, fixture, generated)
	default:
		t.Fatal("select the write or read phase")
	}
}

// uuidWorkspaceModels defines the same workspace and linked run over a producer's tables.
func uuidWorkspaceModels(t *testing.T, edition string, fixture uuidWorkspaceFixture) (*db.Model, *db.Model) {
	t.Helper()
	workspace, err := db.DefineModel(db.ModelOptions{
		Table: "db3_uuid_workspaces_" + edition, Primary: "id",
		Fields: []db.Field{
			db.CharUUID("id", db.CharUUIDOptions{Column: "workspace_key", Required: true, GenerateV4: true}),
			db.Text("name", db.TextOptions{Required: true, Max: 64}),
		},
		Indexes: []migrations.SchemaIndex{{Name: "workspace_name_unique", Columns: []string{"name"}, Unique: true}},
	})
	schemaOK(t, err)
	run, err := db.DefineModel(db.ModelOptions{
		Table: "db3_uuid_runs_" + edition, Primary: "id", Fillable: []string{"externalId"},
		Fields: []db.Field{
			db.CharUUID("id", db.CharUUIDOptions{Required: true, GenerateV4: true}),
			db.Text("name", db.TextOptions{Required: true, Max: 64}),
			db.CharUUID("workspaceKey", db.CharUUIDOptions{Column: "source_workspace_key", Required: true}),
			db.Link("workspace", func() *db.Model { return workspace }, db.LinkOptions{Column: "workspace_ref", Required: true}),
			db.CharUUID("externalId", db.CharUUIDOptions{Column: "external_id", Length: 40}),
			db.CharUUID("strictId", db.CharUUIDOptions{Column: "strict_id", Length: 40, MaxLength: 40, PreserveWhitespace: true}),
			db.CharUUID("correlation", db.CharUUIDOptions{Column: "correlation_id", Default: &fixture.Defaults.Literal}),
			db.CharUUID("session", db.CharUUIDOptions{Column: "session_id", DefaultFactory: func() string { return fixture.Defaults.Factory }}),
		},
		Indexes: []migrations.SchemaIndex{
			{Name: "run_name_unique", Columns: []string{"name"}, Unique: true},
			{Name: "source_workspace_lookup", Columns: []string{"workspaceKey"}},
		},
	})
	schemaOK(t, err)
	return workspace, run
}

// writeUUIDWorkspaces creates mapped UUID keys, reuses them, and validates invalid writes.
func writeUUIDWorkspaces(t *testing.T, pool *sql.DB, fixture uuidWorkspaceFixture, generated *regexp.Regexp) {
	t.Helper()
	ctx := t.Context()
	workspace, runs := uuidWorkspaceModels(t, "go", fixture)
	empty, err := migrations.NewSnapshot()
	schemaOK(t, err)
	snapshot, err := db.ModelSnapshot(workspace, runs)
	schemaOK(t, err)
	step := generateSchemaMigration(t, empty, snapshot, "20261214000301_review_workspace_uuids")
	schemaOK(t, runSchemaMigration(pool, t, snapshot, step))
	first, err := workspace.New(pool)
	schemaOK(t, err)
	generatedID := uuidRecordText(t, first, "id")
	other, err := workspace.New(pool)
	schemaOK(t, err)
	if !generated.MatchString(generatedID) || uuidRecordText(t, other, "id") == generatedID {
		t.Fatal("new workspaces must receive separate UUID v4 keys before saving")
	}
	schemaOK(t, first.Set("name", fixture.Workspace.Name))
	schemaOK(t, first.Save(ctx))
	schemaOK(t, first.Set("name", fixture.Workspace.Renamed))
	schemaOK(t, first.Save(ctx))
	if first.Key() != generatedID {
		t.Fatal("saving the workspace changed its generated key")
	}
	imported, err := workspace.New(pool)
	schemaOK(t, err)
	schemaOK(t, imported.Set("id", " "+fixture.Workspace.ImportedID+" "))
	schemaOK(t, imported.Set("name", fixture.Workspace.ImportedName))
	schemaOK(t, imported.Save(ctx))
	run, err := runs.New(pool)
	schemaOK(t, err)
	if !generated.MatchString(uuidRecordText(t, run, "id")) {
		t.Fatal("new review runs need a version 4 UUID")
	}
	schemaOK(t, run.Set("name", fixture.Run.Name))
	schemaOK(t, run.Set("workspace", first))
	schemaOK(t, run.Set("workspaceKey", imported.Key()))
	schemaOK(t, run.Set("externalId", fixture.Run.ExternalInput))
	schemaOK(t, run.Set("strictId", ""))
	schemaOK(t, run.Save(ctx))
	rules := runs.ValidationRules()
	if !validation.Validate(map[string]any{"externalId": fixture.Run.ExternalID}, rules).Valid() {
		t.Fatal("the declared UUID format failed request validation")
	}
	for _, input := range []string{fixture.Legacy.ExternalID, fixture.Run.ExternalInput} {
		result := validation.Validate(map[string]any{"externalId": input}, rules)
		if !slices.ContainsFunc(result.Errors, func(failure validation.Failure) bool { return failure.Rule == "uuid" }) {
			t.Fatal("request validation accepted an out-of-format token")
		}
	}
	for _, rejected := range fixture.Rejected {
		before := run.Project()
		var failure *db.FieldError
		if err := run.Set(rejected.Field, rejected.Input); !errors.As(err, &failure) ||
			failure.Field != rejected.Field || failure.Code != rejected.Code || !reflect.DeepEqual(before, run.Project()) {
			t.Fatalf("invalid %s assignment changed saved state: %v", rejected.Field, err)
		}
	}
}

// readUUIDWorkspaces reads exact UUID text and expands the relation for all producers.
func readUUIDWorkspaces(t *testing.T, pool *sql.DB, fixture uuidWorkspaceFixture, generated *regexp.Regexp) {
	t.Helper()
	ctx := t.Context()
	for _, edition := range []string{"typescript", "go", "rust"} {
		workspace, runs := uuidWorkspaceModels(t, edition, fixture)
		imported, err := workspace.Query(pool).Where("id", strings.ToLower(fixture.Workspace.ImportedID)).First(ctx)
		schemaOK(t, err)
		if imported.Key() != fixture.Workspace.ImportedID {
			t.Fatalf("%s changed the spelling of the imported workspace ID", edition)
		}
		owner, err := workspace.Query(pool).Where("name", fixture.Workspace.Renamed).First(ctx)
		schemaOK(t, err)
		run, err := runs.Query(pool).Where("externalId", fixture.Run.ExternalInput).WithRelation("workspace").First(ctx)
		schemaOK(t, err)
		if !generated.MatchString(uuidRecordText(t, run, "id")) || !generated.MatchString(uuidRecordText(t, owner, "id")) {
			t.Fatalf("%s did not retain a generated version 4 UUID", edition)
		}
		expected := map[string]any{
			"id": run.Key(), "name": fixture.Run.Name,
			"workspaceKey": fixture.Workspace.ImportedID, "workspace": owner.Project(),
			"externalId": fixture.Run.ExternalID, "strictId": nil,
			"correlation": fixture.Defaults.Literal, "session": fixture.Defaults.Factory,
		}
		if !reflect.DeepEqual(run.Project(), expected) {
			t.Fatalf("%s run projected %#v, want %#v", edition, run.Project(), expected)
		}
		legacy, err := runs.Query(pool).Where("id", fixture.Legacy.ID).Where("externalId", fixture.Legacy.ExternalID).
			WithRelation("workspace").First(ctx)
		schemaOK(t, err)
		expected["id"], expected["name"] = fixture.Legacy.ID, fixture.Legacy.Name
		expected["workspace"] = imported.Project()
		expected["externalId"], expected["strictId"] = fixture.Legacy.ExternalID, fixture.Legacy.StrictID
		if legacy.Key() != fixture.Legacy.ID || !reflect.DeepEqual(legacy.Project(), expected) {
			t.Fatalf("%s legacy run projected %#v, want %#v", edition, legacy.Project(), expected)
		}
	}
}

// uuidRecordText requires a selected textual UUID value in the public model projection.
func uuidRecordText(t *testing.T, record *db.Record, field string) string {
	t.Helper()
	value, loaded := record.Value(field)
	text, ok := value.(string)
	if !loaded || !ok {
		t.Fatalf("%s did not expose a textual identity: %v", field, value)
	}
	return text
}
