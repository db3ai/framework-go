package db_test

import (
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/validation"
	"github.com/go-sql-driver/mysql"
)

type ulidFixture struct {
	Version     int
	Application struct{ Input, Key, External string }
	Legacy      struct{ Key, Reference, External string }
	Database    struct{ Key, Token, Explicit string }
	Rejected    []struct{ Field, Value, Code string }
}

// TestInteroperableULIDFields runs the selected producer or consumer on a disposable database.
func TestInteroperableULIDFields(t *testing.T) {
	pool := modelFieldContractDB(t, "DB3_TEST_ULID_FIELDS_URL", "db3_ulid_")
	data, err := os.ReadFile(filepath.Join(os.Getenv("DB3_CONTRACTS_DIR"), "fixtures", "ulid-fields-v1.json"))
	schemaOK(t, err)
	var fixture ulidFixture
	schemaOK(t, json.Unmarshal(data, &fixture))
	if fixture.Version != 1 {
		t.Fatal("invalid ULID fixture version")
	}
	switch os.Getenv("DB3_TEST_ULID_FIELDS_PHASE") {
	case "write":
		writeULIDRecords(t, pool, fixture)
	case "read":
		readULIDRecords(t, pool, fixture)
	default:
		t.Fatal("select the write or read phase")
	}
}

// ulidModels binds the same Notes key policies and database-owned receipt IDs for every writer.
func ulidModels(t *testing.T, edition string) (*db.Model, *db.Model) {
	t.Helper()
	no := false
	note, err := db.DefineModel(db.ModelOptions{
		Table: "db3_ulid_notes_" + edition, Primary: "id", Fillable: []string{"reference", "external"},
		Fields: []db.Field{
			db.ULIDWithOptions("id", db.ULIDOptions{}),
			db.String("marker", db.StringOptions{Required: true}),
			db.ULIDWithOptions("reference", db.ULIDOptions{Column: "review_ref", Required: &no, Generation: db.ManualULID}),
			db.ULIDWithOptions("external", db.ULIDOptions{
				Column: "external_ref", Required: &no, Trim: &no, Uppercase: &no, Generation: db.ManualULID,
			}),
		},
	})
	schemaOK(t, err)
	receipt, err := db.DefineModel(db.ModelOptions{
		Table: "db3_ulid_receipts_" + edition, Primary: "id",
		Fields: []db.Field{
			db.ULIDWithOptions("id", db.ULIDOptions{Generation: db.DatabaseULID}),
			db.String("marker", db.StringOptions{Required: true}),
			db.ULIDWithOptions("token", db.ULIDOptions{Column: "review_token", Generation: db.DatabaseULID}),
		},
	})
	schemaOK(t, err)
	return note, receipt
}

// writeULIDRecords checks generated identity, request rules and retained state after a rejected insert.
func writeULIDRecords(t *testing.T, pool *sql.DB, fixture ulidFixture) {
	t.Helper()
	ctx := t.Context()
	note, receipt := ulidModels(t, "go")
	created, err := note.New(pool)
	schemaOK(t, err)
	other, err := note.New(pool)
	schemaOK(t, err)
	key, _ := created.Value("id")
	secondKey, _ := other.Value("id")
	text, isText := key.(string)
	if !isText || !db.ValidID(text) || key == secondKey {
		t.Fatal("expected independent application-generated ULIDs")
	}
	schemaOK(t, created.Set("marker", "application"))
	schemaOK(t, created.Set("reference", fixture.Application.Input))
	schemaOK(t, created.Set("external", fixture.Application.External))
	assertULIDValue(t, created, "reference", fixture.Application.Key)
	assertULIDValue(t, created, "external", fixture.Application.External)
	schemaOK(t, created.Save(ctx))
	assertULIDValue(t, created, "id", text)

	rules := validation.Rules{"reference": note.ValidationRules()["reference"]}
	if result := validation.Validate(map[string]any{"reference": fixture.Legacy.Reference}, rules); len(result.Errors) != 0 {
		t.Fatalf("lowercase ULID rejected at request boundary: %v", result.Errors)
	}
	if result := validation.Validate(map[string]any{"reference": fixture.Application.Input}, rules); len(result.Errors) == 0 {
		t.Fatal("padded input passed raw request validation")
	}
	for _, entry := range fixture.Rejected {
		invalid, err := note.New(pool)
		schemaOK(t, err)
		schemaOK(t, invalid.Set("marker", "invalid"))
		schemaOK(t, invalid.Set(entry.Field, entry.Value))
		var failure *db.FieldError
		if err := invalid.Save(ctx); !errors.As(err, &failure) || failure.Field != entry.Field || failure.Code != entry.Code {
			t.Fatalf("%s accepted invalid ULID or returned the wrong error: %v", entry.Field, err)
		}
	}

	delivered, err := receipt.New(pool)
	schemaOK(t, err)
	if value, _ := delivered.Value("id"); value != nil {
		t.Fatal("database-owned key was assigned before insert")
	}
	schemaOK(t, delivered.Set("marker", "pending"))
	schemaOK(t, delivered.Save(ctx))
	assertULIDValue(t, delivered, "id", fixture.Database.Key)
	assertULIDValue(t, delivered, "token", fixture.Database.Token)
	schemaOK(t, delivered.Set("marker", "delivered"))
	schemaOK(t, delivered.Save(ctx))
	assertULIDValue(t, delivered, "id", fixture.Database.Key)

	conflict, err := receipt.New(pool)
	schemaOK(t, err)
	schemaOK(t, conflict.Set("marker", "retry"))
	var duplicate *mysql.MySQLError
	if err := conflict.Save(ctx); !errors.As(err, &duplicate) || duplicate.Number != 1062 {
		t.Fatalf("expected duplicate-key error, got %v", err)
	}
	if conflict.Persisted() || conflict.Key() != nil || !conflict.Dirty() {
		t.Fatal("failed insert changed the receipt's pending state")
	}
	assertULIDValue(t, conflict, "marker", "retry")
	schemaOK(t, conflict.Set("id", fixture.Database.Explicit))
	schemaOK(t, conflict.Save(ctx))
	assertULIDValue(t, conflict, "id", fixture.Database.Explicit)
	assertULIDValue(t, conflict, "token", fixture.Database.Token)
}

// readULIDRecords reads every edition's rows and updates a case-sensitive legacy key.
func readULIDRecords(t *testing.T, pool *sql.DB, fixture ulidFixture) {
	t.Helper()
	ctx := t.Context()
	for _, edition := range []string{"typescript", "go", "rust"} {
		note, receipt := ulidModels(t, edition)
		created, err := note.Query(pool).Where("reference", fixture.Application.Input).First(ctx)
		schemaOK(t, err)
		assertULIDValue(t, created, "marker", "application")
		assertULIDValue(t, created, "external", fixture.Application.External)
		query := note.Query(pool).Where("external", fixture.Legacy.External)
		imported, err := query.First(ctx)
		schemaOK(t, err)
		assertULIDValue(t, imported, "id", fixture.Legacy.Key)
		assertULIDValue(t, imported, "reference", fixture.Legacy.Reference)
		if edition == "go" {
			schemaOK(t, imported.Set("marker", "reviewed"))
			schemaOK(t, imported.Save(ctx))
			reviewed, err := query.First(ctx)
			schemaOK(t, err)
			assertULIDValue(t, reviewed, "marker", "reviewed")
		}
		delivered, err := receipt.Query(pool).Where("marker", "delivered").First(ctx)
		schemaOK(t, err)
		assertULIDValue(t, delivered, "id", fixture.Database.Key)
		assertULIDValue(t, delivered, "token", fixture.Database.Token)
	}
}

// assertULIDValue compares a loaded value without coercing its stored bytes.
func assertULIDValue(t *testing.T, record *db.Record, name, expected string) {
	t.Helper()
	if record == nil {
		t.Fatalf("%s record was absent", name)
	}
	if actual, loaded := record.Value(name); !loaded || actual != expected {
		t.Fatalf("%s was %v, want %q", name, actual, expected)
	}
}
