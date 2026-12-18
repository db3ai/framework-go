package db_test

import (
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/validation"
	"github.com/go-sql-driver/mysql"
)

type timestampFixture struct {
	Version  int
	Cases    []struct{ Marker, Input, UTC, Whole string }
	Invalid  []any
	Defaults struct{ Literal, Factory string }
	Legacy   struct{ ID, Clock, Input string }
}

// TestInteroperableTimestampFields exercises one phase of the isolated UTC timestamp contract.
func TestInteroperableTimestampFields(t *testing.T) {
	pool := modelFieldContractDB(t, "DB3_TEST_TIMESTAMP_FIELDS_URL", "db3_timestamp_")
	data, err := os.ReadFile(filepath.Join(os.Getenv("DB3_CONTRACTS_DIR"), "fixtures", "timestamp-fields-v1.json"))
	schemaOK(t, err)
	var fixture timestampFixture
	schemaOK(t, json.Unmarshal(data, &fixture))
	if fixture.Version != 1 {
		t.Fatal("invalid timestamp fixture version")
	}
	switch os.Getenv("DB3_TEST_TIMESTAMP_FIELDS_PHASE") {
	case "write":
		writeTimestampReviews(t, pool, fixture)
	case "read":
		readTimestampReviews(t, pool, fixture)
	default:
		t.Fatal("select the write or read phase")
	}
}

// timestampReviewModel binds the same logical fields to any producer's physical table.
func timestampReviewModel(t *testing.T, edition string, fixture timestampFixture) *db.Model {
	t.Helper()
	fixed, err := time.Parse(time.RFC3339, fixture.Defaults.Literal)
	schemaOK(t, err)
	factory, err := time.Parse(time.RFC3339, fixture.Defaults.Factory)
	schemaOK(t, err)
	model, err := db.DefineModel(db.ModelOptions{
		Table: "db3_timestamp_review_" + edition, Primary: "id", Fillable: []string{"published"},
		Indexes: []migrations.SchemaIndex{{Name: "marker_unique", Columns: []string{"marker"}, Unique: true}},
		Fields: []db.Field{
			db.ULIDWithOptions("id", db.ULIDOptions{}),
			db.String("marker", db.StringOptions{Required: true}),
			db.TimestampWithOptions("published", db.TimestampOptions{Column: "published_at", Precision: 3, Required: true}),
			db.TimestampWithOptions("whole", db.TimestampOptions{Column: "whole_at"}),
			db.TimestampWithOptions("fine", db.TimestampOptions{Column: "fine_at", Precision: 6}),
			db.TimestampWithOptions("legacy", db.TimestampOptions{Column: "legacy_at"}),
			db.TimestampWithOptions("literal", db.TimestampOptions{Column: "literal_at", Precision: 3, Default: &fixed}),
			db.TimestampWithOptions("factory", db.TimestampOptions{
				Column: "factory_at", Precision: 3, DefaultFactory: func() *time.Time { return &factory },
			}),
			db.TimestampWithOptions("created", db.TimestampOptions{
				Column: "created_at", Precision: 3, Generation: db.CreationTime, Required: true,
			}),
			db.TimestampWithOptions("updated", db.TimestampOptions{Column: "updated_at", Precision: 3, Generation: db.UpdateTime}),
			db.TimestampWithOptions("touched", db.TimestampOptions{
				Column: "touched_at", Precision: 3, Generation: db.ModificationTime, Required: true,
			}),
		},
	})
	schemaOK(t, err)
	return model
}

// writeTimestampReviews migrates the model and checks clock values through record saves.
func writeTimestampReviews(t *testing.T, pool *sql.DB, fixture timestampFixture) {
	t.Helper()
	ctx := t.Context()
	model := timestampReviewModel(t, "go", fixture)
	empty, err := migrations.NewSnapshot()
	schemaOK(t, err)
	snapshot, err := db.ModelSnapshot(model)
	schemaOK(t, err)
	step := generateSchemaMigration(t, empty, snapshot, "20261214000201_review_timestamp")
	schemaOK(t, runSchemaMigration(pool, t, snapshot, step))
	initial, err := model.New(pool)
	schemaOK(t, err)
	assertTimestampValue(t, initial, "literal", fixture.Defaults.Literal)
	assertTimestampValue(t, initial, "factory", fixture.Defaults.Factory)
	if rules := model.ValidationRules()["published"]; len(rules) != 1 || rules[0].Name != validation.Required {
		t.Fatalf("unexpected timestamp request rules: %v", rules)
	}
	for _, entry := range fixture.Cases {
		review, err := model.New(pool)
		schemaOK(t, err)
		schemaOK(t, review.Set("marker", entry.Marker))
		schemaOK(t, review.Set("published", entry.Input))
		schemaOK(t, review.Set("whole", entry.Input))
		schemaOK(t, review.Set("fine", entry.Input))
		schemaOK(t, review.Set("updated", fixture.Legacy.Input))
		assertTimestampValue(t, review, "published", entry.UTC)
		assertTimestampValue(t, review, "whole", entry.UTC)
		assertTimestampValue(t, review, "created", nil)
		if entry.Marker == "calendar" {
			schemaOK(t, review.Set("literal", nil))
		}
		schemaOK(t, review.Save(ctx))
		assertTimestampValue(t, review, "updated", fixture.Legacy.Clock)
		for _, name := range []string{"created", "touched"} {
			if value, _ := review.Value(name); value == nil {
				t.Fatalf("%s was not generated", name)
			}
		}
		loaded, err := model.Query(pool).Where("marker", entry.Marker).First(ctx)
		schemaOK(t, err)
		assertTimestampValue(t, loaded, "whole", entry.Whole)
		created, _ := loaded.Value("created")
		schemaOK(t, loaded.Save(ctx))
		assertTimestampValue(t, loaded, "created", created)
		if updated, _ := loaded.Value("updated"); updated == nil || updated == fixture.Legacy.Clock {
			t.Fatal("clean save did not generate the update timestamp")
		}
	}
	for _, value := range fixture.Invalid {
		review, err := model.New(pool)
		schemaOK(t, err)
		schemaOK(t, review.Set("marker", "invalid"))
		schemaOK(t, review.Set("published", value))
		schemaOK(t, review.Set("whole", value))
		assertTimestampValue(t, review, "whole", nil)
		var validationError *db.FieldError
		if err := review.Save(ctx); !errors.As(err, &validationError) ||
			validationError.Field != "published" || validationError.Code != "required" {
			t.Fatalf("expected required timestamp error for %v, got %v", value, err)
		}
	}

	first, second := fixture.Cases[0], fixture.Cases[1]
	conflict, err := model.New(pool)
	schemaOK(t, err)
	schemaOK(t, conflict.Set("marker", first.Marker))
	schemaOK(t, conflict.Set("published", first.Input))
	assertTimestampDuplicate(t, conflict.Save(ctx))
	assertTimestampValue(t, conflict, "created", nil)
	assertTimestampValue(t, conflict, "touched", nil)
	assertTimestampValue(t, conflict, "published", first.UTC)

	loaded, err := model.Query(pool).Where("marker", second.Marker).First(ctx)
	schemaOK(t, err)
	before := loaded.Project()
	before["marker"] = first.Marker
	schemaOK(t, loaded.Set("marker", first.Marker))
	assertTimestampDuplicate(t, loaded.Save(ctx))
	if after := loaded.Project(); !reflect.DeepEqual(after, before) {
		t.Fatalf("failed update changed the record from %v to %v", before, after)
	}
}

// readTimestampReviews verifies field-aware matching and defaults against every producer.
func readTimestampReviews(t *testing.T, pool *sql.DB, fixture timestampFixture) {
	t.Helper()
	ctx := t.Context()
	for _, edition := range []string{"typescript", "go", "rust"} {
		model := timestampReviewModel(t, edition, fixture)
		for _, entry := range fixture.Cases {
			review, err := model.Query(pool).Where("published", entry.Input).First(ctx)
			schemaOK(t, err)
			assertTimestampValue(t, review, "marker", entry.Marker)
			assertTimestampValue(t, review, "published", entry.UTC)
			assertTimestampValue(t, review, "whole", entry.Whole)
			assertTimestampValue(t, review, "fine", entry.UTC)
			assertTimestampValue(t, review, "literal", fixture.Defaults.Literal)
		}
		cleared, err := model.Query(pool).WhereNull("literal").First(ctx)
		schemaOK(t, err)
		assertTimestampValue(t, cleared, "marker", "calendar")
		legacy, err := model.Query(pool).Where("legacy", fixture.Legacy.Input).First(ctx)
		schemaOK(t, err)
		assertTimestampValue(t, legacy, "id", fixture.Legacy.ID)
		assertTimestampValue(t, legacy, "legacy", fixture.Legacy.Clock)
		assertTimestampValue(t, legacy, "factory", fixture.Defaults.Factory)
		if edition == "go" {
			changed, err := model.Query(pool).Where("legacy", fixture.Legacy.Input).Patch(ctx, map[string]any{"marker": "reviewed"})
			schemaOK(t, err)
			if changed != 1 {
				t.Fatalf("expected one imported row to be updated, got %d", changed)
			}
			reviewed, err := model.Query(pool).Where("marker", "reviewed").First(ctx)
			schemaOK(t, err)
			assertTimestampValue(t, reviewed, "created", fixture.Legacy.Clock)
			updated, _ := reviewed.Value("updated")
			touched, _ := reviewed.Value("touched")
			if updated == nil || touched == nil || touched == fixture.Legacy.Clock {
				t.Fatal("patch did not apply automatic timestamps")
			}
		}
	}
}

// assertTimestampValue compares the public field value, including an absent or null value.
func assertTimestampValue(t *testing.T, record *db.Record, name string, expected any) {
	t.Helper()
	if record == nil {
		t.Fatalf("record for %s was absent", name)
	}
	if actual, _ := record.Value(name); actual != expected {
		t.Fatalf("%s was %v, want %v", name, actual, expected)
	}
}

// assertTimestampDuplicate distinguishes database rejection from a field validation failure.
func assertTimestampDuplicate(t *testing.T, err error) {
	t.Helper()
	var duplicate *mysql.MySQLError
	if !errors.As(err, &duplicate) || duplicate.Number != 1062 {
		t.Fatalf("expected duplicate key, got %v", err)
	}
}
