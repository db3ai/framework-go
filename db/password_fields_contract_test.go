package db_test

import (
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/validation"
	"github.com/go-sql-driver/mysql"
)

type passwordReviewFixture struct {
	Version, MinLength, HashWidth                            int
	Original, Trimmed, Short, Replacement, Cancelled, Backup string
}

// TestInteroperablePasswordFields checks private credential state in a disposable MariaDB schema.
func TestInteroperablePasswordFields(t *testing.T) {
	pool := modelFieldContractDB(t, "DB3_TEST_PASSWORD_FIELDS_URL", "db3_password_")
	data, err := os.ReadFile(filepath.Join(os.Getenv("DB3_CONTRACTS_DIR"), "fixtures", "password-fields-v1.json"))
	schemaOK(t, err)
	var fixture passwordReviewFixture
	schemaOK(t, json.Unmarshal(data, &fixture))
	if fixture.Version != 1 {
		t.Fatal("unsupported password fixture version")
	}
	switch os.Getenv("DB3_TEST_PASSWORD_FIELDS_PHASE") {
	case "write":
		writePasswordReviews(t, pool, fixture)
	case "read":
		readPasswordReviews(t, pool, fixture)
	default:
		t.Fatal("select the write or read phase")
	}
}

// passwordReviewModel gives one credential custom limits and retains defaults on its backup.
func passwordReviewModel(t *testing.T, edition string, fixture passwordReviewFixture) *db.Model {
	t.Helper()
	width := 64
	model, err := db.DefineModel(db.ModelOptions{
		Table: "db3_password_reviews_" + edition, Primary: "id", Fillable: []string{"password", "backup"},
		Indexes: []migrations.SchemaIndex{{Name: "marker_unique", Columns: []string{"marker"}, Unique: true}},
		Fields: []db.Field{
			db.ULIDWithOptions("id", db.ULIDOptions{}),
			db.String("marker", db.StringOptions{Length: &width, Required: true}),
			db.PasswordWithOptions("password", db.PasswordOptions{
				Column: "review_hash", Required: true, MinLength: &fixture.MinLength, Length: fixture.HashWidth,
			}),
			db.PasswordWithOptions("backup", db.PasswordOptions{Column: "backup_hash"}),
		},
	})
	schemaOK(t, err)
	return model
}

// writePasswordReviews exercises validation, cancelled updates and retries through the record API.
func writePasswordReviews(t *testing.T, pool *sql.DB, fixture passwordReviewFixture) {
	t.Helper()
	ctx := t.Context()
	model := passwordReviewModel(t, "go", fixture)
	empty, err := migrations.NewSnapshot()
	schemaOK(t, err)
	snapshot, err := db.ModelSnapshot(model)
	schemaOK(t, err)
	step := generateSchemaMigration(t, empty, snapshot, "20261214000301_review_password")
	schemaOK(t, runSchemaMigration(pool, t, snapshot, step))
	_, err = db.WriteFieldSettings(ctx, pool, model)
	schemaOK(t, err)
	assertPasswordRequestRules(t, model, fixture)

	missing, err := model.New(pool)
	schemaOK(t, err)
	schemaOK(t, missing.Set("marker", "invalid"))
	assertReviewFailures(t, missing.Save(ctx), []reviewFailure{{Field: "password", Code: "required"}})
	schemaOK(t, missing.Set("password", fixture.Short))
	assertReviewFailures(t, missing.Save(ctx), []reviewFailure{{Field: "password", Code: "minLength"}})

	main, err := model.New(pool)
	schemaOK(t, err)
	schemaOK(t, main.Set("marker", "review"))
	schemaOK(t, main.Fill(map[string]any{"password": fixture.Original}))
	occupied, err := model.New(pool)
	schemaOK(t, err)
	schemaOK(t, occupied.Set("marker", "used"))
	schemaOK(t, occupied.Fill(map[string]any{"password": fixture.Original, "backup": fixture.Backup}))
	assertPrivatePasswords(t, main)
	assertReviewPassword(t, main, "password", fixture.Original, false)
	schemaOK(t, main.Save(ctx))
	schemaOK(t, occupied.Save(ctx))
	assertReviewPassword(t, main, "password", fixture.Original, true)
	assertReviewPassword(t, main, "password", fixture.Trimmed, false)
	assertReviewPassword(t, occupied, "backup", fixture.Backup, true)
	schemaOK(t, occupied.Set("backup", ""))
	schemaOK(t, occupied.Save(ctx))
	assertReviewPassword(t, occupied, "backup", fixture.Backup, true)

	id, present := main.Value("id")
	if !present {
		t.Fatal("saved review has no ID")
	}
	lookup := model.Query(pool).Where("id", id)
	projection := validationReview(t, lookup.Select("id", "marker"))
	assertReviewPassword(t, projection, "password", fixture.Original, false)
	schemaOK(t, projection.Set("marker", "projected"))
	schemaOK(t, projection.Save(ctx))

	schemaOK(t, main.Set("password", fixture.Cancelled))
	schemaOK(t, main.Set("marker", "used"))
	assertDuplicateReviewMarker(t, main.Save(ctx))
	assertReviewPassword(t, main, "password", fixture.Original, true)
	assertReviewPassword(t, main, "password", fixture.Cancelled, false)
	schemaOK(t, main.Set("password", nil))
	schemaOK(t, main.Set("marker", "cancelled"))
	schemaOK(t, main.Save(ctx))
	assertReviewPassword(t, main, "password", fixture.Original, true)
	assertReviewPassword(t, main, "password", fixture.Cancelled, false)

	stale := validationReview(t, lookup)
	schemaOK(t, main.Set("password", fixture.Replacement))
	schemaOK(t, main.Set("marker", "used"))
	assertDuplicateReviewMarker(t, main.Save(ctx))
	assertReviewPassword(t, main, "password", fixture.Original, true)
	schemaOK(t, main.Set("marker", "confirmed"))
	schemaOK(t, main.Save(ctx))
	assertReviewPassword(t, main, "password", fixture.Replacement, true)
	schemaOK(t, stale.Set("password", ""))
	schemaOK(t, stale.Set("marker", "rotated"))
	schemaOK(t, stale.Save(ctx))
}

// assertPasswordRequestRules checks explicit private request input and its UTF-16 length boundary.
func assertPasswordRequestRules(t *testing.T, model *db.Model, fixture passwordReviewFixture) {
	t.Helper()
	if len(model.ValidationRules()) != 0 {
		t.Fatal("default request rules expose private fields")
	}
	rules := model.ValidationRulesWithOptions(db.RequestRuleOptions{IncludeHidden: true})
	want := validation.Rules{
		"password": {{Name: validation.Required}, {Name: validation.String}, validation.MinLength(fixture.MinLength)},
		"backup":   {{Name: validation.Nullable}, {Name: validation.String}, validation.MinLength(12)},
	}
	if !reflect.DeepEqual(rules, want) {
		t.Fatal("private request rules do not match the declared limits")
	}
	if !validation.Validate(map[string]any{"password": fixture.Original}, rules).Valid() ||
		validation.Validate(map[string]any{"password": fixture.Trimmed}, rules).Valid() {
		t.Fatal("password request validation did not respect the configured length")
	}
}

// assertDuplicateReviewMarker verifies that retry tests encounter a genuine SQL write failure.
func assertDuplicateReviewMarker(t *testing.T, err error) {
	t.Helper()
	var duplicate *mysql.MySQLError
	if !errors.As(err, &duplicate) || duplicate.Number != 1062 {
		t.Fatalf("expected a duplicate review marker, got %v", err)
	}
}

// assertPrivatePasswords checks that the field values and projection omit credentials.
func assertPrivatePasswords(t *testing.T, review *db.Record) {
	t.Helper()
	projection := review.Project()
	for _, name := range []string{"password", "backup"} {
		if value, present := review.Value(name); present || value != nil {
			t.Fatalf("%s exposes a bound credential", name)
		}
		if _, present := projection[name]; present {
			t.Fatalf("%s exposes a projected credential", name)
		}
	}
}

// assertReviewPassword compares a credential through the record's private verification API.
func assertReviewPassword(t *testing.T, review *db.Record, field, plaintext string, expected bool) {
	t.Helper()
	matches, err := review.VerifyPassword(t.Context(), field, plaintext)
	schemaOK(t, err)
	if matches != expected {
		t.Fatalf("%s verification returned %t, want %t", field, matches, expected)
	}
}

// readPasswordReviews validates the persisted result from each edition's writer.
func readPasswordReviews(t *testing.T, pool *sql.DB, fixture passwordReviewFixture) {
	t.Helper()
	for _, edition := range []string{"typescript", "go", "rust"} {
		t.Run(edition, func(t *testing.T) {
			model := passwordReviewModel(t, edition, fixture)
			if _, err := model.Query(pool).Where("password", fixture.Original).Count(t.Context()); err == nil {
				t.Fatal("a credential can be used as an ordinary filter")
			}
			rotated := validationReview(t, model.Query(pool).Where("marker", "rotated"))
			assertPrivatePasswords(t, rotated)
			assertReviewPassword(t, rotated, "password", fixture.Replacement, true)
			assertReviewPassword(t, rotated, "password", fixture.Original, false)
			assertReviewPassword(t, rotated, "backup", fixture.Backup, false)
			occupied := validationReview(t, model.Query(pool).Where("marker", "used"))
			assertPrivatePasswords(t, occupied)
			assertReviewPassword(t, occupied, "password", fixture.Original, true)
			assertReviewPassword(t, occupied, "backup", fixture.Backup, true)
		})
	}
}
