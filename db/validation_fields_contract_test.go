package db_test

import (
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/db3ai/framework-go/db"
)

type reviewValidationFixture struct {
	Version    int
	TitleLimit int
	ScoreLimit int64
	Legacy     struct {
		ID, Title, Contact, Reference, UTCTime string
		Score                                  int64
	}
	Nullable struct{ ID string }
	Repair   struct {
		Title, ContactInput, Contact string
		Score                        int64
	}
	Failures []reviewFailure
	Missing  []reviewFailure
}

type reviewFailure struct{ Field, Code string }

// TestInteroperableUpdateValidation exercises the shared validation phases on a disposable schema.
func TestInteroperableUpdateValidation(t *testing.T) {
	pool := modelFieldContractDB(t, "DB3_TEST_VALIDATION_FIELDS_URL", "db3_validation_")
	data, err := os.ReadFile(filepath.Join(os.Getenv("DB3_CONTRACTS_DIR"), "fixtures", "validation-fields-v1.json"))
	schemaOK(t, err)
	var fixture reviewValidationFixture
	schemaOK(t, json.Unmarshal(data, &fixture))
	if fixture.Version != 1 || len(fixture.Failures) != 3 {
		t.Fatal("invalid update validation fixture")
	}
	switch os.Getenv("DB3_TEST_VALIDATION_FIELDS_PHASE") {
	case "write":
		writeValidatedReviews(t, pool, fixture)
	case "read":
		readValidatedReviews(t, pool, fixture)
	default:
		t.Fatal("select the write or read phase")
	}
}

// validationReviewModel binds current model rules to one edition's older SQL schema.
func validationReviewModel(t *testing.T, edition string, fixture reviewValidationFixture) *db.Model {
	t.Helper()
	width := 64
	optional := false
	review, err := db.DefineModel(db.ModelOptions{
		Table: "db3_validation_reviews_" + edition, Primary: "id",
		Fields: []db.Field{
			db.ULIDWithOptions("id", db.ULIDOptions{}),
			db.String("marker", db.StringOptions{Length: &width, Required: true}),
			db.String("title", db.StringOptions{Length: &width, MaxLength: &fixture.TitleLimit, Required: true}),
			db.Integer("score", db.IntegerOptions{Column: "review_score", Required: true, Max: &fixture.ScoreLimit}),
			db.EmailAddress("contact", db.EmailOptions{StringOptions: db.StringOptions{Length: &width}}),
			db.ULIDWithOptions("reference", db.ULIDOptions{Column: "note_ref", Required: &optional}),
			db.TimestampWithOptions("updatedAt", db.TimestampOptions{
				Column: "updated_at", Precision: 3, Datetime: true, Generation: db.UpdateTime,
			}),
		},
	})
	schemaOK(t, err)
	return review
}

// writeValidatedReviews proves that failures leave SQL and pending edits intact.
func writeValidatedReviews(t *testing.T, pool *sql.DB, fixture reviewValidationFixture) {
	t.Helper()
	ctx := t.Context()
	model := validationReviewModel(t, "go", fixture)
	lookup := model.Query(pool).Where("id", fixture.Legacy.ID)
	full := validationReview(t, lookup)
	assertReviewFailures(t, full.Validate(), fixture.Failures)
	assertReviewFailures(t, full.Save(ctx), fixture.Failures)
	schemaOK(t, full.Set("marker", "pending"))
	assertReviewFailures(t, full.Save(ctx), fixture.Failures)
	assertReviewValue(t, full, "marker", "pending")
	assertReviewValue(t, full, "updatedAt", fixture.Legacy.UTCTime)
	assertReviewValue(t, validationReview(t, lookup), "marker", "legacy")

	partial := validationReview(t, lookup.Select("id", "marker"))
	schemaOK(t, partial.Validate())
	schemaOK(t, partial.Set("marker", "projected"))
	schemaOK(t, partial.Save(ctx))
	assertReviewValue(t, validationReview(t, lookup), "title", fixture.Legacy.Title)
	assertReviewValue(t, validationReview(t, lookup), "reference", fixture.Legacy.Reference)
	schemaOK(t, partial.Set("title", fixture.Legacy.Title))
	assertReviewFailures(t, partial.Save(ctx), fixture.Failures[:1])
	schemaOK(t, partial.Set("title", fixture.Repair.Title))
	schemaOK(t, partial.Save(ctx))

	count, err := lookup.Patch(ctx, map[string]any{"marker": "patched"})
	schemaOK(t, err)
	if count != 1 {
		t.Fatalf("expected one patched row, got %d", count)
	}
	_, err = lookup.Patch(ctx, map[string]any{
		"marker": "rejected", "title": fixture.Legacy.Title, "score": fixture.Legacy.Score, "contact": fixture.Legacy.Contact,
	})
	assertReviewFailures(t, err, fixture.Failures)
	repaired := validationReview(t, lookup)
	assertReviewValue(t, repaired, "marker", "patched")
	assertReviewValue(t, repaired, "title", fixture.Repair.Title)
	assertReviewValue(t, repaired, "score", fixture.Legacy.Score)
	assertReviewValue(t, repaired, "contact", fixture.Legacy.Contact)
	assertReviewFailures(t, repaired.Save(ctx), fixture.Failures[1:])
	schemaOK(t, repaired.Set("marker", "reviewed"))
	schemaOK(t, repaired.Set("score", fixture.Repair.Score))
	schemaOK(t, repaired.Set("contact", fixture.Repair.ContactInput))
	schemaOK(t, repaired.Save(ctx))

	needsScore := model.Query(pool).Where("id", fixture.Nullable.ID)
	assertReviewFailures(t, validationReview(t, needsScore).Save(ctx), fixture.Missing)
	projectedNull := validationReview(t, needsScore.Select("id", "marker"))
	schemaOK(t, projectedNull.Set("marker", "missing reviewed"))
	schemaOK(t, projectedNull.Save(ctx))
	_, err = needsScore.Patch(ctx, map[string]any{"score": nil})
	assertReviewFailures(t, err, fixture.Missing)
}

// readValidatedReviews checks both repaired and still-invalid rows produced by each edition.
func readValidatedReviews(t *testing.T, pool *sql.DB, fixture reviewValidationFixture) {
	t.Helper()
	for _, edition := range []string{"typescript", "go", "rust"} {
		model := validationReviewModel(t, edition, fixture)
		repaired := validationReview(t, model.Query(pool).Where("id", fixture.Legacy.ID))
		schemaOK(t, repaired.Validate())
		assertReviewValue(t, repaired, "marker", "reviewed")
		assertReviewValue(t, repaired, "contact", fixture.Repair.Contact)
		nullable := validationReview(t, model.Query(pool).Where("id", fixture.Nullable.ID))
		assertReviewFailures(t, nullable.Validate(), fixture.Missing)
		assertReviewValue(t, nullable, "marker", "missing reviewed")
	}
}

// validationReview loads one actual record for a test case.
func validationReview(t *testing.T, query db.Query) *db.Record {
	t.Helper()
	review, err := query.First(t.Context())
	schemaOK(t, err)
	if review == nil {
		t.Fatal("review was not found")
	}
	return review
}

// assertReviewValue compares public field values before and after a save.
func assertReviewValue(t *testing.T, review *db.Record, name string, expected any) {
	t.Helper()
	if value, loaded := review.Value(name); !loaded || value != expected {
		t.Fatalf("%s was %v, want %v", name, value, expected)
	}
}

// reviewFailures extracts joined field errors in the model's order.
func reviewFailures(err error) []reviewFailure {
	if group, ok := err.(interface{ Unwrap() []error }); ok {
		var failures []reviewFailure
		for _, item := range group.Unwrap() {
			failures = append(failures, reviewFailures(item)...)
		}
		return failures
	}
	var field *db.FieldError
	if errors.As(err, &field) {
		return []reviewFailure{{Field: field.Field, Code: field.Code}}
	}
	return nil
}

// assertReviewFailures requires exactly the supplied validation failures.
func assertReviewFailures(t *testing.T, err error, expected []reviewFailure) {
	t.Helper()
	if actual := reviewFailures(err); !slices.Equal(actual, expected) {
		t.Fatalf("field errors were %v, want %v (%v)", actual, expected, err)
	}
}
