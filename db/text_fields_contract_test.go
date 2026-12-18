package db_test

import (
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/validation"
)

type textReviewFixture struct {
	Version       int
	TitleLength   int
	TitleLimit    int
	BodyLimit     int
	Defaults      map[string]string
	SavedDefaults map[string]any
	LargeText     struct {
		ID, Unit string
		Count    int
	}
	Cases    []textReview
	Legacy   []textReview
	Rejected []struct {
		Field string
		Input any
		Code  string
	}
	Requests []struct {
		Field string
		Input any
		Rules []string
	}
	Lookups []struct {
		Field string
		Input any
		IDs   []string
	}
}

type textReview struct {
	ID     string
	Input  map[string]any
	Output map[string]any
}

// TestInteroperableTextFields exercises code-defined Notes text on a disposable MariaDB schema.
func TestInteroperableTextFields(t *testing.T) {
	pool := modelFieldContractDB(t, "DB3_TEST_TEXT_FIELDS_URL", "db3_text_")
	data, err := os.ReadFile(filepath.Join(os.Getenv("DB3_CONTRACTS_DIR"), "fixtures", "text-fields-v1.json"))
	schemaOK(t, err)
	var fixture textReviewFixture
	schemaOK(t, json.Unmarshal(data, &fixture))
	if fixture.Version != 1 || len(fixture.Cases) < 2 || len(fixture.Legacy) == 0 {
		t.Fatal("invalid text fields fixture")
	}
	switch os.Getenv("DB3_TEST_TEXT_FIELDS_PHASE") {
	case "write":
		writeTextReviews(t, pool, fixture)
	case "read":
		readTextReviews(t, pool, fixture)
	default:
		t.Fatal("select the write or read phase")
	}
}

// textReviewModel binds independent limits, optional trimming, and literal and factory defaults.
func textReviewModel(t *testing.T, edition string, fixture textReviewFixture, seededLimit *int) *db.Model {
	t.Helper()
	noTrim := false
	zero, seededWidth, suggestedWidth := 0, 36, 40
	seeded, suggested, draft := fixture.Defaults["seeded"], fixture.Defaults["suggested"], fixture.Defaults["draft"]
	model, err := db.DefineModel(db.ModelOptions{
		Table: "db3_text_review_" + edition, Primary: "id",
		Fillable: []string{"title", "body", "verbatim", "seeded", "suggested", "draft", "report", "emptyOnly"},
		Fields: []db.Field{
			db.ULID("id", "id", true),
			db.String("title", db.StringOptions{
				Column: "review_title", Length: &fixture.TitleLength, MaxLength: &fixture.TitleLimit, Required: true,
			}).WithLabel("Review title"),
			db.LongText("body", db.LongTextOptions{Column: "review_body", MaxLength: &fixture.BodyLimit, Required: true}),
			db.LongText("verbatim", db.LongTextOptions{Column: "quote_text", Trim: &noTrim}),
			db.String("seeded", db.StringOptions{Column: "seeded_label", Length: &seededWidth, MaxLength: seededLimit, Default: &seeded}),
			db.String("suggested", db.StringOptions{Column: "suggested_label", Length: &suggestedWidth, DefaultFactory: func() *string { return &suggested }}),
			db.LongText("draft", db.LongTextOptions{Column: "draft_body", Default: &draft}),
			db.LongText("report", db.LongTextOptions{Column: "report_body"}),
			db.String("emptyOnly", db.StringOptions{Column: "empty_label", Length: &zero}),
		},
	})
	schemaOK(t, err)
	return model
}

// writeTextReviews proves that physical defaults, raw request rules, and write constraints are independent.
func writeTextReviews(t *testing.T, pool *sql.DB, fixture textReviewFixture) {
	t.Helper()
	ctx := t.Context()
	tightLimit := len(fixture.Defaults["seeded"]) - 1
	strict := textReviewModel(t, "go", fixture, &tightLimit)
	empty, err := migrations.NewSnapshot()
	schemaOK(t, err)
	snapshot, err := db.ModelSnapshot(strict)
	schemaOK(t, err)
	step := generateSchemaMigration(t, empty, snapshot, "20261214000101_review_text")
	schemaOK(t, runSchemaMigration(pool, t, snapshot, step))
	rejected, err := strict.New(pool)
	schemaOK(t, err)
	schemaOK(t, rejected.Fill(map[string]any{"title": "Notes", "body": "Review"}))
	assertTextFieldError(t, rejected.Save(ctx), "seeded", "maxLength")

	model := textReviewModel(t, "go", fixture, nil)
	_, err = db.WriteFieldSettings(ctx, pool, model)
	schemaOK(t, err)
	initial, err := model.New(pool)
	schemaOK(t, err)
	for field, expected := range fixture.SavedDefaults {
		if actual, loaded := initial.Value(field); !loaded || actual != expected {
			t.Fatalf("%s default was %v, want %v", field, actual, expected)
		}
	}
	rules := model.ValidationRules()
	for _, entry := range fixture.Requests {
		outcome := validation.Validate(map[string]any{entry.Field: entry.Input}, validation.Rules{entry.Field: rules[entry.Field]})
		var failures []string
		for _, failure := range outcome.Errors {
			failures = append(failures, string(failure.Rule))
		}
		if !slices.Equal(failures, entry.Rules) {
			t.Fatalf("%s request input %v returned %v, want %v", entry.Field, entry.Input, failures, entry.Rules)
		}
	}
	for _, entry := range fixture.Cases {
		record, err := model.New(pool)
		schemaOK(t, err)
		schemaOK(t, record.Set("id", entry.ID))
		schemaOK(t, record.Fill(entry.Input))
		if entry.ID == fixture.LargeText.ID {
			schemaOK(t, record.Set("report", strings.Repeat(fixture.LargeText.Unit, fixture.LargeText.Count)))
		}
		schemaOK(t, record.Save(ctx))
	}
	query := model.Query(pool).Where("id", fixture.Cases[0].ID)
	for _, rejection := range fixture.Rejected {
		record, err := query.First(ctx)
		schemaOK(t, err)
		before := record.Project()
		err = record.Set(rejection.Field, rejection.Input)
		code := rejection.Code
		if code == "coercion" {
			code = "string"
			if !reflect.DeepEqual(record.Project(), before) {
				t.Fatalf("failed text conversion changed %s", rejection.Field)
			}
		} else {
			schemaOK(t, err)
			err = record.Save(ctx)
		}
		assertTextFieldError(t, err, rejection.Field, code)
		loaded, err := query.First(ctx)
		schemaOK(t, err)
		if !reflect.DeepEqual(loaded.Project(), before) {
			t.Fatalf("rejected %s write changed storage", rejection.Field)
		}
	}
}

// assertTextFieldError checks the field-owned error code returned by assignment or save.
func assertTextFieldError(t *testing.T, err error, field, code string) {
	t.Helper()
	var failure *db.FieldError
	if !errors.As(err, &failure) || failure.Field != field || failure.Code != code {
		t.Fatalf("%s returned %v, want %s", field, err, code)
	}
}

// readTextReviews proves plain and long text hydration and predicates against every writer.
func readTextReviews(t *testing.T, pool *sql.DB, fixture textReviewFixture) {
	t.Helper()
	ctx := t.Context()
	first, second := fixture.Cases[0], fixture.Cases[1]
	report := strings.Repeat(fixture.LargeText.Unit, fixture.LargeText.Count)
	for _, edition := range []string{"typescript", "go", "rust"} {
		query := textReviewModel(t, edition, fixture, nil).Query(pool)
		for _, entry := range append(slices.Clone(fixture.Cases), fixture.Legacy...) {
			record, err := query.Where("id", entry.ID).First(ctx)
			schemaOK(t, err)
			expected := make(map[string]any, len(fixture.SavedDefaults)+2)
			for field, value := range fixture.SavedDefaults {
				expected[field] = value
			}
			for field, value := range entry.Output {
				expected[field] = value
			}
			if entry.ID == fixture.LargeText.ID {
				expected["report"] = report
			}
			for field, value := range expected {
				if text, loaded := record.Value(field); !loaded || text != value {
					t.Fatalf("%s %s %s did not match", edition, entry.ID, field)
				}
			}
		}
		for _, lookup := range fixture.Lookups {
			assertTextMatches(t, query.Where(lookup.Field, lookup.Input), lookup.IDs)
		}
		loaded, err := query.Where("id", first.ID).First(ctx)
		schemaOK(t, err)
		title, _ := loaded.Value("title")
		assertTextMatches(t, query.WhereIn("title", title, second.Input["title"]), []string{first.ID, second.ID})
		nullDefault, err := query.WhereNull("seeded").OrderBy("id", false).First(ctx)
		schemaOK(t, err)
		if nullDefault.Key() != second.ID {
			t.Fatalf("%s SQL NULL lookup returned %v", edition, nullDefault.Key())
		}
	}
}

// assertTextMatches checks the identities returned by a text predicate.
func assertTextMatches(t *testing.T, query db.Query, expected []string) {
	t.Helper()
	rows, err := query.OrderBy("id", false).All(t.Context())
	schemaOK(t, err)
	if len(rows) != len(expected) {
		t.Fatalf("lookup returned %d rows, want %d", len(rows), len(expected))
	}
	for index, row := range rows {
		if id := row.Key(); id != expected[index] {
			t.Fatalf("lookup returned %v, want %s", id, expected[index])
		}
	}
}
