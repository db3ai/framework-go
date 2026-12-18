package db_test

import (
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/validation"
)

type urlReviewFixture struct {
	Version       int
	NarrowLength  int
	Defaults      map[string]string
	SavedDefaults map[string]any
	Cases         []urlReview
	Legacy        []urlReview
	Rejected      []struct {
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

type urlReview struct {
	ID     string
	Input  map[string]any
	Output map[string]any
}

// TestInteroperableURLFields exercises the public Go model on the shared disposable schema.
func TestInteroperableURLFields(t *testing.T) {
	pool := modelFieldContractDB(t, "DB3_TEST_URL_FIELDS_URL", "db3_url_")
	data, err := os.ReadFile(filepath.Join(os.Getenv("DB3_CONTRACTS_DIR"), "fixtures", "url-fields-v1.json"))
	schemaOK(t, err)
	var fixture urlReviewFixture
	schemaOK(t, json.Unmarshal(data, &fixture))
	if fixture.Version != 1 || len(fixture.Cases) < 2 || len(fixture.Legacy) == 0 {
		t.Fatal("invalid URL fields fixture")
	}
	switch os.Getenv("DB3_TEST_URL_FIELDS_PHASE") {
	case "write":
		writeURLReviews(t, pool, fixture)
	case "read":
		readURLReviews(t, pool, fixture)
	default:
		t.Fatal("select the write or read phase")
	}
}

// urlReviewModel binds the same field and application default policy to every writer's table.
func urlReviewModel(t *testing.T, edition string, fixture urlReviewFixture) *db.Model {
	t.Helper()
	no := false
	seeded, suggested, favicon := fixture.Defaults["seeded"], fixture.Defaults["suggested"], fixture.Defaults["favicon"]
	model, err := db.DefineModel(db.ModelOptions{
		Table: "db3_url_review_" + edition, Primary: "id",
		Fillable: []string{"target", "source", "localPreview", "archive", "shortLink", "verbatim", "seeded", "suggested", "favicon"},
		Fields: []db.Field{
			db.ULID("id", "id", true),
			db.URL("target", db.URLOptions{Column: "target_url", Required: true}).WithLabel("Review target"),
			db.URL("source", db.URLOptions{Column: "source_url"}),
			db.URL("localPreview", db.URLOptions{Column: "local_preview_url", DefaultProtocol: "http://", RequirePublicHostname: &no}),
			db.URL("archive", db.URLOptions{Column: "archive_url", AllowedProtocols: []string{"ftp:"}}),
			db.URL("shortLink", db.URLOptions{Column: "short_url", MaxLength: &fixture.NarrowLength}),
			db.URL("verbatim", db.URLOptions{Column: "verbatim_url", Trim: &no}),
			db.URL("seeded", db.URLOptions{Column: "seeded_url", Default: &seeded}),
			db.URL("suggested", db.URLOptions{Column: "suggested_url", DefaultFactory: func() *string { return &suggested }}),
			db.URL("favicon", db.URLOptions{Column: "favicon_url", Default: &favicon}),
		},
	})
	schemaOK(t, err)
	return model
}

// writeURLReviews verifies raw request rules and model errors through the ordinary write path.
func writeURLReviews(t *testing.T, pool *sql.DB, fixture urlReviewFixture) {
	t.Helper()
	ctx := t.Context()
	model := urlReviewModel(t, "go", fixture)
	empty, err := migrations.NewSnapshot()
	schemaOK(t, err)
	snapshot, err := db.ModelSnapshot(model)
	schemaOK(t, err)
	step := generateSchemaMigration(t, empty, snapshot, "20261214000101_review_urls")
	schemaOK(t, runSchemaMigration(pool, t, snapshot, step))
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
		result := validation.Validate(map[string]any{entry.Field: entry.Input}, validation.Rules{entry.Field: rules[entry.Field]})
		var failures []string
		for _, failure := range result.Errors {
			failures = append(failures, string(failure.Rule))
		}
		if !slices.Equal(failures, entry.Rules) {
			t.Fatalf("%s input %v returned %v, want %v", entry.Field, entry.Input, failures, entry.Rules)
		}
	}
	for _, entry := range fixture.Cases {
		record, err := model.New(pool)
		schemaOK(t, err)
		schemaOK(t, record.Set("id", entry.ID))
		schemaOK(t, record.Fill(entry.Input))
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
		var failure *db.FieldError
		if !errors.As(err, &failure) || failure.Field != rejection.Field || failure.Code != code {
			t.Fatalf("saving %s returned %v, want %s", rejection.Field, err, code)
		}
		reloaded, err := query.First(ctx)
		schemaOK(t, err)
		if !reflect.DeepEqual(reloaded.Project(), before) {
			t.Fatalf("rejected %s write changed storage", rejection.Field)
		}
	}
}

// readURLReviews proves reciprocal hydration and field-aware predicates against every producer.
func readURLReviews(t *testing.T, pool *sql.DB, fixture urlReviewFixture) {
	t.Helper()
	ctx := t.Context()
	first, second := fixture.Cases[0], fixture.Cases[1]
	for _, edition := range []string{"typescript", "go", "rust"} {
		query := urlReviewModel(t, edition, fixture).Query(pool)
		for _, entry := range append(slices.Clone(fixture.Cases), fixture.Legacy...) {
			review, err := query.Where("id", entry.ID).First(ctx)
			schemaOK(t, err)
			for field, fallback := range fixture.SavedDefaults {
				expected, exists := entry.Output[field]
				if !exists {
					expected = fallback
				}
				if actual, loaded := review.Value(field); !loaded || actual != expected {
					t.Fatalf("%s %s %s was %v, want %v", edition, entry.ID, field, actual, expected)
				}
			}
			if actual, loaded := review.Value("target"); !loaded || actual != entry.Output["target"] {
				t.Fatalf("%s %s target was %v, want %v", edition, entry.ID, actual, entry.Output["target"])
			}
		}
		for _, lookup := range fixture.Lookups {
			assertURLMatches(t, query.Where(lookup.Field, lookup.Input), lookup.IDs)
		}
		loaded, err := query.Where("id", first.ID).First(ctx)
		schemaOK(t, err)
		target, _ := loaded.Value("target")
		assertURLMatches(t, query.WhereIn("target", target, second.Input["target"]), []string{first.ID, second.ID})
		nullDefault, err := query.WhereNull("seeded").OrderBy("id", false).First(ctx)
		schemaOK(t, err)
		if nullDefault.Key() != second.ID {
			t.Fatalf("%s SQL NULL lookup returned %v", edition, nullDefault.Key())
		}
	}
}

// assertURLMatches checks the identities selected by a URL predicate.
func assertURLMatches(t *testing.T, query db.Query, expected []string) {
	t.Helper()
	rows, err := query.OrderBy("id", false).All(t.Context())
	schemaOK(t, err)
	ids := make([]string, 0, len(rows))
	for _, row := range rows {
		id, ok := row.Key().(string)
		if !ok {
			t.Fatalf("review key was %T", row.Key())
		}
		ids = append(ids, id)
	}
	if !slices.Equal(ids, expected) {
		t.Fatalf("lookup returned %v, want %v", ids, expected)
	}
}
