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

type stringListReviewFixture struct {
	Version       int
	Limit         int
	Defaults      map[string][]string
	SavedDefaults map[string][]string
	Cases         []stringListReview
	Legacy        []stringListReview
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
}

type stringListReview struct {
	ID     string
	Input  map[string]any
	Output map[string][]string
}

// TestInteroperableStringLists writes and reads Notes review tags using the public Go field.
func TestInteroperableStringLists(t *testing.T) {
	pool := modelFieldContractDB(t, "DB3_TEST_LIST_FIELDS_URL", "db3_list_")
	data, err := os.ReadFile(filepath.Join(os.Getenv("DB3_CONTRACTS_DIR"), "fixtures", "list-fields-v1.json"))
	schemaOK(t, err)
	var fixture stringListReviewFixture
	schemaOK(t, json.Unmarshal(data, &fixture))
	if fixture.Version != 1 || len(fixture.Cases) < 4 || len(fixture.Legacy) != 3 {
		t.Fatal("invalid string list fixture")
	}
	switch os.Getenv("DB3_TEST_LIST_FIELDS_PHASE") {
	case "write":
		writeStringListReviews(t, pool, fixture)
	case "read":
		readStringListReviews(t, pool, fixture)
	default:
		t.Fatal("select the write or read phase")
	}
}

// stringListReviewModel binds the same schema and validation rules over every producer's table.
func stringListReviewModel(t *testing.T, edition string, fixture stringListReviewFixture) *db.Model {
	t.Helper()
	zero := 0
	model, err := db.DefineModel(db.ModelOptions{
		Table: "db3_list_review_" + edition, Primary: "id",
		Fillable: []string{"tags", "shortlist", "requiredTags", "disabled", "seeded", "suggested"},
		Fields: []db.Field{
			db.ULID("id", "id", true),
			db.StringList("tags", db.StringListOptions{Column: "review_tags"}).WithLabel("Review tags"),
			db.StringList("shortlist", db.StringListOptions{Column: "shortlisted_tags", MaxItems: &fixture.Limit}),
			db.StringList("requiredTags", db.StringListOptions{
				Column: "required_tags", Required: true, MaxItems: &fixture.Limit, RejectOverflow: true,
			}),
			db.StringList("disabled", db.StringListOptions{Column: "disabled_tags", MaxItems: &zero}),
			db.StringList("seeded", db.StringListOptions{Column: "seeded_tags", Default: fixture.Defaults["seeded"]}),
			db.StringList("suggested", db.StringListOptions{Column: "suggested_tags", DefaultFactory: func() []string {
				return fixture.Defaults["suggested"]
			}}),
		},
	})
	schemaOK(t, err)
	return model
}

// writeStringListReviews checks the model schema, raw request rules, independent defaults and failed writes.
func writeStringListReviews(t *testing.T, pool *sql.DB, fixture stringListReviewFixture) {
	t.Helper()
	ctx := t.Context()
	model := stringListReviewModel(t, "go", fixture)
	empty, err := migrations.NewSnapshot()
	schemaOK(t, err)
	snapshot, err := db.ModelSnapshot(model)
	schemaOK(t, err)
	step := generateSchemaMigration(t, empty, snapshot, "20261214000101_review_lists")
	schemaOK(t, runSchemaMigration(pool, t, snapshot, step))
	_, err = db.WriteFieldSettings(ctx, pool, model)
	schemaOK(t, err)

	initial, err := model.New(pool)
	schemaOK(t, err)
	for _, name := range []string{"seeded", "suggested"} {
		items, _ := initial.Value(name)
		if !reflect.DeepEqual(items, fixture.Defaults[name]) {
			t.Fatalf("%s did not expose the configured list default: %v", name, items)
		}
		detached := items.([]string)
		detached[0] = "changed"
		again, _ := initial.Value(name)
		if !reflect.DeepEqual(again, fixture.Defaults[name]) {
			t.Fatalf("%s returned shared mutable state", name)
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
			t.Fatalf("%s request rules were %v, want %v", entry.Field, failures, entry.Rules)
		}
	}
	for _, entry := range fixture.Cases {
		record, err := model.New(pool)
		schemaOK(t, err)
		schemaOK(t, record.Set("id", entry.ID))
		schemaOK(t, record.Fill(entry.Input))
		schemaOK(t, record.Save(ctx))
	}
	for _, entry := range fixture.Rejected {
		review, err := model.Query(pool).Where("id", fixture.Cases[0].ID).First(ctx)
		schemaOK(t, err)
		before := review.Project()
		err = review.Set(entry.Field, entry.Input)
		code := entry.Code
		if code == "maxItems" {
			schemaOK(t, err)
			err = review.Save(ctx)
		} else {
			if !reflect.DeepEqual(review.Project(), before) {
				t.Fatalf("invalid %s changed the review", entry.Field)
			}
			code = "json"
		}
		var failure *db.FieldError
		if !errors.As(err, &failure) || failure.Field != entry.Field || failure.Code != code {
			t.Fatalf("invalid %s returned %v", entry.Field, err)
		}
		reloaded, err := model.Query(pool).Where("id", review.Key()).First(ctx)
		schemaOK(t, err)
		if !reflect.DeepEqual(reloaded.Project(), before) {
			t.Fatalf("invalid %s changed stored data", entry.Field)
		}
	}
}

// readStringListReviews exercises hydration and field-aware queries against all three writers.
func readStringListReviews(t *testing.T, pool *sql.DB, fixture stringListReviewFixture) {
	t.Helper()
	ctx := t.Context()
	array, delimited, textual, empty := fixture.Cases[0], fixture.Cases[1], fixture.Cases[2], fixture.Cases[3]
	for _, edition := range []string{"typescript", "go", "rust"} {
		query := stringListReviewModel(t, edition, fixture).Query(pool)
		for _, entry := range append(slices.Clone(fixture.Cases), fixture.Legacy...) {
			record, err := query.Where("id", entry.ID).First(ctx)
			schemaOK(t, err)
			for field, fallback := range fixture.SavedDefaults {
				expected, exists := entry.Output[field]
				if !exists {
					expected = fallback
				}
				value, loaded := record.Value(field)
				if !loaded || !reflect.DeepEqual(value, expected) {
					t.Fatalf("%s %s %s was %v, want %v", edition, entry.ID, field, value, expected)
				}
			}
		}
		loaded, err := query.Where("id", textual.ID).First(ctx)
		schemaOK(t, err)
		tags, _ := loaded.Value("tags")
		assertStringListMatch(t, query.Where("tags", tags), textual.ID)
		assertStringListMatch(t, query.Where("shortlist", delimited.Input["shortlist"]), delimited.ID)
		assertStringListMatch(t, query.Where("requiredTags", "one,two,three"), fixture.Legacy[0].ID)
		assertStringListMatch(t, query.Where("id", empty.ID).Where("tags", nil), empty.ID)
		assertStringListMatch(t, query.WhereNull("tags"), fixture.Legacy[2].ID)
		matches, err := query.WhereIn("tags", array.Input["tags"], textual.Input["tags"]).OrderBy("id", false).All(ctx)
		schemaOK(t, err)
		if ids := stringListIDs(matches); !slices.Equal(ids, []any{array.ID, textual.ID}) {
			t.Fatalf("%s membership returned %v", edition, ids)
		}
	}
}

// assertStringListMatch confirms the expected review matches a field-aware predicate.
func assertStringListMatch(t *testing.T, query db.Query, id string) {
	t.Helper()
	record, err := query.First(t.Context())
	schemaOK(t, err)
	if record.Key() != id {
		t.Fatalf("lookup returned %v, want %s", record.Key(), id)
	}
}

// stringListIDs projects matching identities in the query's order.
func stringListIDs(records []*db.Record) []any {
	result := make([]any, 0, len(records))
	for _, record := range records {
		result = append(result, record.Key())
	}
	return result
}
