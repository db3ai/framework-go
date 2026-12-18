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
)

type jsonReviewFixture struct {
	Version         int
	Defaults        map[string]any
	UpdatedSettings map[string]any
	LargeReport     struct {
		Unit   string
		Repeat int
	}
	Cases          []jsonReviewCase
	Legacy         jsonReviewCase
	InvalidLegacy  jsonReviewCase
	DocumentLookup struct {
		ID, Legacy, LegacyReordered, LegacySpaced, Input, Equivalent, Reordered string
		DecodedID                                                               string
		DecodedInput                                                            map[string]any
	}
	Rejected []struct {
		Field, Code string
		Input       any
	}
}

var jsonReviewFields = []string{"settings", "outcome", "checkpoint", "report"}

type jsonReviewCase struct {
	ID            string
	Input, Output map[string]any
	LargeReport   bool
}

// TestInteroperableJSONFields verifies all three storage variants through ordinary Go records.
func TestInteroperableJSONFields(t *testing.T) {
	pool := modelFieldContractDB(t, "DB3_TEST_JSON_FIELDS_URL", "db3_json_")
	data, err := os.ReadFile(filepath.Join(os.Getenv("DB3_CONTRACTS_DIR"), "fixtures", "json-fields-v1.json"))
	schemaOK(t, err)
	var fixture jsonReviewFixture
	schemaOK(t, json.Unmarshal(data, &fixture))
	if fixture.Version != 1 || len(fixture.Cases) < 5 {
		t.Fatal("invalid JSON field fixture")
	}
	switch os.Getenv("DB3_TEST_JSON_FIELDS_PHASE") {
	case "write":
		writeJSONReviews(t, pool, fixture)
	case "read":
		readJSONReviews(t, pool, fixture)
	default:
		t.Fatal("select the write or read phase")
	}
}

// jsonReviewModel composes native and text-backed fields over each producer's table.
func jsonReviewModel(t *testing.T, edition string, fixture jsonReviewFixture) *db.Model {
	t.Helper()
	model, err := db.DefineModel(db.ModelOptions{
		Table: "db3_json_reviews_" + edition, Primary: "id",
		Fillable: []string{"settings", "outcome", "checkpoint", "report"},
		Fields: []db.Field{
			db.ULID("id", "id", false),
			db.JSON("settings", db.JSONOptions{Column: "settings_doc", Required: true, Default: fixture.Defaults["settings"]}),
			db.JSON("outcome", db.JSONOptions{Column: "review_result"}),
			db.JSON("checkpoint", db.JSONOptions{Column: "checkpoint_doc", Storage: db.JSONText,
				DefaultFactory: func() any { return fixture.Defaults["checkpoint"] }}),
			db.JSON("report", db.JSONOptions{Column: "report_doc", Storage: db.JSONLongText, Default: fixture.Defaults["report"]}),
		},
	})
	schemaOK(t, err)
	return model
}

// writeJSONReviews verifies defaults, independent projections and failed writes on loaded records.
func writeJSONReviews(t *testing.T, pool *sql.DB, fixture jsonReviewFixture) {
	t.Helper()
	ctx := t.Context()
	model := jsonReviewModel(t, "go", fixture)
	empty, err := migrations.NewSnapshot()
	schemaOK(t, err)
	snapshot, err := db.ModelSnapshot(model)
	schemaOK(t, err)
	step := generateSchemaMigration(t, empty, snapshot, "20261214000401_review_json_fields")
	schemaOK(t, runSchemaMigration(pool, t, snapshot, step))
	_, err = db.WriteFieldSettings(ctx, pool, model)
	schemaOK(t, err)

	independent, err := model.New(pool)
	schemaOK(t, err)
	public, visible := independent.Value("settings")
	document, typed := public.(json.RawMessage)
	if !visible || !typed || len(document) == 0 {
		t.Fatal("the settings default did not expose an independent JSON document")
	}
	document[0] = '['
	for i, entry := range fixture.Cases {
		record, err := model.New(pool)
		schemaOK(t, err)
		schemaOK(t, record.Set("id", entry.ID))
		schemaOK(t, record.Fill(entry.Input))
		if entry.LargeReport {
			schemaOK(t, record.Set("report", largeReviewReport(fixture)))
		}
		schemaOK(t, record.Save(ctx))
		if i == 0 {
			schemaOK(t, record.Set("settings", fixture.UpdatedSettings))
			schemaOK(t, record.Save(ctx))
		}
	}
	lookup, err := model.New(pool)
	schemaOK(t, err)
	schemaOK(t, lookup.Set("id", fixture.DocumentLookup.ID))
	for _, field := range jsonReviewFields {
		schemaOK(t, lookup.Set(field, fixture.DocumentLookup.Input))
	}
	schemaOK(t, lookup.Save(ctx))
	decoded, err := model.New(pool)
	schemaOK(t, err)
	schemaOK(t, decoded.Set("id", fixture.DocumentLookup.DecodedID))
	for _, field := range jsonReviewFields {
		schemaOK(t, decoded.Set(field, fixture.DocumentLookup.DecodedInput))
	}
	schemaOK(t, decoded.Save(ctx))
	if !reflect.DeepEqual(jsonReviewProjection(t, independent)["settings"], fixture.Defaults["settings"]) {
		t.Fatal("an independent settings default changed")
	}
	for _, rejected := range fixture.Rejected {
		current, err := model.Query(pool).Where("id", fixture.Cases[0].ID).First(ctx)
		schemaOK(t, err)
		before := jsonReviewProjection(t, current)
		var failure *db.FieldError
		if err := current.Set(rejected.Field, rejected.Input); !errors.As(err, &failure) ||
			failure.Field != rejected.Field || failure.Code != rejected.Code || !reflect.DeepEqual(jsonReviewProjection(t, current), before) {
			t.Fatalf("invalid %s assignment changed saved state: %v", rejected.Field, err)
		}
	}
}

// readJSONReviews reads every writer's values and checks field-normalized predicates and invalid legacy text.
func readJSONReviews(t *testing.T, pool *sql.DB, fixture jsonReviewFixture) {
	t.Helper()
	ctx := t.Context()
	for _, edition := range []string{"typescript", "go", "rust"} {
		model := jsonReviewModel(t, edition, fixture)
		for _, entry := range append(append([]jsonReviewCase{}, fixture.Cases...), fixture.Legacy) {
			review, err := model.Query(pool).Where("id", entry.ID).First(ctx)
			schemaOK(t, err)
			projected := jsonReviewProjection(t, review)
			delete(projected, "id")
			if entry.LargeReport {
				if !reflect.DeepEqual(projected["report"], largeReviewReport(fixture)) {
					t.Fatalf("%s truncated the long JSON report", edition)
				}
				delete(projected, "report")
			}
			if !reflect.DeepEqual(projected, entry.Output) {
				t.Fatalf("%s %s projected %v, want %v", edition, entry.ID, projected, entry.Output)
			}
		}
		for i, queryValue := range []any{fixture.Cases[0].Input["outcome"], `"accepted"`, false} {
			matched, err := model.Query(pool).Where("outcome", queryValue).First(ctx)
			schemaOK(t, err)
			if matched.Key() != fixture.Cases[i].ID {
				t.Fatalf("%s looked up the wrong JSON value for fixture row %d", edition, i)
			}
		}
		sqlNull, err := model.Query(pool).Where("id", fixture.Cases[1].ID).Where("checkpoint", "null").First(ctx)
		schemaOK(t, err)
		if !reflect.DeepEqual(jsonReviewProjection(t, sqlNull)["checkpoint"], fixture.Defaults["checkpoint"]) {
			t.Fatalf("%s lost the application default for SQL NULL", edition)
		}
		checkJSONReviewLookups(t, model.Query(pool), fixture)
		_, err = model.Query(pool).Where("id", fixture.InvalidLegacy.ID).First(ctx)
		var failure *db.FieldError
		if !errors.As(err, &failure) || failure.Field != "report" || failure.Code != "json" {
			t.Fatalf("%s read an invalid legacy JSON report: %v", edition, err)
		}
	}
}

// checkJSONReviewLookups exercises MariaDB text equality without hydrating the compared columns.
func checkJSONReviewLookups(t *testing.T, query db.Query, fixture jsonReviewFixture) {
	t.Helper()
	ctx := t.Context()
	lookup := fixture.DocumentLookup
	original, err := query.Where("id", lookup.ID).First(ctx)
	schemaOK(t, err)
	reordered, err := query.Where("id", lookup.LegacyReordered).First(ctx)
	schemaOK(t, err)
	decoded, err := query.Where("id", lookup.DecodedID).First(ctx)
	schemaOK(t, err)
	for _, field := range jsonReviewFields {
		candidates := query.Select("id").OrderBy("id", false)
		equal, err := candidates.Where(field, lookup.Equivalent).All(ctx)
		schemaOK(t, err)
		if ids := jsonReviewIDs(equal); !slices.Equal(ids, []any{lookup.ID, lookup.Legacy}) {
			t.Fatalf("%s JSON equality matched %v", field, ids)
		}
		either, err := candidates.WhereIn(field, lookup.Input, lookup.Reordered).All(ctx)
		schemaOK(t, err)
		if ids := jsonReviewIDs(either); !slices.Equal(ids, []any{lookup.ID, lookup.Legacy, lookup.LegacyReordered}) {
			t.Fatalf("%s JSON membership matched %v", field, ids)
		}
		count, err := query.Where("id", lookup.LegacySpaced).Where(field, lookup.Input).Count(ctx)
		schemaOK(t, err)
		if count != 0 {
			t.Fatalf("%s matched a differently serialized legacy row", field)
		}
		originalValue := jsonReviewValue(t, original, field)
		reorderedValue := jsonReviewValue(t, reordered, field)
		decodedValue := jsonReviewValue(t, decoded, field)
		loaded, err := candidates.Where(field, originalValue).All(ctx)
		schemaOK(t, err)
		if ids := jsonReviewIDs(loaded); !slices.Equal(ids, []any{lookup.ID, lookup.Legacy}) {
			t.Fatalf("%s using a reloaded value matched %v", field, ids)
		}
		loadedMembership, err := candidates.WhereIn(field, originalValue, reorderedValue, decodedValue).All(ctx)
		schemaOK(t, err)
		if ids := jsonReviewIDs(loadedMembership); !slices.Equal(ids, []any{lookup.ID, lookup.Legacy, lookup.LegacyReordered, lookup.DecodedID}) {
			t.Fatalf("%s using reloaded values matched %v", field, ids)
		}
		mapped, err := candidates.Where(field, lookup.DecodedInput).First(ctx)
		schemaOK(t, err)
		if mapped.Key() != lookup.DecodedID {
			t.Fatalf("%s using a decoded map matched %v", field, mapped.Key())
		}
	}
}

// jsonReviewValue obtains the normal record value with its actual JSON representation.
func jsonReviewValue(t *testing.T, record *db.Record, field string) any {
	t.Helper()
	value, loaded := record.Value(field)
	if !loaded {
		t.Fatalf("%s was not loaded", field)
	}
	return value
}

// jsonReviewIDs returns IDs in the ordering already applied by the query.
func jsonReviewIDs(rows []*db.Record) []any {
	ids := make([]any, 0, len(rows))
	for _, row := range rows {
		ids = append(ids, row.Key())
	}
	return ids
}

// jsonReviewProjection compares the record's rendered JSON values instead of Go wrapper types.
func jsonReviewProjection(t *testing.T, record *db.Record) map[string]any {
	t.Helper()
	document, err := json.Marshal(record)
	schemaOK(t, err)
	var projected map[string]any
	schemaOK(t, json.Unmarshal(document, &projected))
	return projected
}

// largeReviewReport exceeds the capacity of a conventional TEXT column.
func largeReviewReport(fixture jsonReviewFixture) map[string]any {
	return map[string]any{"evidence": strings.Repeat(fixture.LargeReport.Unit, fixture.LargeReport.Repeat)}
}
