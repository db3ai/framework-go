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

type choiceReviewFixture struct {
	Version                          int
	Stages, Modes, Channels, Formats []string
	DefaultStage, DefaultDelivery    string
	Approval                         struct{ ID, Input string }
	Cases                            []choiceReviewCase
	Legacy, LegacyNull, SQLDefaults  choiceReviewCase
	Rejected                         []struct {
		Field, Code string
		Input       any
	}
}

type choiceReviewCase struct {
	ID            string
	Input, Output map[string]any
}

// TestInteroperableChoiceFields uses the public Go choice field on shared MariaDB records.
func TestInteroperableChoiceFields(t *testing.T) {
	pool := modelFieldContractDB(t, "DB3_TEST_CHOICE_FIELDS_URL", "db3_choice_")
	file, err := os.Open(filepath.Join(os.Getenv("DB3_CONTRACTS_DIR"), "fixtures", "choice-fields-v1.json"))
	schemaOK(t, err)
	defer file.Close()
	var fixture choiceReviewFixture
	decoder := json.NewDecoder(file)
	decoder.UseNumber()
	schemaOK(t, decoder.Decode(&fixture))
	if fixture.Version != 1 || len(fixture.Cases) < 4 {
		t.Fatal("invalid choice-field fixture")
	}
	switch os.Getenv("DB3_TEST_CHOICE_FIELDS_PHASE") {
	case "write":
		writeChoiceReviews(t, pool, fixture)
	case "read":
		readChoiceReviews(t, pool, fixture)
	default:
		t.Fatal("select the write or read phase")
	}
}

// choiceReviewModel declares the same review schema through each producer's data.
func choiceReviewModel(t *testing.T, edition string, fixture choiceReviewFixture) *db.Model {
	t.Helper()
	model, err := db.DefineModel(db.ModelOptions{
		Table: "db3_choice_review_" + edition, Primary: "id",
		Fillable: []string{"stage", "mode", "channel", "format", "delivery"},
		Fields: []db.Field{
			db.ULID("id", "id", false),
			db.Choice("stage", db.ChoiceOptions{
				Column: "review_stage", Choices: fixture.Stages, CaseInsensitive: true, Default: &fixture.DefaultStage, Length: 24,
			}).WithLabel("Review stage"),
			db.Choice("mode", db.ChoiceOptions{Column: "launch_mode", Choices: fixture.Modes, Required: true, Length: 16}),
			db.Choice("channel", db.ChoiceOptions{Choices: fixture.Channels, PreserveWhitespace: true, Length: 16}),
			db.Choice("format", db.ChoiceOptions{Choices: fixture.Formats, Length: 24, MaxLength: 5}),
			db.Choice("delivery", db.ChoiceOptions{Choices: []string{"Immediate", "Digest"}, Length: 16,
				DefaultFunc: func() string { return fixture.DefaultDelivery }}),
		},
		Indexes: []migrations.SchemaIndex{{Name: "review_stage_lookup", Columns: []string{"stage"}}},
	})
	schemaOK(t, err)
	return model
}

// writeChoiceReviews applies the model's migrations and checks its request and record boundaries.
func writeChoiceReviews(t *testing.T, pool *sql.DB, fixture choiceReviewFixture) {
	t.Helper()
	ctx := t.Context()
	model := choiceReviewModel(t, "go", fixture)
	empty, err := migrations.NewSnapshot()
	schemaOK(t, err)
	snapshot, err := db.ModelSnapshot(model)
	schemaOK(t, err)
	step := generateSchemaMigration(t, empty, snapshot, "20261214000201_review_choices")
	schemaOK(t, runSchemaMigration(pool, t, snapshot, step))
	_, err = db.WriteFieldSettings(ctx, pool, model)
	schemaOK(t, err)
	newReview, err := model.New(pool)
	schemaOK(t, err)
	if stage, ok := newReview.Value("stage"); !ok || stage != fixture.DefaultStage {
		t.Fatalf("new record changed the configured stage default: %v", stage)
	}
	rules := model.ValidationRules()
	if !validation.Validate(map[string]any{"stage": "Approved", "mode": "manual"}, rules).Valid() {
		t.Fatal("the advertised choices did not pass request validation")
	}
	checked := validation.Validate(map[string]any{"stage": "approved", "mode": "manual"}, rules)
	if !slices.ContainsFunc(checked.Errors, func(failure validation.Failure) bool {
		return failure.Field == "stage" && failure.Rule == "in"
	}) {
		t.Fatal("request validation accepted a token outside the declared choices")
	}
	for _, entry := range fixture.Cases {
		review, err := model.New(pool)
		schemaOK(t, err)
		schemaOK(t, review.Set("id", entry.ID))
		schemaOK(t, review.Fill(entry.Input))
		schemaOK(t, review.Save(ctx))
	}
	pending, err := model.Query(pool).Where("id", fixture.Approval.ID).First(ctx)
	schemaOK(t, err)
	if stage, _ := pending.Value("stage"); stage != "Pending" {
		t.Fatalf("expected a pending review before approval, got %v", stage)
	}
	schemaOK(t, pending.Set("stage", fixture.Approval.Input))
	schemaOK(t, pending.Save(ctx))
	for _, rejected := range fixture.Rejected {
		review, err := model.Query(pool).Where("id", fixture.Cases[0].ID).First(ctx)
		schemaOK(t, err)
		before := review.Project()
		var failure *db.FieldError
		if err := review.Set(rejected.Field, rejected.Input); !errors.As(err, &failure) ||
			failure.Field != rejected.Field || failure.Code != rejected.Code || !reflect.DeepEqual(review.Project(), before) {
			t.Fatalf("invalid %s assignment changed saved state: %v", rejected.Field, err)
		}
	}
}

// readChoiceReviews verifies stored values and legacy lookups through the same public model API.
func readChoiceReviews(t *testing.T, pool *sql.DB, fixture choiceReviewFixture) {
	t.Helper()
	ctx := t.Context()
	for _, edition := range []string{"typescript", "go", "rust"} {
		model := choiceReviewModel(t, edition, fixture)
		for _, entry := range slices.Concat(fixture.Cases, []choiceReviewCase{fixture.Legacy, fixture.LegacyNull, fixture.SQLDefaults}) {
			review, err := model.Query(pool).Where("id", entry.ID).First(ctx)
			schemaOK(t, err)
			projected := review.Project()
			delete(projected, "id")
			if !reflect.DeepEqual(projected, entry.Output) {
				t.Fatalf("%s %s projected %v, want %v", edition, entry.ID, projected, entry.Output)
			}
		}
		approved, err := model.Query(pool).Where("stage", fixture.Approval.Input).First(ctx)
		schemaOK(t, err)
		if approved.Key() != fixture.Approval.ID {
			t.Fatalf("%s did not query the normalized review stage", edition)
		}
		fallback, err := model.Query(pool).Where("id", fixture.Cases[3].ID).Where("stage", nil).First(ctx)
		schemaOK(t, err)
		if stage, _ := fallback.Value("stage"); stage != "Pending" {
			t.Fatalf("%s did not use the stage fallback in the lookup: %v", edition, stage)
		}
		legacy, err := model.Query(pool).Where("format", fixture.Legacy.Output["format"]).First(ctx)
		schemaOK(t, err)
		if legacy.Key() != fixture.Legacy.ID {
			t.Fatalf("%s failed to query an older choice beyond its current write bound", edition)
		}
	}
}
