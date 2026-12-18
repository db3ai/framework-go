package db_test

import (
	"database/sql"
	"encoding/json"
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

type emailReviewFixture struct {
	Version        int
	LimitedWidth   int
	LimitedMaximum int
	Defaults       map[string]string
	SavedDefaults  map[string]any
	LongAddress    struct {
		ID, Local, Suffix string
		Repeat            int
	}
	Cases    []emailReview
	Legacy   []emailReview
	Requests []emailRequestCheck
	Rejected []struct {
		Field string
		Input any
		Code  string
	}
	Lookups []struct {
		Field string
		Input any
		IDs   []string
	}
}

type emailReview struct {
	ID     string
	Input  map[string]any
	Output map[string]any
}

type emailRequestCheck struct {
	Field string
	Input any
	Rules []string
}

// TestInteroperableEmailFields exercises application email fields on a disposable MariaDB schema.
func TestInteroperableEmailFields(t *testing.T) {
	pool := modelFieldContractDB(t, "DB3_TEST_EMAIL_FIELDS_URL", "db3_email_")
	data, err := os.ReadFile(filepath.Join(os.Getenv("DB3_CONTRACTS_DIR"), "fixtures", "email-fields-v1.json"))
	schemaOK(t, err)
	var fixture emailReviewFixture
	schemaOK(t, json.Unmarshal(data, &fixture))
	if fixture.Version != 1 || len(fixture.Cases) < 2 || len(fixture.Legacy) == 0 {
		t.Fatal("invalid email field fixture")
	}
	switch os.Getenv("DB3_TEST_EMAIL_FIELDS_PHASE") {
	case "write":
		writeEmailReviews(t, pool, fixture)
	case "read":
		readEmailReviews(t, pool, fixture)
	default:
		t.Fatal("select the write or read phase")
	}
}

// longReviewAddress supplies the fixture's distinct model and request boundary.
func (fixture emailReviewFixture) longReviewAddress() string {
	return strings.Repeat(fixture.LongAddress.Local, fixture.LongAddress.Repeat) + fixture.LongAddress.Suffix
}

// emailReviewModel declares case policy and defaults independently of the identity mailbox.
func emailReviewModel(t *testing.T, edition string, fixture emailReviewFixture) *db.Model {
	t.Helper()
	no := false
	caseWidth, backupLimit := 40, 90
	seeded, suggested := fixture.Defaults["seeded"], fixture.Defaults["suggested"]
	model, err := db.DefineModel(db.ModelOptions{
		Table: "db3_email_review_" + edition, Primary: "id",
		Fillable: []string{"contact", "backup", "casePreserving", "verbatim", "limited", "seeded", "suggested"},
		Fields: []db.Field{
			db.ULID("id", "id", true),
			db.EmailAddress("contact", db.EmailOptions{
				StringOptions: db.StringOptions{Column: "contact_email", Required: true},
			}).WithLabel("Review contact"),
			db.EmailAddress("backup", db.EmailOptions{
				StringOptions: db.StringOptions{Column: "backup_email", MaxLength: &backupLimit},
			}),
			db.EmailAddress("casePreserving", db.EmailOptions{
				StringOptions: db.StringOptions{Column: "case_email", Length: &caseWidth}, Lowercase: &no,
			}),
			db.EmailAddress("verbatim", db.EmailOptions{
				StringOptions: db.StringOptions{Column: "verbatim_email", Trim: &no}, Lowercase: &no,
			}),
			db.EmailAddress("limited", db.EmailOptions{
				StringOptions: db.StringOptions{
					Column: "limited_email", Required: true, Length: &fixture.LimitedWidth, MaxLength: &fixture.LimitedMaximum,
				},
			}),
			db.EmailAddress("seeded", db.EmailOptions{
				StringOptions: db.StringOptions{Column: "seeded_email", Default: &seeded},
			}),
			db.EmailAddress("suggested", db.EmailOptions{
				StringOptions: db.StringOptions{Column: "suggested_email", DefaultFactory: func() *string { return &suggested }},
			}),
		},
	})
	schemaOK(t, err)
	return model
}

// writeEmailReviews verifies request syntax, field writes, and unchanged storage after rejection.
func writeEmailReviews(t *testing.T, pool *sql.DB, fixture emailReviewFixture) {
	t.Helper()
	ctx := t.Context()
	model := emailReviewModel(t, "go", fixture)
	empty, err := migrations.NewSnapshot()
	schemaOK(t, err)
	snapshot, err := db.ModelSnapshot(model)
	schemaOK(t, err)
	step := generateSchemaMigration(t, empty, snapshot, "20261214000101_review_email")
	schemaOK(t, runSchemaMigration(pool, t, snapshot, step))
	_, err = db.WriteFieldSettings(ctx, pool, model)
	schemaOK(t, err)
	initial, err := model.New(pool)
	schemaOK(t, err)
	for name, expected := range fixture.SavedDefaults {
		if actual, loaded := initial.Value(name); !loaded || actual != expected {
			t.Fatalf("%s default was %v, want %v", name, actual, expected)
		}
	}
	rules := model.ValidationRules()
	longAddress := fixture.longReviewAddress()
	requests := append(slices.Clone(fixture.Requests), emailRequestCheck{"contact", longAddress, []string{"email"}})
	for _, entry := range requests {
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
		review, err := model.New(pool)
		schemaOK(t, err)
		schemaOK(t, review.Set("id", entry.ID))
		schemaOK(t, review.Fill(entry.Input))
		if entry.ID == fixture.LongAddress.ID {
			schemaOK(t, review.Set("contact", longAddress))
		}
		schemaOK(t, review.Save(ctx))
	}
	query := model.Query(pool).Where("id", fixture.Cases[0].ID)
	for _, rejection := range fixture.Rejected {
		review, err := query.First(ctx)
		schemaOK(t, err)
		before := review.Project()
		err = review.Set(rejection.Field, rejection.Input)
		code := rejection.Code
		if code == "coercion" {
			code = "string"
			if !reflect.DeepEqual(review.Project(), before) {
				t.Fatalf("failed coercion changed %s", rejection.Field)
			}
		} else {
			schemaOK(t, err)
			err = review.Save(ctx)
		}
		assertTextFieldError(t, err, rejection.Field, code)
		reloaded, err := query.First(ctx)
		schemaOK(t, err)
		if !reflect.DeepEqual(reloaded.Project(), before) {
			t.Fatalf("rejected %s update changed storage", rejection.Field)
		}
	}
}

// readEmailReviews proves literal hydration and field query conversion across all three writers.
func readEmailReviews(t *testing.T, pool *sql.DB, fixture emailReviewFixture) {
	t.Helper()
	ctx := t.Context()
	first, second := fixture.Cases[0], fixture.Cases[1]
	for _, edition := range []string{"typescript", "go", "rust"} {
		query := emailReviewModel(t, edition, fixture).Query(pool)
		for _, entry := range append(slices.Clone(fixture.Cases), fixture.Legacy...) {
			review, err := query.Where("id", entry.ID).First(ctx)
			schemaOK(t, err)
			expected := make(map[string]any, len(fixture.SavedDefaults)+2)
			for name, value := range fixture.SavedDefaults {
				expected[name] = value
			}
			for name, value := range entry.Output {
				expected[name] = value
			}
			if entry.ID == fixture.LongAddress.ID {
				expected["contact"] = strings.ToLower(fixture.longReviewAddress())
			}
			for name, wanted := range expected {
				if actual, loaded := review.Value(name); !loaded || actual != wanted {
					t.Fatalf("%s %s %s did not match", edition, entry.ID, name)
				}
			}
		}
		for _, lookup := range fixture.Lookups {
			assertTextMatches(t, query.Where(lookup.Field, lookup.Input), lookup.IDs)
		}
		review, err := query.Where("id", first.ID).First(ctx)
		schemaOK(t, err)
		contact, _ := review.Value("contact")
		assertTextMatches(t, query.WhereIn("contact", contact, second.Input["contact"]), []string{first.ID, second.ID})
		nullDefault, err := query.WhereNull("seeded").OrderBy("id", false).First(ctx)
		schemaOK(t, err)
		if nullDefault.Key() != second.ID {
			t.Fatalf("%s SQL NULL lookup returned %v", edition, nullDefault.Key())
		}
	}
}
