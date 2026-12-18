package db_test

import (
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/validation"
)

type relationshipFixture struct {
	Version         int
	Primary, Backup struct{ ID, Name string }
	MovedID         string
	Note, Other     struct{ ID, Title string }
}

// TestInteroperableLinkFields checks public relationship APIs in a disposable MariaDB schema.
func TestInteroperableLinkFields(t *testing.T) {
	pool := modelFieldContractDB(t, "DB3_TEST_LINK_FIELDS_URL", "db3_link_")
	data, err := os.ReadFile(filepath.Join(os.Getenv("DB3_CONTRACTS_DIR"), "fixtures", "link-fields-v1.json"))
	schemaOK(t, err)
	var fixture relationshipFixture
	schemaOK(t, json.Unmarshal(data, &fixture))
	if fixture.Version != 1 {
		t.Fatal("unsupported link fixture version")
	}
	switch os.Getenv("DB3_TEST_LINK_FIELDS_PHASE") {
	case "write":
		writeLinkedNotes(t, pool, fixture)
	case "read":
		readLinkedNotes(t, pool, fixture)
	default:
		t.Fatal("select the write or read phase")
	}
}

// linkedNoteModels declares the same mapped target key and foreign-key actions for every writer.
func linkedNoteModels(t *testing.T, edition string) (*db.Model, *db.Model) {
	t.Helper()
	width := 64
	reviewers, err := db.DefineModel(db.ModelOptions{
		Table: "db3_link_reviewers_" + edition, Primary: "reviewerKey",
		Fields: []db.Field{
			db.ULIDWithOptions("reviewerKey", db.ULIDOptions{Column: "member_key"}),
			db.String("name", db.StringOptions{Length: &width, Required: true}),
			db.String("privateMemo", db.StringOptions{Length: &width, Column: "private_memo"}).Hidden(),
		},
	})
	schemaOK(t, err)
	target := func() *db.Model { return reviewers }
	notes, err := db.DefineModel(db.ModelOptions{
		Table: "db3_link_notes_" + edition, Primary: "id", Fillable: []string{"reviewer", "backupReviewer"},
		Fields: []db.Field{
			db.ULIDWithOptions("id", db.ULIDOptions{}),
			db.String("title", db.StringOptions{Length: &width, Required: true}),
			db.Link("reviewer", target, db.LinkOptions{
				Column: "reviewer_ref", Required: true, OnDelete: "RESTRICT", OnUpdate: "CASCADE",
			}).WithLabel("Reviewer"),
			db.Link("backupReviewer", target, db.LinkOptions{
				Column: "backup_ref", OnDelete: "SET NULL", OnUpdate: "CASCADE",
			}).WithLabel("Backup reviewer"),
		},
	})
	schemaOK(t, err)
	return reviewers, notes
}

// writeLinkedNotes migrates the model schema and tests logical references through records and queries.
func writeLinkedNotes(t *testing.T, pool *sql.DB, fixture relationshipFixture) {
	t.Helper()
	ctx := t.Context()
	reviewers, notes := linkedNoteModels(t, "go")
	empty, err := migrations.NewSnapshot()
	schemaOK(t, err)
	snapshot, err := db.ModelSnapshot(reviewers, notes)
	schemaOK(t, err)
	step := generateSchemaMigration(t, empty, snapshot, "20261214000401_linked_reviews")
	schemaOK(t, runSchemaMigration(pool, t, snapshot, step))
	_, err = db.WriteFieldSettings(ctx, pool, reviewers, notes)
	schemaOK(t, err)

	for _, input := range []struct{ ID, Name string }{fixture.Primary, fixture.Backup} {
		reviewer, err := reviewers.New(pool)
		schemaOK(t, err)
		schemaOK(t, reviewer.Set("reviewerKey", input.ID))
		schemaOK(t, reviewer.Set("name", input.Name))
		schemaOK(t, reviewer.Set("privateMemo", "private review memo"))
		schemaOK(t, reviewer.Save(ctx))
	}
	backup := validationReview(t, reviewers.Query(pool).Where("reviewerKey", fixture.Backup.ID))
	shape := reviewKeyInput(fixture.Primary.ID)
	rules := notes.ValidationRules()
	want := validation.Rules{
		"reviewer":       {{Name: validation.Required}},
		"backupReviewer": {{Name: validation.Nullable}},
	}
	if !reflect.DeepEqual(rules, want) ||
		!validation.Validate(map[string]any{"reviewer": shape, "backupReviewer": nil}, rules).Valid() ||
		validation.Validate(map[string]any{"reviewer": nil}, rules).Valid() {
		t.Fatal("unexpected relationship request rules")
	}

	note, err := notes.New(pool)
	schemaOK(t, err)
	schemaOK(t, note.Set("id", fixture.Note.ID))
	schemaOK(t, note.Set("title", fixture.Note.Title))
	schemaOK(t, note.Fill(map[string]any{"reviewer": shape, "backupReviewer": backup}))
	ref, err := note.Reference("reviewer")
	schemaOK(t, err)
	if ref == nil || ref.ID() != fixture.Primary.ID {
		t.Fatal("record-shaped input did not resolve its logical reviewer key")
	}
	if _, loaded := ref.Loaded(); loaded {
		t.Fatal("an ID object acted as a loaded reviewer")
	}
	reviewer, err := ref.Load(ctx)
	schemaOK(t, err)
	assertRecordValue(t, reviewer, "name", fixture.Primary.Name)
	assertRecordValue(t, note, "reviewer", fixture.Primary.ID)
	if err := note.Set("reviewer", map[string]any{"member_key": fixture.Primary.ID}); err == nil {
		t.Fatal("a record-shaped input used the SQL column as its key")
	}
	assertRecordValue(t, note, "reviewer", fixture.Primary.ID)
	schemaOK(t, note.Save(ctx))
	count, err := notes.Query(pool).Where("reviewer", shape).Count(ctx)
	checkWriteCount(t, count, err, 1)
	lookup := notes.Query(pool).Where("id", fixture.Note.ID)
	count, err = lookup.Patch(ctx, map[string]any{"backupReviewer": map[string]any{"reviewerKey": nil}})
	checkWriteCount(t, count, err, 1)
	assertRecordValue(t, validationReview(t, lookup), "backupReviewer", nil)
	schemaOK(t, note.Set("backupReviewer", fixture.Backup.ID))
	schemaOK(t, note.Save(ctx))

	other, err := notes.New(pool)
	schemaOK(t, err)
	schemaOK(t, other.Set("id", fixture.Other.ID))
	schemaOK(t, other.Set("title", fixture.Other.Title))
	schemaOK(t, other.Set("reviewer", fixture.Primary.ID))
	schemaOK(t, other.Save(ctx))
}

// readLinkedNotes verifies cascade and null effects through every producer's public model.
func readLinkedNotes(t *testing.T, pool *sql.DB, fixture relationshipFixture) {
	t.Helper()
	ctx := t.Context()
	for _, edition := range []string{"typescript", "go", "rust"} {
		t.Run(edition, func(t *testing.T) {
			_, notes := linkedNoteModels(t, edition)
			ordinary := validationReview(t, notes.Query(pool).Where("id", fixture.Note.ID))
			assertRecordValue(t, ordinary, "reviewer", fixture.MovedID)
			assertRecordValue(t, ordinary, "backupReviewer", nil)
			ref, err := ordinary.Reference("reviewer")
			schemaOK(t, err)
			if _, loaded := ref.Loaded(); loaded {
				t.Fatal("ordinary query loaded the target")
			}
			rows, err := notes.Query(pool).Where("reviewer", reviewKeyInput(fixture.MovedID)).
				WithRelation("reviewer").WithRelation("backupReviewer").OrderBy("id", false).All(ctx)
			schemaOK(t, err)
			if len(rows) != 2 {
				t.Fatalf("expected two linked notes, got %d", len(rows))
			}
			assertRecordValue(t, rows[0], "id", fixture.Note.ID)
			assertRecordValue(t, rows[1], "id", fixture.Other.ID)
			var shared *db.Record
			for _, row := range rows {
				projection := row.Project()
				want := map[string]any{"reviewerKey": fixture.MovedID, "name": fixture.Primary.Name}
				if !reflect.DeepEqual(projection["reviewer"], want) || projection["backupReviewer"] != nil {
					t.Fatal("incorrect public link projection")
				}
				reference, err := row.Reference("reviewer")
				schemaOK(t, err)
				reviewer, loaded := reference.Loaded()
				if !loaded || reviewer == nil || (shared != nil && shared != reviewer) {
					t.Fatal("batch expansion did not share the loaded reviewer")
				}
				shared = reviewer
			}
		})
	}
}

// reviewKeyInput uses a logical key in a shape produced by decoding JSON requests.
func reviewKeyInput(id string) map[string]any {
	return map[string]any{"reviewerKey": " " + strings.ToLower(id) + " "}
}
