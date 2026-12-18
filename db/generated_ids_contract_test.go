package db_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/go-sql-driver/mysql"
)

type generatedReview struct {
	ID      uint64
	Label   string
	Updated string
}

type generatedIDFixture struct {
	Version        int
	First          generatedReview
	Imported       generatedReview
	EntryID        string
	ZeroLabel      string
	LegacyLabel    string
	RetryLabel     string
	RollbackLabel  string
	ParallelLabels []string
	NativeWideID   uint64 `json:"nativeWideId,string"`
}

type generatedModels struct {
	review, entry, empty, wide *db.Model
}

// TestInteroperableGeneratedNumericIDs saves and reciprocally reads real generated identities.
func TestInteroperableGeneratedNumericIDs(t *testing.T) {
	pool := numericContractDB(t)
	data, err := os.ReadFile(filepath.Join(os.Getenv("DB3_CONTRACTS_DIR"), "fixtures", "generated-numeric-ids-v1.json"))
	schemaOK(t, err)
	var fixture generatedIDFixture
	schemaOK(t, json.Unmarshal(data, &fixture))
	if fixture.Version != 1 {
		t.Fatal("invalid generated key fixture")
	}
	switch os.Getenv("DB3_TEST_NUMERIC_FIELDS_PHASE") {
	case "write":
		writeGeneratedReviews(t, pool, fixture)
		verifyMissingInsertAcknowledgement(t, pool)
	case "read":
		readGeneratedReviews(t, pool, fixture)
	default:
		t.Fatal("select the write or read phase")
	}
}

// generatedReviewModels declares a generated review key and its ordinary numeric link.
func generatedReviewModels(t *testing.T, edition string) generatedModels {
	t.Helper()
	review, err := db.DefineModel(db.ModelOptions{
		Table: "db3_gen_reviews_" + edition, Primary: "number",
		Fields:  []db.Field{db.BigIncrements("number", "review_number"), db.Text("label", db.TextOptions{Required: true, Max: 80})},
		Indexes: []migrations.SchemaIndex{{Name: "unique_review_label", Columns: []string{"label"}, Unique: true}},
	})
	schemaOK(t, err)
	entry, err := db.DefineModel(db.ModelOptions{
		Table: "db3_gen_entries_" + edition, Primary: "id",
		Fields: []db.Field{
			db.ULID("id", "id", false),
			db.Link("review", func() *db.Model { return review }, db.LinkOptions{Column: "review_number", Required: true}),
		},
	})
	schemaOK(t, err)
	return generatedModels{review, entry, generatedKeyModel(t, "db3_gen_empty_"+edition), generatedKeyModel(t, "db3_gen_wide_"+edition)}
}

// generatedKeyModel defines a table whose only column is owned by the database generator.
func generatedKeyModel(t *testing.T, table string) *db.Model {
	t.Helper()
	model, err := db.DefineModel(db.ModelOptions{Table: table, Primary: "id", Fields: []db.Field{db.BigIncrements("id", "")}})
	schemaOK(t, err)
	return model
}

// writeGeneratedReviews exercises generated migrations, normal writes, retries, and rollback.
func writeGeneratedReviews(t *testing.T, pool *sql.DB, fixture generatedIDFixture) {
	t.Helper()
	ctx := t.Context()
	models := generatedReviewModels(t, "go")
	empty, err := migrations.NewSnapshot()
	schemaOK(t, err)
	snapshot, err := db.ModelSnapshot(models.review, models.entry, models.empty, models.wide)
	schemaOK(t, err)
	step := generateSchemaMigration(t, empty, snapshot, "20261214000101_generated_keys")
	schemaOK(t, runSchemaMigration(pool, t, snapshot, step))
	expected, err := snapshot.Inspection()
	schemaOK(t, err)
	observed, err := migrations.InspectSchema(ctx, pool, expected)
	schemaOK(t, err)
	if !observed.SchemaMatches || !observed.Compatible {
		t.Fatalf("generated key schema drift: %+v", observed)
	}

	first, err := saveReview(ctx, pool, models.review, fixture.First.Label, nil)
	schemaOK(t, err)
	assertGeneratedKey(t, first, fixture.First.ID)
	schemaOK(t, first.Set("label", fixture.First.Updated))
	schemaOK(t, first.Save(ctx))
	entry, err := models.entry.New(pool)
	schemaOK(t, err)
	schemaOK(t, entry.Set("id", fixture.EntryID))
	schemaOK(t, entry.Set("review", first))
	schemaOK(t, entry.Save(ctx))
	imported, err := saveReview(ctx, pool, models.review, fixture.Imported.Label, &fixture.Imported.ID)
	schemaOK(t, err)
	assertGeneratedKey(t, imported, fixture.Imported.ID)
	var zero uint64
	allocated, err := saveReview(ctx, pool, models.review, fixture.ZeroLabel, &zero)
	schemaOK(t, err)
	assertGeneratedKey(t, allocated, fixture.Imported.ID+1)
	defaultRow, err := models.empty.New(pool)
	schemaOK(t, err)
	schemaOK(t, defaultRow.Save(ctx))
	assertGeneratedKey(t, defaultRow, fixture.First.ID)

	retry, err := models.review.New(pool)
	schemaOK(t, err)
	schemaOK(t, retry.Set("label", fixture.First.Updated))
	var duplicate *mysql.MySQLError
	if err := retry.Save(ctx); !errors.As(err, &duplicate) || duplicate.Number != 1062 || retry.Key() != nil || retry.Persisted() {
		t.Fatalf("failed insert must leave a new record ready for retry: %v", err)
	}
	schemaOK(t, retry.Set("label", fixture.RetryLabel))
	schemaOK(t, retry.Save(ctx))
	if id, ok := retry.Key().(uint64); !ok || id <= allocated.Key().(uint64) {
		t.Fatal("retry did not adopt a new database key")
	}
	checkConcurrentKeys(t, pool, models.review, fixture.ParallelLabels)

	rollback := errors.New("roll back this review")
	err = db.Transaction(ctx, pool, func(tx *sql.Tx) error {
		record, err := saveReview(ctx, tx, models.review, fixture.RollbackLabel, nil)
		if err != nil {
			return err
		}
		if record.Key() == nil {
			return errors.New("a transactional save did not adopt its database key")
		}
		if _, err := models.review.Query(tx).Where("number", record.Key()).First(ctx); err != nil {
			return err
		}
		return rollback
	})
	if !errors.Is(err, rollback) {
		t.Fatalf("expected caller-owned rollback, got %v", err)
	}
	if _, err := models.review.Query(pool).Where("label", fixture.RollbackLabel).First(ctx); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("rolled back review remained visible: %v", err)
	}
	_, err = pool.ExecContext(ctx, "ALTER TABLE db3_gen_wide_go AUTO_INCREMENT = "+strconv.FormatUint(fixture.NativeWideID, 10))
	schemaOK(t, err)
	wide, err := models.wide.New(pool)
	schemaOK(t, err)
	schemaOK(t, wide.Save(ctx))
	assertGeneratedKey(t, wide, fixture.NativeWideID)
}

// saveReview uses the ordinary record API for optional imported keys and automatic allocation.
func saveReview(ctx context.Context, connection db.Connection, model *db.Model, label string, explicit *uint64) (*db.Record, error) {
	record, err := model.New(connection)
	if err != nil {
		return nil, err
	}
	if err := record.Set("label", label); err != nil {
		return nil, err
	}
	if explicit != nil {
		if err := record.Set("number", *explicit); err != nil {
			return nil, err
		}
	}
	return record, record.Save(ctx)
}

// checkConcurrentKeys verifies each insert recovers the ID returned for its own label.
func checkConcurrentKeys(t *testing.T, pool *sql.DB, model *db.Model, labels []string) {
	t.Helper()
	type outcome struct {
		key   any
		label string
		err   error
	}
	results := make(chan outcome, len(labels))
	ctx := t.Context()
	for _, label := range labels {
		go func() {
			record, err := saveReview(ctx, pool, model, label, nil)
			if err != nil {
				results <- outcome{err: err}
				return
			}
			results <- outcome{key: record.Key(), label: label}
		}()
	}
	savedReviews := make([]outcome, 0, len(labels))
	for range labels {
		savedReviews = append(savedReviews, <-results)
	}
	seen := make(map[uint64]bool)
	for _, saved := range savedReviews {
		schemaOK(t, saved.err)
		id, valid := saved.key.(uint64)
		if !valid || seen[id] {
			t.Fatalf("invalid or repeated generated key: %v", saved.key)
		}
		seen[id] = true
		reloaded, err := model.Query(pool).Where("number", id).First(ctx)
		schemaOK(t, err)
		if label, _ := reloaded.Value("label"); label != saved.label {
			t.Fatalf("allocated key %d belongs to %v, want %s", id, label, saved.label)
		}
	}
}

// verifyMissingInsertAcknowledgement checks a real existing table whose definition lacks generation.
func verifyMissingInsertAcknowledgement(t *testing.T, pool *sql.DB) {
	t.Helper()
	ctx := t.Context()
	const table = "db3_gen_missing_ack_go"
	_, err := pool.ExecContext(ctx, "CREATE TABLE db3_gen_missing_ack_go (id BIGINT UNSIGNED PRIMARY KEY DEFAULT 7)")
	schemaOK(t, err)
	record, err := generatedKeyModel(t, table).New(pool)
	schemaOK(t, err)
	for range 2 {
		if err := record.Save(ctx); !errors.Is(err, db.ErrGeneratedIdentity) || record.Persisted() || record.Key() != nil {
			t.Fatalf("expected an acknowledged write with an unusable identity: %v", err)
		}
	}
	var rows int
	schemaOK(t, pool.QueryRowContext(ctx, "SELECT COUNT(*) FROM db3_gen_missing_ack_go").Scan(&rows))
	if rows != 1 {
		t.Fatalf("an acknowledged insert was replayed: %d rows", rows)
	}
}

// readGeneratedReviews reads keys from every writer and verifies the linked review's public data.
func readGeneratedReviews(t *testing.T, pool *sql.DB, fixture generatedIDFixture) {
	t.Helper()
	ctx := t.Context()
	for _, edition := range []string{"typescript", "go", "rust"} {
		models := generatedReviewModels(t, edition)
		for _, expected := range []generatedReview{{ID: fixture.First.ID, Label: fixture.First.Updated}, fixture.Imported, {Label: fixture.LegacyLabel}} {
			record, err := models.review.Query(pool).Where("number", expected.ID).First(ctx)
			schemaOK(t, err)
			assertGeneratedKey(t, record, expected.ID)
			if label, _ := record.Value("label"); label != expected.Label {
				t.Fatalf("%s key %d matched %v", edition, expected.ID, label)
			}
		}
		entry, err := models.entry.Query(pool).Where("id", fixture.EntryID).WithRelation("review").First(ctx)
		schemaOK(t, err)
		review, ok := entry.Project()["review"].(map[string]any)
		if !ok || review["number"] != fixture.First.ID || review["label"] != fixture.First.Updated {
			t.Fatalf("%s link did not expand the saved generated identity: %v", edition, review)
		}
		defaultRow, err := models.empty.Query(pool).First(ctx)
		schemaOK(t, err)
		assertGeneratedKey(t, defaultRow, fixture.First.ID)
		if edition != "typescript" {
			wide, err := models.wide.Query(pool).Where("id", fixture.NativeWideID).First(ctx)
			schemaOK(t, err)
			assertGeneratedKey(t, wide, fixture.NativeWideID)
		}
	}
}

// assertGeneratedKey checks the bound key and public projection without converting unsigned IDs to float.
func assertGeneratedKey(t *testing.T, record *db.Record, expected uint64) {
	t.Helper()
	value, visible := record.Value(record.Model().PrimaryKey())
	if !visible || !record.Persisted() || record.Key() != expected || value != expected {
		t.Fatalf("expected allocated key %d, got bound %v and public %v", expected, record.Key(), value)
	}
}
