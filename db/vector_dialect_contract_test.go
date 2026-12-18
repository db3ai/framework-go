package db_test

import (
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/db3ai/framework-go/config"
	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/validation"
)

type vectorDialectFixture struct {
	Version  int
	Dialects []struct {
		Name       string
		Aliases    []string
		Maximum    int
		Indexes    bool
		Similarity bool
		Wire       string
	}
	Initial           []float32
	Saved             []float32
	InitialHex        string
	IndexName         string
	DisabledIndexName string
	ClearInputs       []any
	Rejected          []struct {
		Input []float64
		Code  string
	}
	Requests []struct {
		Input map[string]any
		Valid bool
	}
	IDs map[string]string
}

// readVectorDialectFixture loads the pinned cross-edition vector behavior.
func readVectorDialectFixture(t *testing.T) vectorDialectFixture {
	t.Helper()
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		t.Skip("set DB3_CONTRACTS_DIR to use the shared fixture")
	}
	raw, err := os.ReadFile(filepath.Join(root, "fixtures", "vector-dialects-v2.json"))
	schemaOK(t, err)
	var fixture vectorDialectFixture
	schemaOK(t, json.Unmarshal(raw, &fixture))
	if fixture.Version != 2 || len(fixture.Dialects) != 3 || len(fixture.IDs) != 3 {
		t.Fatal("invalid vector dialect fixture")
	}
	return fixture
}

// TestSharedVectorDialect matches native column declarations and parameter formats.
func TestSharedVectorDialect(t *testing.T) {
	fixture := readVectorDialectFixture(t)
	if _, err := db.ResolveDialect("unsupported-vector-database"); err == nil {
		t.Fatal("accepted an unsupported vector dialect")
	}
	for _, expected := range fixture.Dialects {
		for _, alias := range append([]string{expected.Name}, expected.Aliases...) {
			dialect, err := db.ResolveDialect(alias)
			schemaOK(t, err)
			if string(dialect) != expected.Name || dialect.MaxVectorDimensions() != expected.Maximum ||
				dialect.SupportsVectorIndexes() != expected.Indexes || dialect.SupportsVectorSimilaritySearch() != expected.Similarity {
				t.Fatalf("unexpected vector capabilities for %q", alias)
			}
			defaultType, err := dialect.VectorColumnType(0)
			schemaOK(t, err)
			columnType, err := dialect.VectorColumnType(3)
			schemaOK(t, err)
			if defaultType != "vector" || columnType != "vector(3)" {
				t.Fatalf("unexpected vector declarations for %q", alias)
			}
			if _, err := dialect.VectorColumnType(expected.Maximum + 1); err == nil {
				t.Fatalf("accepted too many dimensions for %q", alias)
			}
			if _, err := dialect.VectorValue([]float32{float32(math.NaN())}); err == nil {
				t.Fatalf("accepted a nonfinite vector for %q", alias)
			}
			wire, err := dialect.VectorValue(fixture.Initial)
			schemaOK(t, err)
			if expected.Wire == "bytes" {
				bytes, ok := wire.([]byte)
				if !ok || hex.EncodeToString(bytes) != fixture.InitialHex {
					t.Fatalf("unexpected binary encoding for %q", alias)
				}
				continue
			}
			jsonText, ok := wire.(string)
			if !ok {
				t.Fatalf("expected text vector for %q", alias)
			}
			var decoded []float32
			schemaOK(t, json.Unmarshal([]byte(jsonText), &decoded))
			if !slices.Equal(decoded, fixture.Initial) {
				t.Fatalf("unexpected text encoding for %q", alias)
			}
		}
	}
}

// TestInteroperableVectorStorage installs a native table, saves vectors, and hydrates rows written by each edition.
func TestInteroperableVectorStorage(t *testing.T) {
	raw := os.Getenv("DB3_TEST_VECTOR_URL")
	if raw == "" {
		t.Skip("requires the disposable vector database")
	}
	endpoint, err := url.Parse(raw)
	schemaOK(t, err)
	if !slices.Contains([]string{"127.0.0.1", "localhost", "::1"}, endpoint.Hostname()) ||
		!strings.HasPrefix(endpoint.Path, "/db3_vector_") {
		t.Fatal("use the disposable loopback vector database")
	}
	fixture := readVectorDialectFixture(t)
	settings, err := db.MySQLSettingsFromEnv(config.NewEnv(map[string]string{
		"DATABASE_URL": raw, "DB_CONNECTION": os.Getenv("DB_CONNECTION"),
	}), "")
	schemaOK(t, err)
	connection, err := settings.Connector()
	schemaOK(t, err)
	ctx := t.Context()
	pool, err := settings.OpenPool(ctx, connection)
	schemaOK(t, err)
	t.Cleanup(func() { _ = pool.Close() })
	dialect := settings.Dialect()

	switch os.Getenv("DB3_TEST_VECTOR_PHASE") {
	case "write":
		writeContractVectors(t, pool, dialect, fixture)
	case "read":
		readContractVectors(t, pool, dialect, fixture)
	default:
		t.Fatal("select the write or read phase")
	}
}

// writeContractVectors installs the model and checks visible, hidden, and nullable writes.
func writeContractVectors(t *testing.T, pool *sql.DB, dialect db.Dialect, fixture vectorDialectFixture) {
	t.Helper()
	ctx := t.Context()
	model := vectorContractModel(t, "go", dialect, fixture)
	checkVectorRequestRules(t, model, fixture)
	desired, err := db.ModelSnapshot(model)
	schemaOK(t, err)
	empty, err := migrations.NewSnapshot()
	schemaOK(t, err)
	plan, err := migrations.PlanSchema(empty, desired, migrations.SchemaOptions{})
	schemaOK(t, err)
	statements, err := plan.Statements()
	schemaOK(t, err)
	for _, statement := range statements {
		_, err := pool.ExecContext(ctx, statement)
		schemaOK(t, err)
	}
	id := fixture.IDs["go"]
	record, err := model.New(pool)
	schemaOK(t, err)
	schemaOK(t, record.Set("id", id))
	schemaOK(t, record.Set("embedding", fixture.Initial))
	schemaOK(t, record.Set("backupEmbedding", fixture.Initial))
	wire, err := json.Marshal(fixture.Initial)
	schemaOK(t, err)
	decoder := json.NewDecoder(strings.NewReader(string(wire)))
	decoder.UseNumber()
	var private []any
	schemaOK(t, decoder.Decode(&private))
	schemaOK(t, record.Set("privateEmbedding", private))
	schemaOK(t, record.Save(ctx))

	lookup := model.Query(pool).Where("id", id)
	initial := validationReview(t, lookup.Select("embedding", "backupEmbedding", "privateEmbedding"))
	assertContractVector(t, initial, "embedding", fixture.Initial)
	assertContractVector(t, initial, "backupEmbedding", fixture.Initial)
	assertContractVector(t, initial, "privateEmbedding", fixture.Initial)
	assertHiddenVector(t, initial)
	for _, example := range fixture.Rejected {
		_, err := lookup.Patch(ctx, map[string]any{"backupEmbedding": example.Input})
		assertReviewFailures(t, err, []reviewFailure{{Field: "backupEmbedding", Code: example.Code}})
		assertContractVector(t, validationReview(t, lookup), "backupEmbedding", fixture.Initial)
	}
	for _, input := range fixture.ClearInputs {
		count, err := lookup.Patch(ctx, map[string]any{"backupEmbedding": fixture.Saved})
		checkWriteCount(t, count, err, 1)
		count, err = lookup.Patch(ctx, map[string]any{"backupEmbedding": input})
		checkWriteCount(t, count, err, 1)
		assertContractVector(t, validationReview(t, lookup), "backupEmbedding", nil)
	}
	schemaOK(t, record.Set("embedding", fixture.Saved))
	schemaOK(t, record.Save(ctx))
}

// checkVectorRequestRules verifies the raw shape and independent hidden-field request policy.
func checkVectorRequestRules(t *testing.T, model *db.Model, fixture vectorDialectFixture) {
	t.Helper()
	rules := model.ValidationRules()
	want := validation.Rules{
		"embedding":       {{Name: validation.Required}, {Name: validation.Array}},
		"backupEmbedding": {{Name: validation.Nullable}, {Name: validation.Array}},
	}
	if !reflect.DeepEqual(rules, want) {
		t.Fatal("incorrect public vector request rules")
	}
	private := model.ValidationRulesWithOptions(db.RequestRuleOptions{IncludeHidden: true})
	if !reflect.DeepEqual(private["privateEmbedding"], want["embedding"]) {
		t.Fatal("incorrect explicit private vector rules")
	}
	for _, example := range fixture.Requests {
		if validation.Validate(example.Input, rules).Valid() != example.Valid {
			t.Fatal("unexpected vector request validation result")
		}
	}
}

// readContractVectors checks every producer's selected and stored values.
func readContractVectors(t *testing.T, pool *sql.DB, dialect db.Dialect, fixture vectorDialectFixture) {
	t.Helper()
	ctx := t.Context()
	for _, edition := range []string{"typescript", "go", "rust"} {
		id := fixture.IDs[edition]
		model := vectorContractModel(t, edition, dialect, fixture)
		query := model.Query(pool)
		ordinary := validationReview(t, query.Where("id", id))
		if _, loaded := ordinary.Vector("embedding"); loaded {
			t.Fatalf("loaded the opt-in vector in an ordinary read of %s", edition)
		}
		assertContractVector(t, ordinary, "backupEmbedding", nil)
		assertContractVector(t, ordinary, "privateEmbedding", fixture.Initial)
		assertHiddenVector(t, ordinary)
		selected := validationReview(t, query.Where("id", id).Select("embedding"))
		assertContractVector(t, selected, "embedding", fixture.Saved)
		cutoff := 0.001
		nearest, err := query.WhereVectorSimilarTo("embedding", fixture.Saved, db.VectorSimilarityOptions{MaxDistance: &cutoff}).First(ctx)
		if !dialect.SupportsVectorSimilaritySearch() {
			if err == nil || !strings.Contains(err.Error(), "similarity search is unavailable") {
				t.Fatal("unexpected result for MySQL cosine search")
			}
			continue
		}
		schemaOK(t, err)
		assertRecordValue(t, nearest, "id", id)
	}
}

// assertContractVector compares a hydrated float32 slice with the expected value.
func assertContractVector(t *testing.T, record *db.Record, field string, expected []float32) {
	t.Helper()
	vector, loaded := record.Vector(field)
	if !loaded || !reflect.DeepEqual(vector, expected) {
		t.Fatalf("decoded %s = %v (selected %t), expected %v", field, vector, loaded, expected)
	}
}

// assertHiddenVector ensures selecting private data never includes it in the public projection.
func assertHiddenVector(t *testing.T, record *db.Record) {
	t.Helper()
	if _, visible := record.Project()["privateEmbedding"]; visible {
		t.Fatal("private vector appeared in the public projection")
	}
}

// vectorContractModel declares the same logical storage for each edition-owned table.
func vectorContractModel(t *testing.T, edition string, dialect db.Dialect, fixture vectorDialectFixture) *db.Model {
	t.Helper()
	field, err := db.Vector("embedding", db.VectorOptions{
		Dimensions: 3, Required: true, Dialect: dialect, IndexName: fixture.IndexName,
	})
	schemaOK(t, err)
	backup, err := db.Vector("backupEmbedding", db.VectorOptions{
		Column: "backup_vector", Dimensions: 3, Dialect: dialect, SelectedByDefault: true,
	})
	schemaOK(t, err)
	private, err := db.Vector("privateEmbedding", db.VectorOptions{
		Column: "private_vector", Dimensions: 3, Dialect: dialect, Required: true,
		Hidden: true, SelectedByDefault: true, Unindexed: true, IndexName: fixture.DisabledIndexName,
	})
	schemaOK(t, err)
	model, err := db.DefineModel(db.ModelOptions{
		Table: "db3_vector_wire_" + edition, Primary: "id",
		Fields:   []db.Field{db.ULID("id", "id", true), field, backup, private},
		Fillable: []string{"embedding", "backupEmbedding", "privateEmbedding"},
	})
	schemaOK(t, err)
	return model
}
