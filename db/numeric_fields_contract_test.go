package db_test

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"maps"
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
	"github.com/go-sql-driver/mysql"
)

type numericSettingsFixture struct {
	Version       int
	Defaults      map[string]any
	DefaultRow    string
	DefaultOutput map[string]any
	LegacyRow     struct {
		ID                string
		Count             json.Number
		Filter            string
		Confidence        json.Number
		MeasurementOutput json.Number
	}
	Cases []struct {
		ID       string
		Input    map[string]any
		PreWrite map[string]any
		Output   map[string]any
	}
	Rejected []struct {
		Field string
		Input any
		Code  string
	}
	Overflow string
}

// TestNumericModelFields keeps native BIGINT values exact and projects scalar application values by value.
func TestNumericModelFields(t *testing.T) {
	field := db.Integer("sequence", db.IntegerOptions{Big: true, Unsigned: true})
	state := field.Bind()
	for _, input := range []any{uint64(math.MaxUint64), "18446744073709551615", "0xffffffffffffffff", json.Number("18446744073709551615")} {
		schemaOK(t, state.Set(input))
		stored, err := state.Prepare(t.Context())
		schemaOK(t, err)
		if stored != uint64(math.MaxUint64) {
			t.Fatalf("exact conversion of %v returned %v", input, stored)
		}
	}
	if err := state.Set("18446744073709551616"); err == nil {
		t.Fatal("unsigned overflow must be rejected before writing")
	}
	if got, _ := state.Display(); got != uint64(math.MaxUint64) {
		t.Fatalf("a rejected assignment changed the bound value: %v", got)
	}
	fields := numericReviewModel(t, "go").ProjectionFields(db.ModelProjectionOptions{Fields: []string{"enabled", "cursor", "legacyFlag"}})
	projection, err := db.DefineProjection(fields...)
	schemaOK(t, err)
	row, err := projection.FromRow(map[string]any{"is_enabled": int64(-2), "delivery_cursor": "18446744073709551615"})
	schemaOK(t, err)
	expected := map[string]any{"enabled": true, "cursor": uint64(math.MaxUint64), "legacyFlag": true}
	if got := row.AppData(); !reflect.DeepEqual(got, expected) {
		t.Fatalf("expected canonical scalar application data %v, got %v", expected, got)
	}
}

// TestInteroperableNumericModelFields runs the public model API against real shared storage.
func TestInteroperableNumericModelFields(t *testing.T) {
	pool := numericContractDB(t)
	data, err := os.ReadFile(filepath.Join(os.Getenv("DB3_CONTRACTS_DIR"), "fixtures", "numeric-model-fields-v2.json"))
	schemaOK(t, err)
	var fixture numericSettingsFixture
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	schemaOK(t, decoder.Decode(&fixture))
	if fixture.Version != 2 || len(fixture.Cases) == 0 {
		t.Fatal("invalid numeric settings fixture")
	}
	switch os.Getenv("DB3_TEST_NUMERIC_FIELDS_PHASE") {
	case "write":
		writeNumericSettings(t, pool, fixture)
	case "read":
		readNumericSettings(t, pool, fixture)
	default:
		t.Fatal("select the write or read phase")
	}
}

// numericContractDB opens only a database provisioned for this shared contract and closes its pool.
func numericContractDB(t *testing.T) *sql.DB {
	t.Helper()
	return modelFieldContractDB(t, "DB3_TEST_NUMERIC_FIELDS_URL", "db3_numeric_")
}

// modelFieldContractDB opens a loopback schema isolated to one model field fixture.
func modelFieldContractDB(t *testing.T, variable, prefix string) *sql.DB {
	t.Helper()
	raw := os.Getenv(variable)
	if raw == "" {
		t.Skip("requires the disposable model field database")
	}
	endpoint, err := url.Parse(raw)
	schemaOK(t, err)
	if !slices.Contains([]string{"127.0.0.1", "localhost", "::1"}, endpoint.Hostname()) || !strings.HasPrefix(endpoint.Path, "/"+prefix) {
		t.Fatal("use the disposable loopback model field database")
	}
	settings, err := db.MySQLSettingsFromEnv(config.NewEnv(map[string]string{"DATABASE_URL": raw, "DB_CONNECTION": "mariadb"}), "")
	schemaOK(t, err)
	connector, err := settings.Connector()
	schemaOK(t, err)
	pool, err := settings.OpenPool(t.Context(), connector)
	schemaOK(t, err)
	t.Cleanup(func() { _ = pool.Close() })
	return pool
}

// numericReviewModel declares the same code-owned fields against any producer's table.
func numericReviewModel(t *testing.T, edition string) *db.Model {
	t.Helper()
	enabled, legacy, zero, initial, maximum, legacyCount := false, true, int64(0), int64(2), int64(20), int64(9)
	minValue, maxConfidence, confidenceDefault, deltaDefault := 0.0, 1.0, 0.6635, -0.00345
	wholeScale, confidenceScale := 0, 3
	model, err := db.DefineModel(db.ModelOptions{
		Table: "db3_numeric_review_" + edition, Primary: "id",
		Fillable: []string{"enabled", "count", "cursor", "legacyFlag", "legacyCount", "confidence", "logPosition", "delta", "measurement"},
		Fields: []db.Field{
			db.ULID("id", "id", false),
			db.Boolean("enabled", db.BooleanOptions{Column: "is_enabled", Required: true, Default: &enabled}),
			db.Integer("count", db.IntegerOptions{Column: "review_count", Required: true, Min: &zero, Max: &maximum, Default: &initial}),
			db.Integer("cursor", db.IntegerOptions{Column: "delivery_cursor", Required: true, Big: true, Unsigned: true, Default: &zero}),
			db.Boolean("legacyFlag", db.BooleanOptions{Column: "legacy_flag", Default: &legacy}),
			db.Integer("legacyCount", db.IntegerOptions{Column: "legacy_count", Default: &legacyCount}),
			db.Decimal("confidence", db.DecimalOptions{Required: true, Precision: 4, Scale: &confidenceScale, Min: &minValue, Max: &maxConfidence, Default: &confidenceDefault}),
			db.Decimal("logPosition", db.DecimalOptions{Column: "log_position", Precision: 15, Scale: &wholeScale}),
			db.Decimal("delta", db.DecimalOptions{Default: &deltaDefault}),
			db.Decimal("measurement", db.DecimalOptions{Required: true, Precision: 20, Min: &minValue, Default: &minValue}),
		},
	})
	schemaOK(t, err)
	return model
}

// writeNumericSettings runs authored model DDL and verifies validation before persistent writes.
func writeNumericSettings(t *testing.T, pool *sql.DB, fixture numericSettingsFixture) {
	t.Helper()
	ctx := t.Context()
	model := numericReviewModel(t, "go")
	empty, err := migrations.NewSnapshot()
	schemaOK(t, err)
	snapshot, err := db.ModelSnapshot(model)
	schemaOK(t, err)
	plan, err := migrations.PlanSchema(empty, snapshot, migrations.SchemaOptions{})
	schemaOK(t, err)
	statements, err := plan.Statements()
	schemaOK(t, err)
	for _, statement := range statements {
		_, err := pool.ExecContext(ctx, statement)
		schemaOK(t, err)
	}
	for _, entry := range fixture.Cases {
		record, err := model.New(pool)
		schemaOK(t, err)
		schemaOK(t, record.Set("id", entry.ID))
		schemaOK(t, record.Set("logPosition", nil))
		assertNumericSettings(t, record, entry.ID, fixture.Defaults)
		schemaOK(t, record.Fill(entry.Input))
		preWrite := maps.Clone(entry.Output)
		maps.Copy(preWrite, entry.PreWrite)
		assertNumericSettings(t, record, entry.ID, preWrite)
		schemaOK(t, record.Save(ctx))
	}
	for _, invalid := range fixture.Rejected {
		record, err := model.Query(pool).Where("id", fixture.Cases[0].ID).First(ctx)
		schemaOK(t, err)
		var failure *db.FieldError
		if err := record.Set(invalid.Field, invalid.Input); !errors.As(err, &failure) || failure.Code != invalid.Code {
			t.Fatalf("%s: expected %s, got %v", invalid.Field, invalid.Code, err)
		}
		assertNumericSettings(t, record, fixture.Cases[0].ID, fixture.Cases[0].Output)
	}
	record, err := model.Query(pool).Where("id", fixture.Cases[0].ID).First(ctx)
	schemaOK(t, err)
	schemaOK(t, record.Set("logPosition", fixture.Overflow))
	schemaOK(t, record.Set("enabled", false))
	var failure *mysql.MySQLError
	if err := record.Save(ctx); !errors.As(err, &failure) || failure.Number != 1264 {
		t.Fatalf("expected MariaDB to reject the overflowing decimal update, got %v", err)
	}
}

// readNumericSettings checks reciprocal hydration and the public where-clause converters.
func readNumericSettings(t *testing.T, pool *sql.DB, fixture numericSettingsFixture) {
	t.Helper()
	ctx := t.Context()
	for _, edition := range []string{"typescript", "go", "rust"} {
		query := numericReviewModel(t, edition).Query(pool)
		for _, entry := range fixture.Cases {
			record, err := query.Where("id", entry.ID).First(ctx)
			schemaOK(t, err)
			assertNumericSettings(t, record, entry.ID, entry.Output)
		}
		record, err := query.Where("id", fixture.DefaultRow).First(ctx)
		schemaOK(t, err)
		assertNumericSettings(t, record, fixture.DefaultRow, fixture.DefaultOutput)
		record, err = query.Where("cursor", "0x100").Where("enabled", "yes").First(ctx)
		schemaOK(t, err)
		assertNumericSettings(t, record, fixture.Cases[0].ID, fixture.Cases[0].Output)
		record, err = query.Where("count", fixture.LegacyRow.Filter).First(ctx)
		schemaOK(t, err)
		legacy := maps.Clone(fixture.DefaultOutput)
		legacy["count"] = fixture.LegacyRow.Count
		legacy["confidence"] = fixture.LegacyRow.Confidence
		legacy["measurement"] = fixture.LegacyRow.MeasurementOutput
		assertNumericSettings(t, record, fixture.LegacyRow.ID, legacy)
		record, err = query.Where("confidence", fixture.LegacyRow.Confidence).First(ctx)
		schemaOK(t, err)
		assertNumericSettings(t, record, fixture.LegacyRow.ID, legacy)
		adjacent, err := query.Where("measurement", fixture.Cases[0].Input["measurement"]).All(ctx)
		schemaOK(t, err)
		if len(adjacent) != 1 {
			t.Fatalf("%s decimal predicate matched %d adjacent rows", edition, len(adjacent))
		}
		assertNumericSettings(t, adjacent[0], fixture.Cases[0].ID, fixture.Cases[0].Output)
	}
}

// assertNumericSettings checks field-owned public output without rounding large JSON numbers.
func assertNumericSettings(t *testing.T, record *db.Record, id string, expected map[string]any) {
	t.Helper()
	encoded, err := json.Marshal(record)
	schemaOK(t, err)
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	var actual map[string]any
	schemaOK(t, decoder.Decode(&actual))
	if actual["id"] != id {
		t.Fatalf("expected record %s, got %v", id, actual["id"])
	}
	delete(actual, "id")
	if !reflect.DeepEqual(actual, expected) {
		t.Fatalf("expected fields %v, got %v", expected, actual)
	}
}
