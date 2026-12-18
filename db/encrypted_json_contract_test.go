package db_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/security"
	"github.com/db3ai/framework-go/validation"
)

type encryptedJSONFixture struct {
	Version             int
	ApplicationKey      string
	Initial             json.RawMessage
	Rotated             json.RawMessage
	MalformedInput      string
	EmptyStringDocument string
	NullInputs          []any
	Requests            []struct {
		Input map[string]any
		Valid bool
	}
	IDs          map[string]string
	WrongTableID string
}

// TestInteroperableEncryptedJSON exercises stored secrets using all three editions' model tables.
func TestInteroperableEncryptedJSON(t *testing.T) {
	pool := modelFieldContractDB(t, "DB3_TEST_ENCRYPTED_URL", "db3_encrypted_")
	path := filepath.Join(os.Getenv("DB3_CONTRACTS_DIR"), "fixtures", "encrypted-json-v2.json")
	data, err := os.ReadFile(path)
	schemaOK(t, err)
	var fixture encryptedJSONFixture
	schemaOK(t, json.Unmarshal(data, &fixture))
	if fixture.Version != 2 || len(fixture.IDs) != 3 {
		t.Fatal("invalid encrypted JSON fixture")
	}
	cipher, err := security.EncryptionFromKey(fixture.ApplicationKey)
	schemaOK(t, err)

	switch os.Getenv("DB3_TEST_ENCRYPTED_PHASE") {
	case "write":
		writeEncryptedFixture(t, pool, cipher, fixture)
	case "read":
		readEncryptedFixture(t, pool, cipher, fixture)
	default:
		t.Fatal("select the write or read phase")
	}
}

// writeEncryptedFixture installs model-generated storage and verifies private write behavior.
func writeEncryptedFixture(t *testing.T, pool *sql.DB, cipher *security.Encryption, fixture encryptedJSONFixture) {
	t.Helper()
	ctx := t.Context()
	model := encryptedContractModel(t, "go", cipher)
	assertEncryptedRequestRules(t, model, fixture)
	assertUnsupportedEncryptedSchema(t, cipher)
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
	_, err = db.WriteFieldSettings(ctx, pool, model)
	schemaOK(t, err)

	id := fixture.IDs["go"]
	record, err := model.New(pool)
	schemaOK(t, err)
	schemaOK(t, record.Set("id", id))
	schemaOK(t, record.Set("label", "original"))
	schemaOK(t, record.Set("secret", fixture.Initial))
	schemaOK(t, record.Save(ctx))
	assertLoadedSecret(t, record, fixture.Initial)
	backup, err := model.Query(pool).Where("id", id).Select("backup").First(ctx)
	schemaOK(t, err)
	if document, loaded, err := backup.EncryptedJSON("backup"); err != nil || !loaded || document != nil {
		t.Fatal("a selected SQL NULL did not remain distinguishable from an omitted field")
	}
	original := goCiphertext(t, pool, ctx, id)
	ordinary, err := model.Query(pool).Where("id", id).First(ctx)
	schemaOK(t, err)
	if _, loaded, err := ordinary.EncryptedJSON("secret"); err != nil || loaded {
		t.Fatal("an ordinary read loaded the protected field")
	}
	schemaOK(t, ordinary.Set("label", "renamed"))
	schemaOK(t, ordinary.Save(ctx))
	if goCiphertext(t, pool, ctx, id) != original {
		t.Fatal("a public-only update changed the protected value")
	}

	for _, input := range append(fixture.NullInputs, fixture.EmptyStringDocument) {
		schemaOK(t, record.Set("secret", input))
		assertReviewFailures(t, record.Save(ctx), []reviewFailure{{Field: "secret", Code: "required"}})
		if goCiphertext(t, pool, ctx, id) != original {
			t.Fatal("a rejected required value changed the saved document")
		}
	}
	schemaOK(t, record.Set("secret", fixture.Initial))
	schemaOK(t, record.Save(ctx))
	if goCiphertext(t, pool, ctx, id) == original {
		t.Fatal("a fresh assignment reused ciphertext")
	}
	schemaOK(t, record.Set("secret", fixture.Rotated))
	if err := record.Set("secret", fixture.MalformedInput); err == nil || strings.Contains(err.Error(), fixture.MalformedInput) {
		t.Fatal("a malformed assignment was accepted or retained protected input")
	}
	schemaOK(t, record.Save(ctx))
	assertLoadedSecret(t, record, fixture.Rotated)
	checkOptionalEncryptedWrites(t, model.Query(pool).Where("id", id), fixture)
}

// checkOptionalEncryptedWrites distinguishes encrypted empty text from a cleared value.
func checkOptionalEncryptedWrites(t *testing.T, query db.Query, fixture encryptedJSONFixture) {
	t.Helper()
	ctx := t.Context()
	for _, input := range fixture.NullInputs {
		count, err := query.Patch(ctx, map[string]any{"backup": fixture.EmptyStringDocument})
		schemaOK(t, err)
		if count != 1 {
			t.Fatal("the optional settings row was not updated")
		}
		empty := validationReview(t, query.Select("backup"))
		document, loaded, err := empty.EncryptedJSON("backup")
		schemaOK(t, err)
		if !loaded || string(document) != fixture.EmptyStringDocument {
			t.Fatal("selected empty JSON text was lost")
		}
		count, err = query.Patch(ctx, map[string]any{"backup": input})
		schemaOK(t, err)
		if count != 1 {
			t.Fatal("the optional settings row was not cleared")
		}
		cleared := validationReview(t, query.Select("backup"))
		document, loaded, err = cleared.EncryptedJSON("backup")
		schemaOK(t, err)
		if !loaded || document != nil {
			t.Fatal("cleared settings did not load as null")
		}
	}
}

// assertEncryptedRequestRules selects private fields only on an explicitly configured request.
func assertEncryptedRequestRules(t *testing.T, model *db.Model, fixture encryptedJSONFixture) {
	t.Helper()
	if len(model.ValidationRules()) != 0 {
		t.Fatal("private fields appeared in default request rules")
	}
	rules := model.ValidationRulesWithOptions(db.RequestRuleOptions{IncludeHidden: true})
	want := validation.Rules{
		"secret": {{Name: validation.Required}},
		"backup": {{Name: validation.Nullable}},
	}
	if !reflect.DeepEqual(rules, want) {
		t.Fatal("incorrect private field request rules")
	}
	for _, example := range fixture.Requests {
		if validation.Validate(example.Input, rules).Valid() != example.Valid {
			t.Fatal("unexpected private settings request validation result")
		}
	}
}

// assertUnsupportedEncryptedSchema rejects generated, defaulted and indexed encrypted values.
func assertUnsupportedEncryptedSchema(t *testing.T, cipher *security.Encryption) {
	t.Helper()
	private, err := db.EncryptedJSON("secret", cipher, db.EncryptedJSONOptions{})
	schemaOK(t, err)
	options := db.ModelOptions{
		Table: "db3_invalid_settings", Primary: "id",
		Fields: []db.Field{db.ULIDWithOptions("id", db.ULIDOptions{}), private},
	}
	literal, factory, generated := private, private, private
	literal.Storage.Default = json.RawMessage("null")
	factory.Default = func() (any, error) { return nil, nil }
	generated.Storage.AutoIncrement = true
	for _, field := range []db.Field{literal, factory, generated} {
		options.Fields[1] = field
		if _, err := db.DefineModel(options); err == nil {
			t.Fatal("encrypted field accepted an unsupported storage option")
		}
	}
	options.Fields[1] = private
	options.Primary = "secret"
	if _, err := db.DefineModel(options); err == nil {
		t.Fatal("encrypted field was accepted as a primary key")
	}
	options.Primary = "id"
	for _, unique := range []bool{false, true} {
		options.Indexes = []migrations.SchemaIndex{{Name: "secret_index", Columns: []string{"secret"}, Unique: unique}}
		model, err := db.DefineModel(options)
		schemaOK(t, err)
		if _, err := db.ModelSnapshot(model); err == nil {
			t.Fatal("encrypted field accepted an index")
		}
	}
}

// readEncryptedFixture checks backend access, mandatory omission and column/table authentication.
func readEncryptedFixture(t *testing.T, pool *sql.DB, cipher *security.Encryption, fixture encryptedJSONFixture) {
	t.Helper()
	ctx := t.Context()
	for _, edition := range []string{"typescript", "go", "rust"} {
		model := encryptedContractModel(t, edition, cipher)
		id := fixture.IDs[edition]
		query := model.Query(pool).Where("id", id)
		selected, err := query.Select("label", "secret").First(ctx)
		schemaOK(t, err)
		assertRecordValue(t, selected, "label", "renamed")
		assertLoadedSecret(t, selected, fixture.Rotated)
		if _, err := query.Where("secret", fixture.Rotated).First(ctx); err == nil {
			t.Fatal("accepted a predicate on randomized storage")
		}
		_, err = query.Select("backup").First(ctx)
		assertSecretRejected(t, err)
	}
	model := encryptedContractModel(t, "go", cipher)
	_, err := model.Query(pool).Where("id", fixture.WrongTableID).Select("secret").First(ctx)
	assertSecretRejected(t, err)
}

// encryptedContractModel binds the same logical fields to the producer's physical table.
func encryptedContractModel(t *testing.T, edition string, cipher *security.Encryption) *db.Model {
	t.Helper()
	secret, err := db.EncryptedJSON("secret", cipher, db.EncryptedJSONOptions{
		Column: "integration_config", Required: true, SelectExplicitly: true,
	})
	schemaOK(t, err)
	backup, err := db.EncryptedJSON("backup", cipher, db.EncryptedJSONOptions{Column: "backup_config", SelectExplicitly: true})
	schemaOK(t, err)
	model, err := db.DefineModel(db.ModelOptions{
		Table: "db3_encrypted_wire_" + edition, Primary: "id", Fillable: []string{"secret", "backup"},
		Fields: []db.Field{db.ULID("id", "id", true), db.Text("label", db.TextOptions{Max: 255, Required: true}), secret, backup},
	})
	schemaOK(t, err)
	return model
}

// goCiphertext compares sealed database values without returning them in test output.
func goCiphertext(t *testing.T, pool *sql.DB, ctx context.Context, id string) string {
	t.Helper()
	var sealed string
	schemaOK(t, pool.QueryRowContext(ctx, "SELECT integration_config FROM db3_encrypted_wire_go WHERE id=?", id).Scan(&sealed))
	return sealed
}

// assertLoadedSecret checks the detached backend value and the field's public omission.
func assertLoadedSecret(t *testing.T, record *db.Record, expected json.RawMessage) {
	t.Helper()
	actual, loaded, err := record.EncryptedJSON("secret")
	schemaOK(t, err)
	if !loaded || len(actual) == 0 {
		t.Fatal("the authorized backend read did not load the document")
	}
	var want, got any
	schemaOK(t, json.Unmarshal(expected, &want))
	schemaOK(t, json.Unmarshal(actual, &got))
	if !reflect.DeepEqual(want, got) {
		t.Fatal("the protected document differs from the fixture")
	}
	clear(actual)
	again, _, err := record.EncryptedJSON("secret")
	schemaOK(t, err)
	if !json.Valid(again) {
		t.Fatal("a caller changed the record's retained plaintext")
	}
	if _, visible := record.Value("secret"); visible {
		t.Fatal("the encrypted value is publicly visible")
	}
	encoded, err := json.Marshal(record)
	schemaOK(t, err)
	if strings.Contains(string(encoded), "secret") || strings.Contains(string(encoded), "fixture-") {
		t.Fatal("the protected value appeared in record JSON")
	}
}

// assertSecretRejected requires a safe field error for unauthentic ciphertext.
func assertSecretRejected(t *testing.T, err error) {
	t.Helper()
	var field *db.FieldError
	if !errors.As(err, &field) || field.Code != "decrypt" || strings.Contains(err.Error(), "security:1:") {
		t.Fatal("the protected field did not return a sanitized decryption error")
	}
}
