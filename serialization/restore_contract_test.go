package serialization_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/serialization"
	"github.com/go-sql-driver/mysql"
)

// restoreCases carries the same prepared envelopes as the TypeScript and Rust tests.
type restoreCases struct {
	Fixture struct {
		Concurrency, RecordCount                     int
		LastID                                       int64
		LastReferenceDepth                           int
		Model, UnavailableModel, Class, CurrentTitle string
		StringKey                                    string
		Repeated                                     []int
	}
	Valid, Invalid, Missing, Unavailable json.RawMessage
}

// TestBoundedRecordRestoration exercises the public serializer against the shared live SQL barrier.
func TestBoundedRecordRestoration(t *testing.T) {
	path := os.Getenv("DB3_SERIALIZER_CASES")
	if path == "" {
		t.Skip("use contracts/test-serialization-restoration.mjs for the shared lookup fixture")
	}
	data, err := os.ReadFile(path)
	requireSuccess(t, err)
	var cases restoreCases
	requireSuccess(t, json.Unmarshal(data, &cases))
	fixture := cases.Fixture
	pool := openRestorePool(t)
	serializer := new(serialization.Serializer)
	constructions := 0
	requireSuccess(t, serialization.Register(&serializer.Registry, fixture.Class, func(state any) (*contractRequest, error) {
		constructions++
		return &contractRequest{state: state}, nil
	}))
	requireSuccess(t, serializer.Registry.RegisterModel(fixture.Model, restoreModel(t, "serializer_lookup_rows")))
	requireSuccess(t, serializer.Registry.RegisterModel(fixture.UnavailableModel, restoreModel(t, "serializer_lookup_unavailable")))
	ctx := t.Context()
	_, err = serializer.Deserialize(ctx, cases.Invalid, pool)
	requireFailure(t, err, "unregistered_model", fmt.Sprintf("$.state[%d].model", fixture.Concurrency+1))
	if constructions != 0 {
		t.Fatalf("invalid envelope ran %d constructors", constructions)
	}
	fmt.Println("DB3 restored record queries ready")
	restored, err := serializer.Deserialize(ctx, cases.Valid, pool)
	requireSuccess(t, err)
	state := restored.(*contractRequest).state.(map[string]any)
	rows := state["rows"].([]any)
	if len(rows) != fixture.RecordCount || constructions != 1 {
		t.Fatalf("restored %d rows and ran %d constructors", len(rows), constructions)
	}
	for index, item := range rows {
		record := item.(*db.Record)
		title, _ := record.Value("title")
		id := int64(index) + 1
		if index == len(rows)-1 {
			id = fixture.LastID
		}
		if fmt.Sprint(record.Key()) != strconv.FormatInt(id, 10) || !strings.HasPrefix(fmt.Sprint(title), fixture.CurrentTitle+"#") {
			t.Fatalf("invalid restored row at %d: %v, title %q", index, record.Key(), title)
		}
	}
	for index, item := range state["repeated"].([]any) {
		if item != rows[fixture.Repeated[index]-1] {
			t.Fatalf("reference %d did not reuse the same row", index)
		}
	}
	boundary := state["boundary"]
	for level := 1; level < fixture.LastReferenceDepth; level++ {
		list, ok := boundary.([]any)
		if !ok || len(list) != 1 {
			t.Fatalf("expected a single restored item at depth %d", level)
		}
		boundary = list[0]
	}
	if boundary != rows[len(rows)-1] {
		t.Fatal("the deepest reference must reuse the current row")
	}
	aliasIndex, err := strconv.Atoi(fixture.StringKey)
	requireSuccess(t, err)
	alias := state["alias"].(*db.Record)
	if alias == rows[aliasIndex-1] || fmt.Sprint(alias.Key()) != fixture.StringKey {
		t.Fatal("the integer and string identities must have separate lookup results")
	}
	_, err = serializer.Deserialize(ctx, cases.Missing, pool)
	requireFailure(t, err, "active_record_not_found", "$.state[0]")
	_, err = serializer.Deserialize(ctx, cases.Unavailable, pool)
	requireFailure(t, err, "active_record_restore_failed", "$.state[0]")
	if constructions != 1 {
		t.Fatalf("failed reads ran extra constructors: %d", constructions)
	}
	verifyTransactionRestore(t, pool)
}

// openRestorePool checks that the coordinator created a disposable schema and allows more than eight reads.
func openRestorePool(t *testing.T) *sql.DB {
	t.Helper()
	dsn, err := mysql.ParseDSN(os.Getenv("DB3_SERIALIZER_DATABASE_DSN"))
	requireSuccess(t, err)
	host, _, err := net.SplitHostPort(dsn.Addr)
	if err != nil || dsn.Net != "tcp" || host != "127.0.0.1" || !strings.HasPrefix(dsn.DBName, "db3_restore_") {
		t.Fatal("use a disposable loopback serializer fixture")
	}
	pool, err := sql.Open("mysql", dsn.FormatDSN())
	requireSuccess(t, err)
	pool.SetMaxOpenConns(24)
	pool.SetMaxIdleConns(12)
	t.Cleanup(func() { _ = pool.Close() })
	return pool
}

// restoreModel defines the two columns selected by the normal ORM query.
func restoreModel(t *testing.T, table string) *db.Model {
	t.Helper()
	model, err := db.DefineModel(db.ModelOptions{Table: table, Primary: "id", Fields: []db.Field{
		db.BigIncrements("id", "id"), db.Text("title", db.TextOptions{Max: 120, Required: true}),
	}})
	requireSuccess(t, err)
	return model
}

// verifyTransactionRestore requires uncommitted records to be read through their original transaction.
func verifyTransactionRestore(t *testing.T, pool *sql.DB) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err := pool.ExecContext(ctx, "CREATE TABLE serialization_transaction_rows (id BIGINT AUTO_INCREMENT PRIMARY KEY, title VARCHAR(120))")
	requireSuccess(t, err)
	tx, err := pool.BeginTx(ctx, nil)
	requireSuccess(t, err)
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, "INSERT INTO serialization_transaction_rows (id, title) VALUES (1, 'first uncommitted'), (2, 'second uncommitted')")
	requireSuccess(t, err)
	serializer := new(serialization.Serializer)
	requireSuccess(t, serialization.Register(&serializer.Registry, "notes.transaction-request", newContractRequest))
	requireSuccess(t, serializer.Registry.RegisterModel("notes.transaction-row", restoreModel(t, "serialization_transaction_rows")))
	payload := []byte(`{"format":"platform.serialized-object","version":1,"name":"notes.transaction-request","state":[{"$platform":"active-record","model":"notes.transaction-row","id":1},{"$platform":"active-record","model":"notes.transaction-row","id":2}]}`)
	restored, err := serializer.Deserialize(ctx, payload, tx)
	requireSuccess(t, err)
	rows := restored.(*contractRequest).state.([]any)
	for index, title := range []string{"first uncommitted", "second uncommitted"} {
		if got, _ := rows[index].(*db.Record).Value("title"); got != title {
			t.Fatalf("transaction lookup %d read %v", index, got)
		}
	}
	requireSuccess(t, tx.Rollback())
	_, err = serializer.Deserialize(ctx, payload, pool)
	var failure *serialization.Error
	if !errors.As(err, &failure) || failure.Code != "active_record_not_found" {
		t.Fatalf("rolled back rows remained visible: %v", err)
	}
}
