package db_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/security"
	"github.com/go-sql-driver/mysql"
)

// TestPersistedRecordContract exercises canonical assignment, private fields and scoped
// mutations through a real MariaDB table. It shares email and avatar inputs with the other editions.
func TestPersistedRecordContract(t *testing.T) {
	pool, table := recordTable(t)
	ctx := t.Context()
	fixture := sharedRecordFields(t)
	model, err := db.DefineModel(db.ModelOptions{
		Table: table, Primary: "id", Fillable: []string{"email", "avatar", "password"},
		Fields: []db.Field{
			db.ULID("id", "id", true),
			db.Text("owner", db.TextOptions{Column: "owner_id", Required: true}),
			db.Email("email", "login_email"),
			db.Avatar("avatar", "avatar_id", func(id string) string { return "/media/" + id }),
			db.Password("password", "password_hash", security.ScryptPasswordHash{}),
			db.Timestamp("createdAt", "created_at", true, db.CreationTime),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	owned := model.Query(pool).Where("owner", "alice")

	const oldPassword = "A fixture passphrase"
	const newPassword = "A replacement passphrase"
	record, err := model.New(pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := record.Set("owner", "alice"); err != nil {
		t.Fatal(err)
	}
	if err := record.Fill(map[string]any{
		"email": fixture.Email.Input, "avatar": fixture.Avatar.Input, "password": oldPassword,
		"owner": "bob", "id": "untrusted",
	}); err != nil {
		t.Fatal(err)
	}
	if err := record.Save(ctx); err != nil {
		t.Fatal(err)
	}
	id := requiredDisplay(t, record, "id")
	assertRecordValue(t, record, "owner", "alice")
	assertRecordValue(t, record, "email", fixture.Email.Stored)
	var storedAvatar, storedHash string
	if err := pool.QueryRowContext(ctx, "SELECT avatar_id,password_hash FROM `"+table+"` WHERE id=?", id).Scan(&storedAvatar, &storedHash); err != nil {
		t.Fatal(err)
	}
	if storedAvatar != fixture.Avatar.Stored || !strings.HasPrefix(storedHash, "scrypt$1$") {
		t.Fatal("display or plaintext was used as a database value")
	}
	assertPassword(t, ctx, record, oldPassword, true)
	encoded, err := json.Marshal(record)
	if err != nil || strings.Contains(string(encoded), "password") || strings.Contains(string(encoded), storedHash) {
		t.Fatal("the password reached JSON")
	}
	assertRecordValue(t, record, "avatar", "/media/"+fixture.Avatar.Stored)

	// The existing DATETIME remains UTC with a driver configured to read in Asia/Tokyo.
	if _, err := pool.ExecContext(ctx, "UPDATE `"+table+"` SET created_at=? WHERE id=?", "2026-01-02 03:04:05.006", id); err != nil {
		t.Fatal(err)
	}
	record, err = owned.Where("id", id).First(ctx)
	if err != nil {
		t.Fatal(err)
	}
	assertRecordValue(t, record, "createdAt", "2026-01-02T03:04:05.006Z")
	if err := record.Set("id", "01ARZ3NDEKTSV4RRFFQ69G5FAV"); err == nil {
		t.Fatal("a persisted primary value was mutable")
	}
	if _, err := owned.Where("password", oldPassword).First(ctx); err == nil || errors.Is(err, sql.ErrNoRows) {
		t.Fatal("password predicates must fail before querying")
	}

	// A partial selection still owns an identity, and an equal-value update matches the scoped row.
	emailOnly, err := owned.Where("id", id).Select("email").First(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, visible := emailOnly.Value("avatar"); visible {
		t.Fatal("the unselected avatar leaked into the projection")
	}
	if err := emailOnly.Set("email", fixture.Email.Input); err != nil {
		t.Fatal(err)
	}
	if err := emailOnly.Save(ctx); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRowContext(ctx, "SELECT avatar_id FROM `"+table+"` WHERE id=?", id).Scan(&storedAvatar); err != nil || storedAvatar != fixture.Avatar.Stored {
		t.Fatal("a projected save overwrote an unselected field")
	}

	// A rejected uniqueness check keeps both the persisted and field-side password unchanged.
	blocker, err := model.New(pool)
	if err != nil {
		t.Fatal(err)
	}
	if err := blocker.Set("owner", "bob"); err != nil {
		t.Fatal(err)
	}
	if err := blocker.Fill(map[string]any{"email": "used@example.test", "password": oldPassword}); err != nil {
		t.Fatal(err)
	}
	if err := blocker.Save(ctx); err != nil {
		t.Fatal(err)
	}
	if err := record.Fill(map[string]any{"email": "used@example.test", "password": newPassword}); err != nil {
		t.Fatal(err)
	}
	var duplicate *mysql.MySQLError
	if err := record.Save(ctx); !errors.As(err, &duplicate) || duplicate.Number != 1062 {
		t.Fatalf("expected uniqueness rejection, got %v", err)
	}
	assertPassword(t, ctx, record, oldPassword, true)
	assertPassword(t, ctx, record, newPassword, false)
	if err := record.Fill(map[string]any{"email": fixture.Email.Input, "avatar": nil}); err != nil {
		t.Fatal(err)
	}
	if err := record.Save(ctx); err != nil {
		t.Fatal(err)
	}
	assertPassword(t, ctx, record, newPassword, true)
	record, err = owned.Where("id", id).First(ctx)
	if err != nil {
		t.Fatal(err)
	}
	assertRecordValue(t, record, "avatar", nil)
	assertPassword(t, ctx, record, newPassword, true)

	verifyRecordTransaction(t, ctx, pool, model, id, fixture.Email.Stored)
	if _, err := pool.ExecContext(ctx, "UPDATE `"+table+"` SET owner_id='bob' WHERE id=?", id); err != nil {
		t.Fatal(err)
	}
	if err := record.Set("email", "other@example.test"); err != nil {
		t.Fatal(err)
	}
	if err := record.Save(ctx); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("stale owner should have no writable record: %v", err)
	}
	if err := record.Delete(ctx); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("stale owner should have no deletable record: %v", err)
	}
	actual, err := model.Query(pool).Where("owner", "bob").Where("id", id).First(ctx)
	if err != nil {
		t.Fatal(err)
	}
	assertRecordValue(t, actual, "email", fixture.Email.Stored)
	if err := actual.Delete(ctx); err != nil {
		t.Fatal(err)
	}
	if count, err := model.Query(pool).Limit(0).Count(ctx); err != nil || count != 1 {
		t.Fatalf("owned record deletion or unpaged count failed: %d, %v", count, err)
	}
}

// verifyRecordTransaction confirms locking, rollback and connection affinity.
func verifyRecordTransaction(t *testing.T, ctx context.Context, pool *sql.DB, model *db.Model, id, email string) {
	t.Helper()
	if _, err := model.Query(pool).ForUpdate().First(ctx); err == nil {
		t.Fatal("a pool query accepted a row lock")
	}
	rollback := errors.New("fixture rollback")
	var scoped *db.Record
	err := db.Transaction(ctx, pool, func(tx *sql.Tx) error {
		var err error
		scoped, err = model.Query(tx).Where("owner", "alice").Where("id", id).ForUpdate().First(ctx)
		if err != nil {
			return err
		}
		if err := scoped.Set("email", "transaction@example.test"); err != nil {
			return err
		}
		if err := scoped.Save(ctx); err != nil {
			return err
		}
		return rollback
	})
	if !errors.Is(err, rollback) {
		t.Fatalf("transaction did not roll back with the callback error: %v", err)
	}
	if err := scoped.Set("email", "outside@example.test"); err != nil {
		t.Fatal(err)
	}
	if err := scoped.Save(ctx); !errors.Is(err, sql.ErrTxDone) {
		t.Fatalf("a completed transaction must not fall back to the pool: %v", err)
	}
	persisted, err := model.Query(pool).Where("id", id).First(ctx)
	if err != nil {
		t.Fatal(err)
	}
	assertRecordValue(t, persisted, "email", email)
}

// recordTable sets up the fixture columns for field conversion and credential cases.
func recordTable(t *testing.T) (*sql.DB, string) {
	t.Helper()
	pool := recordPool(t)
	return pool, createRecordTable(t, pool, "id CHAR(26) PRIMARY KEY, owner_id VARCHAR(32) NOT NULL, login_email VARCHAR(255) NOT NULL UNIQUE, avatar_id CHAR(26) NULL, password_hash VARCHAR(255) NOT NULL, created_at DATETIME(3) NOT NULL")
}

// recordPool opens the explicitly configured disposable database with legacy driver settings.
func recordPool(t *testing.T) *sql.DB {
	t.Helper()
	dsn := os.Getenv("DB3_TEST_DSN")
	if dsn == "" {
		t.Skip("set DB3_TEST_DSN for the record contract")
	}
	config, err := mysql.ParseDSN(dsn)
	if err != nil || !strings.HasPrefix(config.DBName, "db3_go_test_") {
		t.Fatal("a disposable db3_go_test_ database is required")
	}
	host, _, err := net.SplitHostPort(config.Addr)
	if config.Net != "unix" && (err != nil || (host != "localhost" && !net.ParseIP(host).IsLoopback())) {
		t.Fatal("record fixtures require a local database")
	}
	config.Loc, err = time.LoadLocation("Asia/Tokyo")
	if err != nil {
		t.Fatal(err)
	}
	config.ParseTime = true
	pool, err := sql.Open("mysql", config.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pool.Close() })
	return pool
}

// createRecordTable gives each fixture its own table and drops it before the pool closes.
func createRecordTable(t *testing.T, pool *sql.DB, columns string) string {
	t.Helper()
	id, err := db.NewID()
	if err != nil {
		t.Fatal(err)
	}
	table := "db3_go_record_" + strings.ToLower(id)
	if _, err := pool.ExecContext(t.Context(), "CREATE TABLE `"+table+"` ("+columns+") ENGINE=InnoDB"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := pool.ExecContext(ctx, "DROP TABLE `"+table+"`"); err != nil {
			t.Error(err)
		}
	})
	return table
}

type recordFieldInputs struct {
	Email, Avatar struct{ Input, Stored string }
}

// sharedRecordFields reads the same field input and SQL values used by portable codec tests.
func sharedRecordFields(t *testing.T) recordFieldInputs {
	t.Helper()
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		t.Skip("set DB3_CONTRACTS_DIR for shared field cases")
	}
	raw, err := os.ReadFile(filepath.Join(root, "fixtures", "field-values-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture recordFieldInputs
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	return fixture
}

// assertPassword verifies the committed hash without transferring it into an assertion.
func assertPassword(t *testing.T, ctx context.Context, record *db.Record, plaintext string, expected bool) {
	t.Helper()
	actual, err := record.VerifyPassword(ctx, "password", plaintext)
	if err != nil || actual != expected {
		t.Fatalf("unexpected credential verification result: %v %v", actual, err)
	}
}

// requiredDisplay reads a loaded string property from the safe projection API.
func requiredDisplay(t *testing.T, record *db.Record, name string) string {
	t.Helper()
	value, visible := record.Value(name)
	text, ok := value.(string)
	if !visible || !ok {
		t.Fatalf("missing display value for %s", name)
	}
	return text
}

// assertRecordValue compares one safe scalar without printing private SQL state.
func assertRecordValue(t *testing.T, record *db.Record, name string, expected any) {
	t.Helper()
	value, visible := record.Value(name)
	if !visible || value != expected {
		t.Fatalf("unexpected display value for %s: %#v", name, value)
	}
}
