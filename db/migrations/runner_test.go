package migrations_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/internal/testdb"
)

type noteInput struct {
	ID    int64
	Title string
}

type migrationInput struct {
	ID, Up, Down string
}

type upgradeFixture struct {
	Version         int
	Table           string
	Initial, Expand migrationInput
	Existing        noteInput
	OlderWriter     noteInput
	Annotation      string
}

// TestSharedMigrationUpgrade executes the same authored expansion and reversal as the other editions.
func TestSharedMigrationUpgrade(t *testing.T) {
	shared := os.Getenv("DB3_CONTRACTS_DIR")
	if shared == "" {
		t.Skip("set DB3_CONTRACTS_DIR for the shared migration case")
	}
	pool := testdb.Open(t, "migration_upgrade")
	ctx := t.Context()
	var fixture upgradeFixture
	raw, err := os.ReadFile(filepath.Join(shared, "fixtures", "migration-upgrade-v1.json"))
	success(t, err)
	success(t, json.Unmarshal(raw, &fixture))
	if fixture.Version != 1 || fixture.Table != "portable_migration_notes" {
		t.Fatal("unsupported migration fixture")
	}
	initial := migrations.Migration{ID: fixture.Initial.ID, Phase: migrations.Expand, Up: []string{fixture.Initial.Up}}
	expand := migrations.Migration{ID: fixture.Expand.ID, Phase: migrations.Expand, Up: []string{fixture.Expand.Up}, Down: []string{fixture.Expand.Down}}
	first := migrations.MustDefine("notes", []migrations.Migration{initial},
		migrations.RequireTable(fixture.Table, "id title"))
	second := migrations.MustDefine("notes", []migrations.Migration{initial, expand},
		migrations.RequireTable(fixture.Table, "id title editor_note"))

	plan, err := migrations.Preview(ctx, pool, first)
	success(t, err)
	if plan.Compatible || len(plan.Pending) != 1 || plan.Pending[0].ID != fixture.Initial.ID {
		t.Fatalf("fresh schema plan: %+v", plan)
	}
	if !errors.Is(migrations.Check(ctx, pool, first), migrations.ErrPending) {
		t.Fatal("fresh schema allowed runtime admission")
	}
	assertCount(t, pool, "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE()", 0)
	applied, err := migrations.Apply(ctx, pool, migrations.Policy{}, first)
	stepCount(t, applied, err, 1)
	insertOldNote(t, pool, fixture.Existing)

	applied, err = migrations.Apply(ctx, pool, migrations.Policy{}, second)
	stepCount(t, applied, err, 1)
	applied, err = migrations.Apply(ctx, pool, migrations.Policy{}, second)
	stepCount(t, applied, err, 0)
	plan, err = migrations.Preview(ctx, pool, first)
	success(t, err)
	if plan.Matches || !plan.Compatible || len(plan.Newer) != 1 || plan.Newer[0].ID != fixture.Expand.ID {
		t.Fatalf("old release after expansion: %+v", plan)
	}
	insertOldNote(t, pool, fixture.OlderWriter)
	assertTitles(t, pool, fixture)
	var note sql.NullString
	success(t, pool.QueryRowContext(ctx, "SELECT editor_note FROM portable_migration_notes WHERE id=?", fixture.Existing.ID).Scan(&note))
	if note.Valid {
		t.Fatal("the nullable column changed the legacy row")
	}
	_, err = pool.ExecContext(ctx, "UPDATE portable_migration_notes SET editor_note=? WHERE id=?", fixture.Annotation, fixture.Existing.ID)
	success(t, err)
	if _, err := migrations.Rollback(ctx, pool, migrations.Policy{}, second); !errors.Is(err, migrations.ErrContract) {
		t.Fatalf("unguarded rollback returned %v", err)
	}
	reversed, err := migrations.Rollback(ctx, pool, migrations.Policy{AllowContract: true}, second)
	success(t, err)
	if reversed.ID != fixture.Expand.ID {
		t.Fatalf("wrong reversal: %+v", reversed)
	}
	assertCount(t, pool, "SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='portable_migration_notes' AND COLUMN_NAME='editor_note'", 0)
	assertTitles(t, pool, fixture)
	success(t, migrations.Check(ctx, pool, first))
	if _, err := migrations.Apply(ctx, pool, migrations.Policy{}, first); !errors.Is(err, migrations.ErrHistory) {
		t.Fatalf("old source was allowed to apply with newer retained history: %v", err)
	}
	applied, err = migrations.Apply(ctx, pool, migrations.Policy{}, second)
	stepCount(t, applied, err, 1)
	if applied[0].Checksum != reversed.Checksum {
		t.Fatal("reinstall changed the immutable history")
	}
	success(t, migrations.Check(ctx, pool, second))
	assertTitles(t, pool, fixture)
}

// TestMigrationRejectsContractBatch checks that a blocked owner cannot partially change the database.
func TestMigrationRejectsContractBatch(t *testing.T) {
	pool := testdb.Open(t, "migration_contract")
	ctx := t.Context()
	first := migrations.MustDefine("first", []migrations.Migration{
		{ID: "20261211000001_create", Phase: migrations.Expand, Up: []string{"CREATE TABLE first (id INT PRIMARY KEY)"}},
	})
	second := migrations.MustDefine("second", []migrations.Migration{
		{ID: "20261211000002_change", Phase: migrations.Contract, Up: []string{"CREATE TABLE second (id INT PRIMARY KEY)"}},
	})
	if _, err := migrations.Apply(ctx, pool, migrations.Policy{}, first, second); !errors.Is(err, migrations.ErrContract) {
		t.Fatalf("unexpected contract preflight outcome: %v", err)
	}
	assertCount(t, pool, "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE()", 0)
	applied, err := migrations.Apply(ctx, pool, migrations.Policy{AllowContract: true}, first, second)
	stepCount(t, applied, err, 2)
	success(t, migrations.Check(ctx, pool, first, second))
}

// TestMigrationRepair refuses a blind replay or fingerprint change after partially committed DDL.
func TestMigrationRepair(t *testing.T) {
	pool := testdb.Open(t, "migration_repair")
	ctx := t.Context()
	step := migrations.Migration{
		ID: "20261211000001_create", Phase: migrations.Expand,
		Up: []string{"CREATE TABLE first (id INT PRIMARY KEY)", "INSERT INTO first VALUES (1)", "INSERT INTO missing VALUES (1)"},
	}
	set := migrations.MustDefine("repair", []migrations.Migration{step}, migrations.RequireTable("first", "id"))
	plan, err := migrations.Preview(ctx, pool, set)
	success(t, err)
	key := plan.Pending[0]
	if _, err := migrations.Apply(ctx, pool, migrations.Policy{}, set); !errors.Is(err, migrations.ErrUncertain) {
		t.Fatalf("partial SQL returned %v", err)
	}
	if _, err := migrations.Apply(ctx, pool, migrations.Policy{}, set); !errors.Is(err, migrations.ErrUncertain) {
		t.Fatalf("the uncertain migration was replayed: %v", err)
	}
	assertCount(t, pool, "SELECT COUNT(*) FROM first", 1)
	if err := migrations.Repair(ctx, pool, set, step.ID, "wrong", migrations.AppliedAfterInspection); !errors.Is(err, migrations.ErrHistory) {
		t.Fatalf("repair accepted a different checksum: %v", err)
	}
	exec(t, ctx, pool, "CREATE TABLE missing (id INT PRIMARY KEY)")
	exec(t, ctx, pool, "INSERT INTO missing VALUES (1)")
	success(t, migrations.Repair(ctx, pool, set, step.ID, key.Checksum, migrations.AppliedAfterInspection))
	success(t, migrations.Check(ctx, pool, set))
	step.Up = append(step.Up, "SELECT 1")
	changed := migrations.MustDefine("repair", []migrations.Migration{step})
	if err := migrations.Check(ctx, pool, changed); !errors.Is(err, migrations.ErrHistory) {
		t.Fatalf("changed SQL was accepted: %v", err)
	}
	exec(t, ctx, pool, "DROP TABLE first")
	if err := migrations.Check(ctx, pool, set); !errors.Is(err, migrations.ErrSchema) {
		t.Fatalf("schema drift allowed boot: %v", err)
	}
}

// TestConcurrentInstall checks that two independent sessions cannot both execute the same SQL.
func TestConcurrentInstall(t *testing.T) {
	pool := testdb.Open(t, "migration_race")
	ctx := t.Context()
	set := migrations.MustDefine("race", []migrations.Migration{
		{ID: "20261211000001_create", Phase: migrations.Expand, Up: []string{"CREATE TABLE effects (id INT PRIMARY KEY)", "INSERT INTO effects VALUES (1)"}},
	})
	begin := make(chan struct{})
	type result struct {
		applied []migrations.Step
		err     error
	}
	finished := make(chan result, 2)
	for range 2 {
		go func() {
			<-begin
			applied, err := migrations.Apply(ctx, pool, migrations.Policy{}, set)
			finished <- result{applied, err}
		}()
	}
	close(begin)
	left, right := <-finished, <-finished
	success(t, left.err)
	success(t, right.err)
	if len(left.applied)+len(right.applied) != 1 {
		t.Fatal("concurrent installers did not execute exactly one migration")
	}
	assertCount(t, pool, "SELECT COUNT(*) FROM effects", 1)
}

// TestRuntimeCheckWaitsForSchemaLock verifies a role can use its startup deadline for a busy schema.
func TestRuntimeCheckWaitsForSchemaLock(t *testing.T) {
	pool := testdb.Open(t, "migration_startup")
	set := migrations.MustDefine("notes", []migrations.Migration{
		{ID: "20261211000001_create", Phase: migrations.Expand, Up: []string{"CREATE TABLE notes (id INT PRIMARY KEY)"}},
	}, migrations.RequireTable("notes", "id"))
	steps, err := migrations.Apply(t.Context(), pool, migrations.Policy{}, set)
	stepCount(t, steps, err, 1)

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	control, err := pool.Conn(ctx)
	success(t, err)
	defer control.Close()
	var key string
	success(t, control.QueryRowContext(ctx, `SELECT CONCAT('db3.go.migrations:', LEFT(SHA2(DATABASE(),256),40))`).Scan(&key))
	var acquired int
	success(t, control.QueryRowContext(ctx, "SELECT GET_LOCK(?,0)", key).Scan(&acquired))
	if acquired != 1 {
		t.Fatal("could not hold the schema lock on the other session")
	}
	defer control.ExecContext(ctx, "SELECT RELEASE_LOCK(?)", key)

	finished := make(chan error, 1)
	go func() { finished <- migrations.Check(ctx, pool, set) }()
	hold := time.NewTimer(6 * time.Second)
	defer hold.Stop()
	select {
	case err := <-finished:
		t.Fatalf("runtime check ended while the other role held its lock: %v", err)
	case <-hold.C:
	}
	var released int
	success(t, control.QueryRowContext(ctx, "SELECT RELEASE_LOCK(?)", key).Scan(&released))
	if released != 1 {
		t.Fatal("could not release the schema lock")
	}
	select {
	case err := <-finished:
		success(t, err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

// TestCancelledMigrationDurablyBlocksReplay verifies pending-before-DDL across a cancelled SQL connection.
func TestCancelledMigrationDurablyBlocksReplay(t *testing.T) {
	pool := testdb.Open(t, "migration_cancel")
	ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	control, err := pool.Conn(ctx)
	success(t, err)
	defer control.Close()
	var schema string
	success(t, control.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&schema))
	barrier := schema + "_ddl_test"
	var acquired int
	success(t, control.QueryRowContext(ctx, "SELECT GET_LOCK(?,0)", barrier).Scan(&acquired))
	if acquired != 1 {
		t.Fatal("could not hold the fixture lock")
	}
	// The first DDL commits before a synthetic SQL barrier delays the next statement.
	set := migrations.MustDefine("cancel", []migrations.Migration{
		{ID: "20261211000001_create", Phase: migrations.Expand, Up: []string{
			"CREATE TABLE effects (id INT PRIMARY KEY)",
			"SELECT GET_LOCK('" + barrier + "',10)",
			"SELECT RELEASE_LOCK('" + barrier + "')",
		}},
	})
	attempt, cancel := context.WithCancel(ctx)
	defer cancel()
	finished := make(chan error, 1)
	go func() {
		_, err := migrations.Apply(attempt, pool, migrations.Policy{}, set)
		finished <- err
	}()
	// The effects table proves execution reached DDL and thus crossed durable pending admission.
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	waitForEffects(t, ctx, pool, tick.C, finished)
	cancel()
	var released int
	success(t, control.QueryRowContext(ctx, "SELECT RELEASE_LOCK(?)", barrier).Scan(&released))
	if released != 1 {
		t.Fatal("the fixture lock was released unexpectedly")
	}
	select {
	case err := <-finished:
		if !errors.Is(err, migrations.ErrUncertain) {
			t.Fatalf("cancelled migration returned %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var state string
	success(t, pool.QueryRowContext(ctx, "SELECT state FROM db3_go_migrations WHERE owner='cancel'").Scan(&state))
	if state != "pending" {
		t.Fatalf("wanted persisted pending state, got %s", state)
	}
	if _, err := migrations.Preview(ctx, pool, set); !errors.Is(err, migrations.ErrUncertain) {
		t.Fatalf("a new session did not observe the uncertain migration: %v", err)
	}
}

// waitForEffects waits for observed DDL or an early migration failure.
func waitForEffects(t *testing.T, ctx context.Context, pool *sql.DB, tick <-chan time.Time, finished <-chan error) {
	t.Helper()
	for {
		select {
		case <-tick:
			var exists bool
			success(t, pool.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='effects')").Scan(&exists))
			if exists {
				return
			}
		case err := <-finished:
			t.Fatalf("migration ended before reaching the DDL barrier: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}

// TestReverseRepair keeps a partially reversed migration unavailable until explicit inspection.
func TestReverseRepair(t *testing.T) {
	pool := testdb.Open(t, "migration_reverse")
	ctx := t.Context()
	set := migrations.MustDefine("reverse", []migrations.Migration{
		{ID: "20261211000001_create", Phase: migrations.Expand, Up: []string{"CREATE TABLE effects (id INT PRIMARY KEY)"},
			Down: []string{"DROP TABLE effects", "DROP TABLE missing"}},
	})
	applied, err := migrations.Apply(ctx, pool, migrations.Policy{}, set)
	stepCount(t, applied, err, 1)
	const id = "20261211000001_create"
	if _, err := migrations.Rollback(ctx, pool, migrations.Policy{AllowContract: true}, set); !errors.Is(err, migrations.ErrUncertain) {
		t.Fatalf("partial reversal returned %v", err)
	}
	if _, err := migrations.Apply(ctx, pool, migrations.Policy{}, set); !errors.Is(err, migrations.ErrUncertain) {
		t.Fatalf("an uncertain reversal permitted another write: %v", err)
	}
	assertCount(t, pool, "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME IN ('effects','missing')", 0)
	success(t, migrations.Repair(ctx, pool, set, id, applied[0].Checksum, migrations.RolledBackAfterInspection))
	reapplied, err := migrations.Apply(ctx, pool, migrations.Policy{}, set)
	stepCount(t, reapplied, err, 1)
	if reapplied[0] != applied[0] {
		t.Fatal("reinstall did not retain the original fingerprint")
	}
}

// insertOldNote sends only columns present in the older release.
func insertOldNote(t *testing.T, pool *sql.DB, note noteInput) {
	t.Helper()
	_, err := pool.ExecContext(t.Context(), "INSERT INTO portable_migration_notes (id,title) VALUES (?,?)", note.ID, note.Title)
	success(t, err)
}

// assertTitles checks the intact legacy values after forward and reverse operations.
func assertTitles(t *testing.T, pool *sql.DB, fixture upgradeFixture) {
	t.Helper()
	for _, note := range []noteInput{fixture.Existing, fixture.OlderWriter} {
		var title string
		success(t, pool.QueryRowContext(t.Context(), "SELECT title FROM portable_migration_notes WHERE id=?", note.ID).Scan(&title))
		if title != note.Title {
			t.Fatalf("note %d changed during migration", note.ID)
		}
	}
}

// assertCount compares one read-only query result with the expected count.
func assertCount(t *testing.T, pool *sql.DB, statement string, expected int64) {
	t.Helper()
	var count int64
	success(t, pool.QueryRowContext(t.Context(), statement).Scan(&count))
	if count != expected {
		t.Fatalf("wanted %d rows, got %d", expected, count)
	}
}

// exec performs explicitly authored fixture setup and inspection repairs.
func exec(t *testing.T, ctx context.Context, pool *sql.DB, statement string) {
	t.Helper()
	_, err := pool.ExecContext(ctx, statement)
	success(t, err)
}

// stepCount checks the acknowledged result of an install.
func stepCount(t *testing.T, applied []migrations.Step, err error, expected int) {
	t.Helper()
	success(t, err)
	if len(applied) != expected {
		t.Fatalf("wanted %d applied steps, got %+v", expected, applied)
	}
}

// success stops the test before reading the result of a failed operation.
func success(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
