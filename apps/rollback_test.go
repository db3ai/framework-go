package apps_test

import (
	"database/sql"
	"errors"
	"testing"

	"github.com/db3ai/framework-go/apps"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/internal/testdb"
	"github.com/db3ai/framework-go/queue"
	"github.com/db3ai/framework-go/scheduler"
)

// TestOfflineAppRollback checks authored SQL, atomic intent, inspected recovery and explicit reinstallation.
func TestOfflineAppRollback(t *testing.T) {
	pool := testdb.Open(t, "app_rollback")
	ctx := t.Context()
	fixture := loadExpansionFixture(t)
	before, after := expansionDefinitions(fixture)
	job := queue.JobType{Name: "notes.review", Version: 1}
	before.Jobs, after.Jobs = []queue.JobType{job}, []queue.JobType{job}
	previous := newManager(t, pool, before)
	next := newManager(t, pool, after)
	requireSuccess(t, previous.Initialize(ctx))
	_, err := migrations.Apply(ctx, pool, migrations.Policy{}, queue.Migrations())
	requireSuccess(t, err)
	requireSuccess(t, previous.Install(ctx, before.ID, migrations.Policy{}))
	execSQL(t, pool, "INSERT INTO portable_migration_notes (id,title) VALUES (?,?)", fixture.Existing.ID, fixture.Existing.Title)
	requireSuccess(t, next.Expand(ctx, after.ID))
	execSQL(t, pool, "INSERT INTO portable_migration_notes (id,title) VALUES (?,?)", fixture.OlderWriter.ID, fixture.OlderWriter.Title)
	execSQL(t, pool, "UPDATE portable_migration_notes SET editor_note=? WHERE id=?", fixture.Annotation, fixture.Existing.ID)
	policy := migrations.Policy{AllowContract: true}
	step := after.Migrations[0].Steps()[1]

	if _, err := next.Rollback(ctx, after.ID, migrations.Policy{}); !errors.Is(err, migrations.ErrContract) {
		t.Fatalf("accepted unapproved reverse SQL: %v", err)
	}
	runtime := startRuntime(t, previous)
	if _, err := next.Rollback(ctx, after.ID, policy); !errors.Is(err, apps.ErrRuntimesPresent) {
		t.Fatalf("accepted a reverse while the earlier release was running: %v", err)
	}
	requireSuccess(t, runtime.Close(ctx))
	if _, err := next.Rollback(ctx, after.ID, policy); err == nil {
		t.Fatal("reversed an enabled app")
	}
	requireSuccess(t, next.Disable(ctx, after.ID))
	if _, err := previous.Rollback(ctx, before.ID, policy); !errors.Is(err, migrations.ErrHistory) {
		t.Fatalf("accepted stale authored source: %v", err)
	}
	work, err := queue.New(pool)
	requireSuccess(t, err)
	pending, err := work.Dispatch(ctx, "notes", job.Name, job.Version, []byte(`{}`), queue.Options{})
	requireSuccess(t, err)
	if _, err := next.Rollback(ctx, after.ID, policy); !errors.Is(err, scheduler.ErrOutstandingWork) {
		t.Fatalf("reversed while owned queue work was pending: %v", err)
	}
	settleTestDelivery(t, work, "notes", pending)

	execSQL(t, pool, `CREATE TRIGGER reject_reverse_intent BEFORE UPDATE ON db3_go_migrations FOR EACH ROW
		BEGIN IF NEW.state='reverting' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture rejects intent'; END IF; END`)
	if _, err := next.Rollback(ctx, after.ID, policy); err == nil {
		t.Fatal("reversed without a committed intent")
	}
	items, err := next.List(ctx)
	requireSuccess(t, err)
	if len(items) != 1 || items[0].State != apps.Disabled {
		t.Fatalf("a rejected intent changed app admission: %v", items)
	}
	var annotation string
	requireSuccess(t, pool.QueryRowContext(ctx, "SELECT editor_note FROM portable_migration_notes WHERE id=?", fixture.Existing.ID).Scan(&annotation))
	if annotation != fixture.Annotation {
		t.Fatalf("a refused reversal changed the annotation: %q", annotation)
	}
	execSQL(t, pool, "DROP TRIGGER reject_reverse_intent")
	requireSuccess(t, next.Uninstall(ctx, after.ID))
	requireSuccess(t, pool.QueryRowContext(ctx, "SELECT editor_note FROM portable_migration_notes WHERE id=?", fixture.Existing.ID).Scan(&annotation))
	if annotation != fixture.Annotation {
		t.Fatal("uninstall changed the authored schema")
	}

	execSQL(t, pool, `CREATE TRIGGER reject_reverse_ack BEFORE UPDATE ON db3_go_migrations FOR EACH ROW
		BEGIN IF NEW.state='rolled_back' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture rejects acknowledgement'; END IF; END`)
	if _, err := next.Rollback(ctx, after.ID, policy); !errors.Is(err, migrations.ErrUncertain) {
		t.Fatalf("lost reverse acknowledgement was not quarantined: %v", err)
	}
	if _, err := next.Rollback(ctx, after.ID, policy); !errors.Is(err, migrations.ErrUncertain) {
		t.Fatalf("unexpected recovery from a second reversal attempt: %v", err)
	}
	if err := next.Install(ctx, after.ID, migrations.Policy{}); !errors.Is(err, migrations.ErrUncertain) {
		t.Fatalf("replayed an uncertain migration: %v", err)
	}
	items, err = next.List(ctx)
	requireSuccess(t, err)
	if len(items) != 1 || items[0].State != apps.Failed {
		t.Fatalf("an uncertain reversal did not quarantine the app: %v", items)
	}
	var columns int
	requireSuccess(t, pool.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='portable_migration_notes' AND COLUMN_NAME='editor_note'`).Scan(&columns))
	if columns != 0 {
		t.Fatal("the authored reversal did not remove the annotation column")
	}
	execSQL(t, pool, "DROP TRIGGER reject_reverse_ack")
	if err := next.RepairMigration(ctx, after.ID, step.Owner, step.ID, "wrong", migrations.RolledBackAfterInspection); !errors.Is(err, migrations.ErrHistory) {
		t.Fatalf("accepted a repair without the original checksum: %v", err)
	}
	if err := next.RepairMigration(ctx, after.ID, step.Owner, step.ID, step.Checksum, migrations.AppliedAfterInspection); !errors.Is(err, migrations.ErrHistory) {
		t.Fatalf("accepted a forward outcome for an uncertain reversal: %v", err)
	}
	requireSuccess(t, next.Uninstall(ctx, after.ID))
	requireSuccess(t, next.RepairMigration(ctx, after.ID, step.Owner, step.ID, step.Checksum, migrations.RolledBackAfterInspection))
	var state, checksum string
	requireSuccess(t, pool.QueryRowContext(ctx, "SELECT state,checksum FROM db3_go_migrations WHERE owner=? AND migration_id=?",
		step.Owner, step.ID).Scan(&state, &checksum))
	if state != "rolled_back" || checksum != step.Checksum {
		t.Fatalf("repair rewrote or lost immutable history: %s %s", state, checksum)
	}
	for _, record := range []struct {
		id    int64
		title string
	}{{fixture.Existing.ID, fixture.Existing.Title}, {fixture.OlderWriter.ID, fixture.OlderWriter.Title}} {
		var title string
		requireSuccess(t, pool.QueryRowContext(ctx, "SELECT title FROM portable_migration_notes WHERE id=?", record.id).Scan(&title))
		if title != record.title {
			t.Fatalf("reversal changed note %d: %q", record.id, title)
		}
	}
	inactive := startRuntime(t, next)
	if inactive.Active(after.ID) {
		t.Fatal("inspection implicitly re-enabled the app")
	}
	requireSuccess(t, inactive.Close(ctx))
	requireSuccess(t, next.Install(ctx, after.ID, migrations.Policy{}))
	var restored sql.NullString
	requireSuccess(t, pool.QueryRowContext(ctx, "SELECT editor_note FROM portable_migration_notes WHERE id=?", fixture.Existing.ID).Scan(&restored))
	if restored.Valid {
		t.Fatal("reinstall did not preserve the original data and nullable annotation")
	}
	requireSuccess(t, next.Disable(ctx, after.ID))
	reversed, err := next.Rollback(ctx, after.ID, policy)
	requireSuccess(t, err)
	if reversed != step {
		t.Fatalf("returned a different authored reversal: %+v", reversed)
	}
	if _, err := next.Rollback(ctx, after.ID, policy); !errors.Is(err, migrations.ErrNoReversal) {
		t.Fatalf("reversal skipped a downless latest asset: %v", err)
	}
}

// TestRollbackSelectsLatestAcrossOwnedScopes checks that install ordering wins over scope names.
func TestRollbackSelectsLatestAcrossOwnedScopes(t *testing.T) {
	pool := testdb.Open(t, "rollback_owners")
	ctx := t.Context()
	fixture := loadExpansionFixture(t)
	before, after := expansionDefinitions(fixture)
	baseline := migrations.MustDefine("z/second-scope", []migrations.Migration{{
		ID: "20261211000300_secondary_notes", Phase: migrations.Expand,
		Up:   []string{"CREATE TABLE secondary_notes (id BIGINT PRIMARY KEY) ENGINE=InnoDB"},
		Down: []string{"DROP TABLE secondary_notes"},
	}}, migrations.RequireTable("secondary_notes", "id"))
	before.Migrations = append(before.Migrations, baseline)
	after.Migrations = append(after.Migrations, baseline)
	previous := newManager(t, pool, before)
	next := newManager(t, pool, after)
	requireSuccess(t, previous.Initialize(ctx))
	requireSuccess(t, previous.Install(ctx, before.ID, migrations.Policy{}))
	requireSuccess(t, next.Expand(ctx, after.ID))
	requireSuccess(t, next.Disable(ctx, after.ID))
	reversed, err := next.Rollback(ctx, after.ID, migrations.Policy{AllowContract: true})
	requireSuccess(t, err)
	if reversed != after.Migrations[0].Steps()[1] {
		t.Fatalf("rolled back an older migration from another scope: %+v", reversed)
	}
	execSQL(t, pool, "INSERT INTO secondary_notes (id) VALUES (1)")
}
