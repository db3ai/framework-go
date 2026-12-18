package apps_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/db3ai/framework-go/apps"
	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/internal/testdb"
	"github.com/db3ai/framework-go/queue"
	"github.com/db3ai/framework-go/scheduler"
)

type expansionFixture struct {
	Initial, Expand       struct{ ID, Up, Down string }
	Existing, OlderWriter struct {
		ID    int64
		Title string
	}
	Annotation string
}

// TestOnlineReleaseKeepsEarlierBinaryAdmissible consumes the shared MariaDB expansion fixture.
func TestOnlineReleaseKeepsEarlierBinaryAdmissible(t *testing.T) {
	pool := testdb.Open(t, "app_expand")
	ctx := t.Context()
	fixture := loadExpansionFixture(t)
	job := queue.JobType{Name: "notes.review", Version: 1}
	binding := scheduler.Definition{Name: "notes.review-hourly", Queue: "scheduled", Job: job, Cadence: scheduler.Hourly()}
	before, after := expansionDefinitions(fixture, binding)
	previous := newManager(t, pool, before)
	next := newManager(t, pool, after)
	requireSuccess(t, previous.Initialize(ctx))
	_, err := migrations.Apply(ctx, pool, migrations.Policy{}, queue.Migrations(), scheduler.Migrations())
	requireSuccess(t, err)
	requireSuccess(t, previous.Install(ctx, before.ID, migrations.Policy{}))
	old := startRuntime(t, previous)
	execSQL(t, pool, "INSERT INTO portable_migration_notes (id,title) VALUES (?,?)", fixture.Existing.ID, fixture.Existing.Title)
	service, err := scheduler.New(pool, binding)
	requireSuccess(t, err)
	_, err = service.KeepAt(ctx, time.Now().UTC().Add(2*time.Hour))
	requireSuccess(t, err)
	original := waitingRuns(t, service, 1)[0]
	work, err := queue.New(pool)
	requireSuccess(t, err)
	ordinary, err := work.Dispatch(ctx, "notes", job.Name, job.Version, []byte(`{}`), queue.Options{})
	requireSuccess(t, err)

	// A legacy marker contains no release declarations, even when a newer binary can read the registry.
	unverified, err := db.NewID()
	requireSuccess(t, err)
	execSQL(t, pool, "INSERT INTO db3_go_app_runtimes (id) VALUES (?)", unverified)
	if err := next.Expand(ctx, after.ID); !errors.Is(err, apps.ErrRuntimesPresent) {
		t.Fatalf("expanded while there was an unverifiable runtime: %v", err)
	}
	requireSuccess(t, next.RecoverRuntime(ctx, unverified, apps.AllWorkStopped))

	incompatible := after
	incompatible.Schedules = []scheduler.Definition{
		{Name: binding.Name, Queue: binding.Queue, Job: job, Cadence: binding.Cadence, Payload: []byte(`{"scope":"changed"}`)},
	}
	if err := newManager(t, pool, incompatible).Expand(ctx, after.ID); err == nil || !strings.Contains(err.Error(), "schedules") {
		t.Fatalf("changed a declared schedule during expansion: %v", err)
	}
	extra, err := work.Dispatch(ctx, "incompatible", job.Name, 2, []byte(`{}`), queue.Options{})
	requireSuccess(t, err)
	if err := next.Expand(ctx, after.ID); !errors.Is(err, scheduler.ErrOutstandingWork) {
		t.Fatalf("expanded over an incompatible job version: %v", err)
	}
	settleTestDelivery(t, work, "incompatible", extra)

	incompatibleSchedule, err := scheduler.New(pool, incompatible.Schedules[0])
	requireSuccess(t, err)
	mismatched, err := incompatibleSchedule.RunNow(ctx, binding.Name)
	requireSuccess(t, err)
	if err := next.Expand(ctx, after.ID); !errors.Is(err, scheduler.ErrOutstandingWork) {
		t.Fatalf("expanded over a different persisted schedule binding: %v", err)
	}
	settleTestDelivery(t, work, binding.Queue, mismatched.JobID)
	var columnCount int
	err = pool.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='portable_migration_notes' AND COLUMN_NAME='editor_note'`).Scan(&columnCount)
	requireSuccess(t, err)
	if columnCount != 0 {
		t.Fatal("a refused expansion executed schema work")
	}

	requireSuccess(t, next.Expand(ctx, after.ID))
	if waitingRuns(t, service, 1)[0].JobID != original.JobID {
		t.Fatal("expansion replaced the earlier scheduled receipt")
	}
	fresh := startRuntime(t, next)
	active := fresh.Installations()
	if len(active) != 1 || active[0].Version != after.Version {
		t.Fatalf("new runtime did not admit its release: %v", active)
	}
	var annotation sql.NullString
	var title string
	err = pool.QueryRowContext(ctx, "SELECT title,editor_note FROM portable_migration_notes WHERE id=?", fixture.Existing.ID).
		Scan(&title, &annotation)
	requireSuccess(t, err)
	if title != fixture.Existing.Title || annotation.Valid {
		t.Fatalf("expansion changed the original note: %q %v", title, annotation)
	}
	if !old.Active(before.ID) {
		t.Fatal("the prior runtime lost its installed snapshot")
	}
	execSQL(t, pool, "INSERT INTO portable_migration_notes (id,title) VALUES (?,?)", fixture.OlderWriter.ID, fixture.OlderWriter.Title)
	execSQL(t, pool, "UPDATE portable_migration_notes SET editor_note=? WHERE id=?", fixture.Annotation, fixture.Existing.ID)
	settleTestDelivery(t, work, "notes", ordinary)
	requireSuccess(t, old.Close(ctx))
	rolledBack := startRuntime(t, previous)
	active = rolledBack.Installations()
	if len(active) != 1 || active[0].Version != before.Version {
		t.Fatalf("restarted binary did not retain its own release identity: %v", active)
	}
	err = pool.QueryRowContext(ctx, "SELECT title FROM portable_migration_notes WHERE id=?", fixture.OlderWriter.ID).Scan(&title)
	requireSuccess(t, err)
	if title != fixture.OlderWriter.Title {
		t.Fatal("the prior writer's record was unavailable after restarting")
	}

	// Code-only releases retain the earlier admitted revisions when SQL and work contracts agree.
	candidate := after
	candidate.Version = "1.2.0"
	third := newManager(t, pool, candidate)
	requireSuccess(t, third.Expand(ctx, candidate.ID))
	requireSuccess(t, third.Expand(ctx, candidate.ID))
	restarted := startRuntime(t, previous)
	requireSuccess(t, restarted.Close(ctx))
	requireSuccess(t, rolledBack.Close(ctx))
	requireSuccess(t, fresh.Close(ctx))
	step := after.Migrations[0].Steps()[1]
	execSQL(t, pool, "UPDATE db3_go_migrations SET checksum=? WHERE owner=? AND migration_id=?", strings.Repeat("0", 64), step.Owner, step.ID)
	if admitted, err := previous.StartRuntime(ctx); !errors.Is(err, migrations.ErrHistory) {
		if admitted != nil {
			requireSuccess(t, admitted.Close(ctx))
		}
		t.Fatalf("rollback accepted unverified newer assets: %v", err)
	}
	execSQL(t, pool, "UPDATE db3_go_migrations SET checksum=? WHERE owner=? AND migration_id=?", step.Checksum, step.Owner, step.ID)

	contract := migrations.Migration{ID: "20261211000300_remove_editor_note", Phase: migrations.Contract,
		Up: []string{fixture.Expand.Down}}
	candidate.Version = "2.0.0"
	sets := []migrations.Migration{initialAsset(fixture), expansionAsset(fixture), contract}
	candidate.Migrations = []migrations.Set{migrations.MustDefine(step.Owner, sets,
		migrations.RequireTable("portable_migration_notes", "id title"))}
	removal := newManager(t, pool, candidate)
	if err := removal.Expand(ctx, candidate.ID); !errors.Is(err, migrations.ErrContract) {
		t.Fatalf("online expansion accepted a contract migration: %v", err)
	}
	requireSuccess(t, removal.Install(ctx, candidate.ID, migrations.Policy{AllowContract: true}))
	if admitted, err := previous.StartRuntime(ctx); err == nil {
		requireSuccess(t, admitted.Close(ctx))
		t.Fatal("offline contraction retained obsolete binary admission")
	}
}

// TestInterruptedExpansionCanFinishAfterInspectedRepair verifies the live serving release survives a lost acknowledgement.
func TestInterruptedExpansionCanFinishAfterInspectedRepair(t *testing.T) {
	pool := testdb.Open(t, "expand_repair")
	ctx := t.Context()
	fixture := loadExpansionFixture(t)
	before, after := expansionDefinitions(fixture)
	previous := newManager(t, pool, before)
	next := newManager(t, pool, after)
	requireSuccess(t, previous.Initialize(ctx))
	requireSuccess(t, previous.Install(ctx, before.ID, migrations.Policy{}))
	old := startRuntime(t, previous)
	step := after.Migrations[0].Steps()[1]
	execSQL(t, pool, `CREATE TRIGGER reject_online_ack BEFORE UPDATE ON db3_go_migrations FOR EACH ROW
		BEGIN IF NEW.owner='apps/notes-expansion' AND NEW.state='applied' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture rejects acknowledgement'; END IF; END`)
	if err := next.Expand(ctx, after.ID); !errors.Is(err, migrations.ErrUncertain) {
		t.Fatalf("missing acknowledgement did not mark uncertainty: %v", err)
	}
	releases, err := next.List(ctx)
	requireSuccess(t, err)
	if len(releases) != 1 || releases[0].Version != before.Version || releases[0].ExpandingTo != after.Version {
		t.Fatalf("missing interrupted release identity: %v", releases)
	}
	if err := previous.Check(ctx); !errors.Is(err, apps.ErrExpansionPending) {
		t.Fatalf("previous code ignored the pending expansion: %v", err)
	}
	if err := next.Check(ctx); !errors.Is(err, apps.ErrExpansionPending) {
		t.Fatalf("new code ignored the pending expansion: %v", err)
	}
	if !old.Active(before.ID) {
		t.Fatal("existing runtime lost the release it was already serving")
	}
	described, err := old.Describe(ctx)
	requireSuccess(t, err)
	if len(described) != 1 || !described[0].Ready || described[0].InstalledVersion == nil ||
		*described[0].InstalledVersion != before.Version || described[0].ExpandingTo != after.Version {
		t.Fatalf("catalogue lost the serving version or the staged target: %v", described)
	}
	host, err := apps.NewManagedHost(apps.Generation[*apps.Runtime]{Runtime: old, Service: old},
		func(context.Context) (apps.Generation[*apps.Runtime], error) {
			return apps.Generation[*apps.Runtime]{}, errors.New("unexpected replacement during expansion")
		}, 3*time.Second)
	requireSuccess(t, err)
	if _, err := host.Manage(ctx, apps.DisableApp, before.ID); !errors.Is(err, apps.ErrExpansionPending) {
		t.Fatalf("generic online management accepted a pending expansion: %v", err)
	}
	_, release, err := host.Acquire()
	requireSuccess(t, err)
	release()
	execSQL(t, pool, "INSERT INTO portable_migration_notes (id,title) VALUES (?,?)", fixture.OlderWriter.ID, fixture.OlderWriter.Title)
	var annotation sql.NullString
	err = pool.QueryRowContext(ctx, "SELECT editor_note FROM portable_migration_notes WHERE id=?", fixture.OlderWriter.ID).Scan(&annotation)
	requireSuccess(t, err)
	execSQL(t, pool, "DROP TRIGGER reject_online_ack")
	if err := next.Expand(ctx, after.ID); !errors.Is(err, migrations.ErrUncertain) {
		t.Fatalf("another call retried uncertain DDL: %v", err)
	}
	wrong := after
	wrong.Version = "1.2.0"
	if err := newManager(t, pool, wrong).Expand(ctx, wrong.ID); !errors.Is(err, apps.ErrExpansionPending) {
		t.Fatalf("wrong release attempted to finish the expansion: %v", err)
	}
	edited := fixture
	edited.Expand.Up += " "
	_, changed := expansionDefinitions(edited)
	changedManager := newManager(t, pool, changed)
	if err := changedManager.Expand(ctx, changed.ID); !errors.Is(err, apps.ErrExpansionPending) {
		t.Fatalf("same version with a changed asset attempted to finish the expansion: %v", err)
	}
	changedStep := changed.Migrations[0].Steps()[1]
	if err := changedManager.RepairMigration(ctx, changed.ID, changedStep.Owner, changedStep.ID, changedStep.Checksum, migrations.AppliedAfterInspection); !errors.Is(err, apps.ErrExpansionPending) {
		t.Fatalf("same version with a changed asset attempted to acknowledge the expansion: %v", err)
	}
	if err := next.Disable(ctx, after.ID); !errors.Is(err, apps.ErrRuntimesPresent) {
		t.Fatalf("disabled with a live runtime: %v", err)
	}
	requireSuccess(t, next.RepairMigration(ctx, after.ID, step.Owner, step.ID, step.Checksum, migrations.AppliedAfterInspection))
	requireSuccess(t, next.Expand(ctx, after.ID))
	requireSuccess(t, previous.Check(ctx))
	requireSuccess(t, next.Check(ctx))
	requireSuccess(t, host.Close(ctx))
}

// loadExpansionFixture reads the same authored schema and older-writer data as the peer editions.
func loadExpansionFixture(t *testing.T) expansionFixture {
	t.Helper()
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		root = filepath.Join("..", "contracts")
	}
	raw, err := os.ReadFile(filepath.Join(root, "fixtures", "migration-upgrade-v1.json"))
	requireSuccess(t, err)
	var fixture expansionFixture
	requireSuccess(t, json.Unmarshal(raw, &fixture))
	return fixture
}

// expansionDefinitions builds the two app declarations around the shared schema fixture.
func expansionDefinitions(fixture expansionFixture, schedules ...scheduler.Definition) (apps.Definition, apps.Definition) {
	const owner = "apps/notes-expansion"
	before := apps.Definition{
		Manifest: apps.Manifest{ID: "notes-expansion", Name: "Notes expansion", Version: "1.0.0", APIVersion: 1},
		Migrations: []migrations.Set{migrations.MustDefine(owner, []migrations.Migration{initialAsset(fixture)},
			migrations.RequireTable("portable_migration_notes", "id title"))},
		Schedules: schedules,
	}
	for _, schedule := range schedules {
		before.Jobs = append(before.Jobs, schedule.Job)
	}
	after := before
	after.Version = "1.1.0"
	after.Migrations = []migrations.Set{migrations.MustDefine(owner, []migrations.Migration{initialAsset(fixture), expansionAsset(fixture)},
		migrations.RequireTable("portable_migration_notes", "id title editor_note"))}
	return before, after
}

// initialAsset binds the immutable SQL from the first shared release.
func initialAsset(fixture expansionFixture) migrations.Migration {
	return migrations.Migration{ID: fixture.Initial.ID, Phase: migrations.Expand, Up: []string{fixture.Initial.Up}}
}

// expansionAsset binds the reviewed addition and its authored reversal from the fixture.
func expansionAsset(fixture expansionFixture) migrations.Migration {
	return migrations.Migration{ID: fixture.Expand.ID, Phase: migrations.Expand,
		Up: []string{fixture.Expand.Up}, Down: []string{fixture.Expand.Down}}
}

// settleTestDelivery processes exactly the intended queue ID before the next lifecycle check.
func settleTestDelivery(t *testing.T, work *queue.Queue, name, id string) {
	t.Helper()
	lease, err := work.Claim(t.Context(), name, time.Minute)
	requireSuccess(t, err)
	if lease == nil || lease.ID != id {
		t.Fatalf("worker did not claim %s from %s", id, name)
	}
	requireSuccess(t, work.Finish(t.Context(), *lease, true, 0))
}
