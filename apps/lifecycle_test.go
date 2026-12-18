package apps_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/db3ai/framework-go/apps"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/internal/testdb"
	"github.com/db3ai/framework-go/queue"
	"github.com/db3ai/framework-go/scheduler"
)

// TestSharedAppScheduleMaintenance runs the same app-owned schedule scenario as TypeScript and Rust.
func TestSharedAppScheduleMaintenance(t *testing.T) {
	pool := testdb.Open(t, "app_schedule")
	ctx := t.Context()
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		root = filepath.Join("..", "contracts")
	}
	raw, err := os.ReadFile(filepath.Join(root, "fixtures", "scheduler-v1.json"))
	requireSuccess(t, err)
	var fixture struct {
		Maintenance struct {
			Owner, Job, Schedule                    string
			WaitingWhenRefused, WaitingAfterRemoval int
		}
	}
	requireSuccess(t, json.Unmarshal(raw, &fixture))
	spec := fixture.Maintenance
	job := queue.JobType{Name: spec.Job, Version: 1}
	preflight := errors.New("app-owned resources are still in use")
	refuseRemoval := true
	hookCalls := 0
	manager := newManager(t, pool, apps.Definition{
		Manifest:   apps.Manifest{ID: spec.Owner, Name: "Social", Version: "1.0.0", APIVersion: 1},
		Migrations: []migrations.Set{scheduler.Migrations()},
		Jobs:       []queue.JobType{job},
		BeforeUninstall: func(context.Context, *sql.Tx) error {
			hookCalls++
			if refuseRemoval {
				return preflight
			}
			return nil
		},
	})
	work, err := queue.New(pool)
	requireSuccess(t, err)
	requireSuccess(t, work.Migrate(ctx))
	// Seed the legacy environment-managed schedule before the registry exists.
	_, err = migrations.Apply(ctx, pool, migrations.Policy{}, scheduler.Migrations())
	requireSuccess(t, err)
	service, err := scheduler.New(pool, scheduler.Definition{
		Name: spec.Schedule, Job: job, Cadence: scheduler.Hourly(), Queue: "app-delayed",
	})
	requireSuccess(t, err)
	after := time.Now().UTC().Add(2 * time.Hour)
	_, err = service.KeepAt(ctx, after)
	requireSuccess(t, err)
	original := waitingRuns(t, service, 1)[0]
	requireSuccess(t, manager.Initialize(ctx))
	requireSuccess(t, manager.InstallInitial(ctx, spec.Owner, migrations.Policy{}))
	if waitingRuns(t, service, 1)[0].JobID != original.JobID {
		t.Fatal("adopting the legacy feature replaced a scheduled delivery")
	}

	runtime := startRuntime(t, manager)
	ordinary, err := work.Dispatch(ctx, "ordinary", job.Name, job.Version, []byte(`{}`), queue.Options{})
	requireSuccess(t, err)
	if err := manager.Uninstall(ctx, spec.Owner); !errors.Is(err, apps.ErrRuntimesPresent) {
		t.Fatalf("a live runtime must fence app maintenance: %v", err)
	}
	requireSuccess(t, runtime.Close(ctx))
	if err := manager.Uninstall(ctx, spec.Owner); !errors.Is(err, scheduler.ErrOutstandingWork) {
		t.Fatalf("ordinary work must block removal: %v", err)
	}
	if hookCalls != 0 {
		t.Fatal("uninstall entered app code while framework work still blocked removal")
	}
	if waitingRuns(t, service, spec.WaitingWhenRefused)[0].JobID != original.JobID {
		t.Fatal("refused maintenance changed the scheduled job ID")
	}

	workerRuntime := startRuntime(t, manager)
	lease, err := work.Claim(ctx, "ordinary", time.Minute)
	requireSuccess(t, err)
	if lease == nil || lease.ID != ordinary {
		t.Fatal("replacement worker did not find the original ordinary job")
	}
	requireSuccess(t, work.Finish(ctx, *lease, true, 0))
	requireSuccess(t, workerRuntime.Close(ctx))

	if err := manager.Uninstall(ctx, spec.Owner); !errors.Is(err, preflight) {
		t.Fatalf("expected app-specific uninstall refusal, got %v", err)
	}
	if waitingRuns(t, service, spec.WaitingWhenRefused)[0].JobID != original.JobID {
		t.Fatal("an uninstall hook refusal retired a scheduled delivery")
	}
	assertState(t, manager, spec.Owner, apps.Enabled)
	refuseRemoval = false

	execSQL(t, pool, `CREATE TRIGGER reject_app_change BEFORE UPDATE ON db3_go_apps FOR EACH ROW
		BEGIN IF NEW.state='uninstalled' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture rejects state'; END IF; END`)
	if err := manager.Uninstall(ctx, spec.Owner); err == nil {
		t.Fatal("the rejected state change reported success")
	}
	if waitingRuns(t, service, spec.WaitingWhenRefused)[0].JobID != original.JobID {
		t.Fatal("a rollback lost the original scheduled job")
	}
	if _, err := work.Find(ctx, original.Queue, original.JobID); err != nil {
		t.Fatalf("rollback preserved a receipt without its queued job: %v", err)
	}
	assertState(t, manager, spec.Owner, apps.Enabled)
	execSQL(t, pool, "DROP TRIGGER reject_app_change")

	requireSuccess(t, manager.Disable(ctx, spec.Owner))
	assertState(t, manager, spec.Owner, apps.Disabled)
	waitingRuns(t, service, spec.WaitingAfterRemoval)
	if _, err := work.Find(ctx, original.Queue, original.JobID); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("retired schedule left its queued job behind: %v", err)
	}
	if result, err := work.Find(ctx, "ordinary", ordinary); err != nil || result.State != "succeeded" {
		t.Fatalf("maintenance lost a terminal delivery: %v", err)
	}
	requireSuccess(t, manager.Enable(ctx, spec.Owner))
	_, err = service.KeepAt(ctx, after)
	requireSuccess(t, err)
	if waitingRuns(t, service, 1)[0].JobID == original.JobID {
		t.Fatal("the enabled app did not accept a new delivery")
	}
	requireSuccess(t, manager.Uninstall(ctx, spec.Owner))
	assertState(t, manager, spec.Owner, apps.Uninstalled)
	waitingRuns(t, service, spec.WaitingAfterRemoval)
	requireSuccess(t, manager.InstallInitial(ctx, spec.Owner, migrations.Policy{}))
	assertState(t, manager, spec.Owner, apps.Uninstalled)
	requireSuccess(t, manager.Install(ctx, spec.Owner, migrations.Policy{}))
	assertState(t, manager, spec.Owner, apps.Enabled)
}

// TestAppReleaseRetainsDataAndCompatibleJobs checks schema, versioned jobs and retained dependencies.
func TestAppReleaseRetainsDataAndCompatibleJobs(t *testing.T) {
	pool := testdb.Open(t, "app_release")
	ctx := t.Context()
	first := migrations.Migration{
		ID: "20261212000000_reports", Phase: migrations.Expand,
		Up: []string{"CREATE TABLE app_reports (id INT PRIMARY KEY, title VARCHAR(80) NOT NULL) ENGINE=InnoDB"},
	}
	second := migrations.Migration{
		ID: "20261212010000_count", Phase: migrations.Expand,
		Up: []string{"ALTER TABLE app_reports ADD COLUMN note_count INT NULL"},
	}
	versionOne := queue.JobType{Name: "reports.refresh", Version: 1}
	versionTwo := queue.JobType{Name: versionOne.Name, Version: 2}
	reports := apps.Definition{
		Manifest: apps.Manifest{ID: "reports", Name: "Reports", Version: "1.0.0", APIVersion: 1},
		Migrations: []migrations.Set{migrations.MustDefine("apps/reports", []migrations.Migration{first},
			migrations.RequireTable("app_reports", "id title"))},
		Jobs: []queue.JobType{versionOne},
	}
	export := apps.Definition{Manifest: apps.Manifest{
		ID: "reports/export", Name: "Export", Version: "1.0.0", APIVersion: 1, Requires: map[string]uint32{"reports": 1},
	}}
	baseline := newManager(t, pool, reports, export)
	work, err := queue.New(pool)
	requireSuccess(t, err)
	requireSuccess(t, work.Migrate(ctx))
	requireSuccess(t, baseline.Initialize(ctx))
	if baseline.Install(ctx, "reports/export", migrations.Policy{}) == nil {
		t.Fatal("installed a child before its required app")
	}
	requireSuccess(t, baseline.Install(ctx, "reports", migrations.Policy{}))
	requireSuccess(t, baseline.Install(ctx, "reports/export", migrations.Policy{}))
	execSQL(t, pool, "INSERT INTO app_reports (id,title) VALUES (1,'Saved report')")
	ordinary, err := work.Dispatch(ctx, "reports", versionOne.Name, versionOne.Version, []byte(`{}`), queue.Options{})
	requireSuccess(t, err)

	reports.Version = "1.1.0"
	reports.Migrations = []migrations.Set{migrations.MustDefine("apps/reports", []migrations.Migration{first, second},
		migrations.RequireTable("app_reports", "id title note_count"))}
	reports.Jobs = []queue.JobType{versionTwo}
	incompatible := newManager(t, pool, reports, export)
	if err := incompatible.Install(ctx, "reports", migrations.Policy{}); !errors.Is(err, scheduler.ErrOutstandingWork) {
		t.Fatalf("replaced a pending payload without keeping its handler: %v", err)
	}
	var columnCount int
	err = pool.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='app_reports' AND COLUMN_NAME='note_count'`).Scan(&columnCount)
	requireSuccess(t, err)
	if columnCount != 0 {
		t.Fatal("a refused upgrade executed its migration")
	}

	reports.Jobs = []queue.JobType{versionOne, versionTwo}
	compatible := newManager(t, pool, reports, export)
	requireSuccess(t, compatible.Install(ctx, "reports", migrations.Policy{}))
	if result, err := work.Find(ctx, "reports", ordinary); err != nil || result.Version != versionOne.Version {
		t.Fatalf("upgrade lost a compatible job: %v", err)
	}
	var title string
	requireSuccess(t, pool.QueryRowContext(ctx, "SELECT title FROM app_reports WHERE id=1").Scan(&title))
	if title != "Saved report" {
		t.Fatalf("upgrade lost the existing report: %q", title)
	}
	if _, err := baseline.StartRuntime(ctx); err == nil {
		t.Fatal("stale compiled code joined an upgraded app")
	}
	if err := baseline.Install(ctx, "reports", migrations.Policy{}); err == nil || !strings.Contains(err.Error(), "downgrade") {
		t.Fatalf("downgrade was not refused: %v", err)
	}
	if _, err := newManager(t, pool).StartRuntime(ctx); err == nil {
		t.Fatal("runtime ignored an enabled app missing its compiled code")
	}
	runtime := startRuntime(t, compatible)
	order := runtime.Installations()
	if len(order) != 2 || order[0].ID != "reports" || order[1].ID != "reports/export" {
		t.Fatalf("incorrect dependency order: %v", order)
	}
	lease, err := work.Claim(ctx, "reports", time.Minute)
	requireSuccess(t, err)
	if lease == nil || lease.ID != ordinary {
		t.Fatal("compatible worker did not claim the retained job")
	}
	requireSuccess(t, work.Finish(ctx, *lease, true, 0))
	requireSuccess(t, runtime.Close(ctx))
	reports.Version, reports.APIVersion = "2.0.0", 2
	if newManager(t, pool, reports, export).Install(ctx, "reports", migrations.Policy{}) == nil {
		t.Fatal("upgrade broke a dependant's required API generation")
	}
	if compatible.Disable(ctx, "reports") == nil {
		t.Fatal("an enabled dependant was stranded")
	}
	requireSuccess(t, compatible.Disable(ctx, "reports/export"))
	if compatible.Uninstall(ctx, "reports") == nil {
		t.Fatal("a retained dependant was stranded")
	}
	requireSuccess(t, compatible.Uninstall(ctx, "reports/export"))
	requireSuccess(t, compatible.Uninstall(ctx, "reports"))
	requireSuccess(t, pool.QueryRowContext(ctx, "SELECT title FROM app_reports WHERE id=1").Scan(&title))
	if title != "Saved report" {
		t.Fatalf("uninstall lost app data: %q", title)
	}
}

// TestAppPartialDDLRequiresRepair checks recovery after an executed step loses its acknowledgement.
func TestAppPartialDDLRequiresRepair(t *testing.T) {
	pool := testdb.Open(t, "app_repair")
	ctx := t.Context()
	first := migrations.Migration{
		ID: "20261212000000_imports", Phase: migrations.Expand,
		Up: []string{"CREATE TABLE app_imports (id INT PRIMARY KEY, title VARCHAR(80)) ENGINE=InnoDB"},
	}
	second := migrations.Migration{
		ID: "20261212010000_reviewed", Phase: migrations.Expand,
		Up: []string{"ALTER TABLE app_imports ADD COLUMN reviewed BOOLEAN NULL"},
	}
	app := apps.Definition{
		Manifest: apps.Manifest{ID: "imports", Name: "Imports", Version: "1.0.0", APIVersion: 1},
		Migrations: []migrations.Set{migrations.MustDefine("apps/imports", []migrations.Migration{first},
			migrations.RequireTable("app_imports", "id title"))},
	}
	baseline := newManager(t, pool, app)
	requireSuccess(t, baseline.Initialize(ctx))
	requireSuccess(t, baseline.Install(ctx, "imports", migrations.Policy{}))
	execSQL(t, pool, "INSERT INTO app_imports (id,title) VALUES (1,'Retained')")
	updated := migrations.MustDefine("apps/imports", []migrations.Migration{first, second},
		migrations.RequireTable("app_imports", "id title reviewed"))
	app.Migrations = []migrations.Set{updated}
	if err := newManager(t, pool, app).Install(ctx, "imports", migrations.Policy{}); err == nil {
		t.Fatal("amended an installed app's migration set without a release change")
	}
	app.Version = "1.1.0"
	manager := newManager(t, pool, app)
	execSQL(t, pool, `CREATE TRIGGER reject_migration_ack BEFORE UPDATE ON db3_go_migrations FOR EACH ROW
		BEGIN IF NEW.owner='apps/imports' AND NEW.state='applied' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture rejects acknowledgement'; END IF; END`)
	if err := manager.Install(ctx, "imports", migrations.Policy{}); !errors.Is(err, migrations.ErrUncertain) {
		t.Fatalf("missing migration acknowledgement was not retained as uncertain: %v", err)
	}
	assertState(t, manager, "imports", apps.Failed)
	runtime := startRuntime(t, manager)
	if runtime.Active("imports") {
		t.Fatal("a failed app joined the runtime")
	}
	requireSuccess(t, runtime.Close(ctx))
	var reviewed sql.NullBool
	requireSuccess(t, pool.QueryRowContext(ctx, "SELECT reviewed FROM app_imports WHERE id=1").Scan(&reviewed))
	if reviewed.Valid {
		t.Fatal("the migration did not retain its nullable field on older data")
	}
	execSQL(t, pool, "DROP TRIGGER reject_migration_ack")
	if err := manager.Install(ctx, "imports", migrations.Policy{}); !errors.Is(err, migrations.ErrUncertain) {
		t.Fatalf("retry attempted to execute an uncertain step again: %v", err)
	}
	step := updated.Steps()[1]
	if err := migrations.Repair(ctx, pool, updated, step.ID, "wrong-checksum", migrations.AppliedAfterInspection); err == nil {
		t.Fatal("mismatched repair checksum was accepted")
	}
	requireSuccess(t, migrations.Repair(ctx, pool, updated, step.ID, step.Checksum, migrations.AppliedAfterInspection))
	requireSuccess(t, manager.Install(ctx, "imports", migrations.Policy{}))
	assertState(t, manager, "imports", apps.Enabled)

	execSQL(t, pool, "DELETE FROM db3_go_migrations WHERE owner=? AND migration_id=?", step.Owner, step.ID)
	if err := manager.Install(ctx, "imports", migrations.Policy{}); err == nil || !strings.Contains(err.Error(), "previously installed") {
		t.Fatalf("a missing ledger entry authorized replay of an installed migration: %v", err)
	}
}

// TestRuntimeMarkersFenceMaintenance checks draining and recovery without a heartbeat.
func TestRuntimeMarkersFenceMaintenance(t *testing.T) {
	pool := testdb.Open(t, "app_runtime")
	pool.SetMaxOpenConns(2)
	ctx := t.Context()
	manager := newManager(t, pool, apps.Definition{
		Manifest: apps.Manifest{ID: "notes", Name: "Notes", Version: "1.0.0", APIVersion: 1},
	})
	requireSuccess(t, manager.Initialize(ctx))
	requireSuccess(t, manager.Install(ctx, "notes", migrations.Policy{}))
	runtime := startRuntime(t, manager)
	release, err := runtime.Enter()
	requireSuccess(t, err)
	defer release()
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := runtime.Close(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatalf("close did not wait for running work: %v", err)
	}
	if _, err := runtime.Enter(); !errors.Is(err, apps.ErrRuntimeClosing) {
		t.Fatalf("closing runtime admitted work: %v", err)
	}
	if err := manager.Disable(ctx, "notes"); !errors.Is(err, apps.ErrRuntimesPresent) {
		t.Fatalf("draining runtime failed to protect maintenance: %v", err)
	}
	markers, err := manager.Runtimes(ctx)
	requireSuccess(t, err)
	if len(markers) != 1 || markers[0].ID != runtime.ID() || !markers[0].OwnsLock {
		t.Fatalf("incorrect live marker status: %v", markers)
	}
	if manager.RecoverRuntime(ctx, runtime.ID(), apps.AllWorkStopped) == nil {
		t.Fatal("recovery removed a live session")
	}
	release()
	requireSuccess(t, runtime.Close(ctx))

	disconnected := startRuntime(t, manager)
	id := disconnected.ID()
	var connection uint64
	requireSuccess(t, pool.QueryRowContext(ctx, "SELECT IS_USED_LOCK(?)", "db3.go.app.runtime:"+id).Scan(&connection))
	// Remove only this fixture runtime's lock-owning connection to simulate a lost socket.
	execSQL(t, pool, "KILL CONNECTION "+strconv.FormatUint(connection, 10))
	// Wait for MariaDB to confirm the target lock was released before inspecting the marker.
	awaitReleasedLock(t, pool, "db3.go.app.runtime:"+id)
	markers, err = manager.Runtimes(ctx)
	requireSuccess(t, err)
	if len(markers) != 1 || markers[0].ID != id || markers[0].OwnsLock {
		t.Fatalf("lost connection did not preserve an uncertain marker: %v", markers)
	}
	if err := manager.Disable(ctx, "notes"); !errors.Is(err, apps.ErrRuntimesPresent) {
		t.Fatalf("a disconnected marker authorized maintenance: %v", err)
	}
	if manager.RecoverRuntime(ctx, id, 0) == nil {
		t.Fatal("recovery inferred permission from an absent lock")
	}
	requireSuccess(t, manager.RecoverRuntime(ctx, id, apps.AllWorkStopped))
	requireSuccess(t, disconnected.Close(ctx))
	requireSuccess(t, manager.Disable(ctx, "notes"))
}

// awaitReleasedLock blocks on a fixture-owned lock and releases the probe before returning its connection.
func awaitReleasedLock(t *testing.T, pool *sql.DB, name string) {
	t.Helper()
	conn, err := pool.Conn(t.Context())
	requireSuccess(t, err)
	defer conn.Close()
	var result sql.NullInt64
	requireSuccess(t, conn.QueryRowContext(t.Context(), "SELECT GET_LOCK(?,5)", name).Scan(&result))
	if !result.Valid || result.Int64 != 1 {
		t.Fatal("the database did not release the disconnected runtime's lock")
	}
	requireSuccess(t, conn.QueryRowContext(t.Context(), "SELECT RELEASE_LOCK(?)", name).Scan(&result))
	if !result.Valid || result.Int64 != 1 {
		t.Fatal("the fixture could not release its probe lock")
	}
}

// newManager constructs one tested catalogue over the fixture's disposable pool.
func newManager(t *testing.T, pool *sql.DB, definitions ...apps.Definition) *apps.Manager {
	t.Helper()
	manager, err := apps.New(pool, definitions...)
	requireSuccess(t, err)
	return manager
}

// startRuntime ensures every successfully registered fixture runtime is drained on failure.
func startRuntime(t *testing.T, manager *apps.Manager) *apps.Runtime {
	t.Helper()
	runtime, err := manager.StartRuntime(t.Context())
	requireSuccess(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := runtime.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	return runtime
}

// waitingRuns observes the public scheduler history for the application's waiting receipts.
func waitingRuns(t *testing.T, service *scheduler.Scheduler, count int) []scheduler.Occurrence {
	t.Helper()
	runs, err := service.History(t.Context(), "queued", 10)
	requireSuccess(t, err)
	if len(runs) != count {
		t.Fatalf("waiting runs = %d, want %d", len(runs), count)
	}
	return runs
}

// assertState reads the authoritative catalogue returned by the manager.
func assertState(t *testing.T, manager *apps.Manager, id string, state apps.State) {
	t.Helper()
	items, err := manager.List(t.Context())
	requireSuccess(t, err)
	index := slices.IndexFunc(items, func(item apps.Installation) bool { return item.ID == id })
	if index < 0 || items[index].State != state {
		t.Fatalf("app %s should be %s, catalogue = %v", id, state, items)
	}
}

// execSQL executes trusted setup or fault injection against the disposable fixture only.
func execSQL(t *testing.T, pool *sql.DB, query string, args ...any) {
	t.Helper()
	_, err := pool.ExecContext(t.Context(), query, args...)
	requireSuccess(t, err)
}

// requireSuccess stops the current fixture on an unexpected error.
func requireSuccess(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
