package apps_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/db3ai/framework-go/apps"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/internal/testdb"
)

type lifecycleFixture struct {
	Version    int
	Dependency string
	Feature    string
	Trace      []string
}

// loadLifecycleFixture reads the ordered startup and cleanup observations used by all editions.
func loadLifecycleFixture(t *testing.T) lifecycleFixture {
	t.Helper()
	directory := os.Getenv("DB3_CONTRACTS_DIR")
	if directory == "" {
		directory = filepath.Join("..", "contracts")
	}
	body, err := os.ReadFile(filepath.Join(directory, "fixtures", "app-lifecycle-v1.json"))
	requireSuccess(t, err)
	var fixture lifecycleFixture
	requireSuccess(t, json.Unmarshal(body, &fixture))
	if fixture.Version != 1 {
		t.Fatalf("unexpected lifecycle fixture version %d", fixture.Version)
	}
	return fixture
}

// TestMaintenanceHooksQuarantineAndRetry preserves the applied schema and atomic hook writes.
func TestMaintenanceHooksQuarantineAndRetry(t *testing.T) {
	pool := testdb.Open(t, "app_maintenance_hooks")
	ctx := t.Context()
	interrupted := errors.New("setup interrupted")
	inUse := errors.New("the reports app is still in use")
	attempts := 0
	refuseRemoval := true
	app := apps.Definition{
		Manifest: apps.Manifest{ID: "reports", Name: "Reports", Version: "1.0.0", APIVersion: 1},
		Migrations: []migrations.Set{migrations.MustDefine("apps/reports", []migrations.Migration{{
			ID: "20261212000100_create_reports_setup", Phase: migrations.Expand,
			Up: []string{"CREATE TABLE reports_setup (id INT PRIMARY KEY, setting VARCHAR(24) NOT NULL) ENGINE=InnoDB"},
		}}, migrations.RequireTable("reports_setup", "id setting"))},
		AfterInstall: func(ctx context.Context, transaction *sql.Tx) error {
			attempts++
			if _, err := transaction.ExecContext(ctx, "INSERT INTO reports_setup VALUES (1,'hourly') ON DUPLICATE KEY UPDATE setting='hourly'"); err != nil {
				return err
			}
			if attempts == 1 {
				return interrupted
			}
			return nil
		},
		BeforeUninstall: func(ctx context.Context, transaction *sql.Tx) error {
			if !refuseRemoval {
				return nil
			}
			if _, err := transaction.ExecContext(ctx, "UPDATE reports_setup SET setting='withdrawing' WHERE id=1"); err != nil {
				return err
			}
			return inUse
		},
	}
	manager := newManager(t, pool, app)
	requireSuccess(t, manager.Initialize(ctx))
	if err := manager.Install(ctx, app.ID, migrations.Policy{}); !errors.Is(err, interrupted) {
		t.Fatalf("install did not report hook failure: %v", err)
	}
	failed, err := manager.List(ctx)
	requireSuccess(t, err)
	if len(failed) != 1 || failed[0].State != apps.Failed {
		t.Fatalf("failed hook exposed a partial installation: %v", failed)
	}
	var settings int
	requireSuccess(t, pool.QueryRowContext(ctx, "SELECT COUNT(*) FROM reports_setup").Scan(&settings))
	if settings != 0 {
		t.Fatalf("failed hook committed setup data: %d", settings)
	}
	unavailable := startRuntime(t, manager)
	if unavailable.Active(app.ID) {
		t.Fatal("runtime admitted an app whose setup failed")
	}
	requireSuccess(t, unavailable.Close(ctx))
	requireSuccess(t, manager.Install(ctx, app.ID, migrations.Policy{}))
	if attempts != 2 {
		t.Fatalf("expected one hook retry, got %d attempts", attempts)
	}
	candidate := app
	candidate.Version = "1.1.0"
	if err := newManager(t, pool, candidate).Expand(ctx, app.ID); err == nil || !strings.Contains(err.Error(), "offline installation") {
		t.Fatalf("published a release before its offline setup ran: %v", err)
	}
	requireSuccess(t, manager.Disable(ctx, app.ID))
	requireSuccess(t, manager.Enable(ctx, app.ID))
	if err := manager.Uninstall(ctx, app.ID); !errors.Is(err, inUse) {
		t.Fatalf("uninstall ignored its app-owned preflight: %v", err)
	}
	active, err := manager.List(ctx)
	requireSuccess(t, err)
	if active[0].State != apps.Enabled || attempts != 2 {
		t.Fatalf("uninstall refusal changed state or reran setup: %v after %d attempts", active, attempts)
	}
	refuseRemoval = false
	requireSuccess(t, manager.Uninstall(ctx, app.ID))
	var setting string
	requireSuccess(t, pool.QueryRowContext(ctx, "SELECT setting FROM reports_setup WHERE id=1").Scan(&setting))
	if setting != "hourly" {
		t.Fatalf("withdrawal changed saved settings: %q", setting)
	}
}

// TestLifecycleHookOrderAndDrain shares the partial-start trace and exercises retry-safe shutdown.
func TestLifecycleHookOrderAndDrain(t *testing.T) {
	pool := testdb.Open(t, "app_resources")
	ctx := t.Context()
	fixture := loadLifecycleFixture(t)
	var trace []string
	setupFailure := errors.New("listener startup rejected")
	shutdownFailure := errors.New("listener cleanup needs retry")
	failStartup := true
	failCleanup := false
	handle := &struct{ name string }{fixture.Dependency}
	base := apps.Definition{
		Manifest: apps.Manifest{ID: fixture.Dependency, Name: "Base", Version: "1.0.0", APIVersion: 1},
		Start: func(_ context.Context, startup *apps.StartContext) error {
			trace = append(trace, "start "+fixture.Dependency)
			startup.Service = handle
			startup.Defer(func(context.Context) error {
				trace = append(trace, "stop "+fixture.Dependency)
				return nil
			})
			return nil
		},
	}
	feature := apps.Definition{
		Manifest: apps.Manifest{ID: fixture.Feature, Name: "Reports", Version: "1.0.0", APIVersion: 1,
			Requires: map[string]uint32{base.ID: 1}},
		Start: func(_ context.Context, startup *apps.StartContext) error {
			trace = append(trace, "start "+fixture.Feature)
			if service, exists := startup.Dependency(base.ID); !exists || service != handle {
				return errors.New("dependency service is unavailable during startup")
			}
			startup.Defer(func(context.Context) error {
				trace = append(trace, "stop "+fixture.Feature+" cache")
				return nil
			})
			startup.Defer(func(context.Context) error {
				trace = append(trace, "stop "+fixture.Feature+" listener")
				if failCleanup {
					return shutdownFailure
				}
				return nil
			})
			if failStartup {
				return setupFailure
			}
			return nil
		},
	}
	manager := newManager(t, pool, feature, base)
	requireSuccess(t, manager.Initialize(ctx))
	requireSuccess(t, manager.Install(ctx, base.ID, migrations.Policy{}))
	requireSuccess(t, manager.Install(ctx, feature.ID, migrations.Policy{}))
	requireSuccess(t, manager.Check(ctx))
	if len(trace) != 0 {
		t.Fatalf("maintenance started process resources: %v", trace)
	}
	if _, err := manager.StartRuntime(ctx); !errors.Is(err, setupFailure) {
		t.Fatalf("expected startup failure, got %v", err)
	}
	if !slices.Equal(trace, fixture.Trace) {
		t.Fatalf("partial startup produced %v, expected %v", trace, fixture.Trace)
	}
	markers, err := manager.Runtimes(ctx)
	requireSuccess(t, err)
	if len(markers) != 0 {
		t.Fatalf("successful cleanup left an uncertain process: %v", markers)
	}
	trace = nil
	failStartup = false
	runtime := startRuntime(t, manager)
	work, err := runtime.Enter()
	requireSuccess(t, err)
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := runtime.Close(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected interrupted drain, got %v", err)
	}
	if !slices.Equal(trace, fixture.Trace[:2]) {
		t.Fatalf("cleanup ran before the admitted operation drained: %v", trace)
	}
	work()
	failCleanup = true
	if err := runtime.Close(ctx); !errors.Is(err, shutdownFailure) {
		t.Fatalf("shutdown lost the cleanup failure: %v", err)
	}
	if !slices.Equal(trace, fixture.Trace) {
		t.Fatalf("one failed cleanup skipped another resource: %v", trace)
	}
	markers, err = manager.Runtimes(ctx)
	requireSuccess(t, err)
	if len(markers) != 1 || !markers[0].OwnsLock {
		t.Fatalf("unconfirmed cleanup lost its live maintenance guard: %v", markers)
	}
	if err := manager.Uninstall(ctx, feature.ID); !errors.Is(err, apps.ErrRuntimesPresent) {
		t.Fatalf("unconfirmed cleanup allowed maintenance: %v", err)
	}
	failCleanup = false
	requireSuccess(t, runtime.Close(ctx))
	if !slices.Equal(trace, append(slices.Clone(fixture.Trace), "stop "+fixture.Feature+" listener")) {
		t.Fatalf("shutdown repeated a completed cleanup: %v", trace)
	}
	if _, exists := runtime.Service(base.ID); exists {
		t.Fatal("shutdown retained a stopped service")
	}
	requireSuccess(t, manager.Uninstall(ctx, feature.ID))
}
