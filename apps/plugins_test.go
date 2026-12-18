package apps_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/db3ai/framework-go/apps"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/internal/testdb"
)

type pluginFixture struct {
	Version                                       int
	Organization, OtherOrganization, App, Sibling apps.PluginScope
	Parents                                       map[string]string
	ActorID                                       string
}

// loadPluginFixture reads the scope identities and host ancestry used across editions.
func loadPluginFixture(t *testing.T) pluginFixture {
	t.Helper()
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		root = filepath.Join("..", "contracts")
	}
	body, err := os.ReadFile(filepath.Join(root, "fixtures", "app-plugins-v1.json"))
	requireSuccess(t, err)
	var fixture pluginFixture
	requireSuccess(t, json.Unmarshal(body, &fixture))
	if fixture.Version != 1 {
		t.Fatal("unexpected plugin fixture version")
	}
	return fixture
}

// TestScopedPluginActivation exercises defaults, hosted-app ancestry, idempotence and rollback across processes.
func TestScopedPluginActivation(t *testing.T) {
	pool := testdb.Open(t, "plugin_scope")
	ctx := t.Context()
	fixture := loadPluginFixture(t)
	const base, child = "scanner", "security_ai"
	guardFailure := errors.New("the host refused the change")
	effectFailure := errors.New("the change effect failed")
	var effects atomic.Int32
	childDefinition := apps.Definition{
		Manifest: apps.Manifest{ID: child, Name: "Notes Review", Version: "1.0.0", APIVersion: 1,
			Requires: map[string]uint32{base: 1}, Plugin: &apps.PluginSpec{Scope: fixture.App.Type}},
		PluginHooks: apps.PluginHooks{
			Activated: func(ctx context.Context, tx *sql.Tx, change apps.PluginChange) error {
				effects.Add(1)
				_, err := tx.ExecContext(ctx, "INSERT INTO plugin_effects(scope_id) VALUES (?)", change.Scope.ID)
				return err
			},
		},
	}
	baseDefinition := apps.Definition{Manifest: apps.Manifest{ID: base, Name: "Notes Access", Version: "1.0.0", APIVersion: 1,
		Plugin: &apps.PluginSpec{Scope: fixture.Organization.Type, DefaultOn: true}}}
	manager := newManager(t, pool, childDefinition, baseDefinition)
	requireSuccess(t, manager.Initialize(ctx))
	requireSuccess(t, manager.Install(ctx, base, migrations.Policy{}))
	requireSuccess(t, manager.Install(ctx, child, migrations.Policy{}))
	execSQL(t, pool, "CREATE TABLE plugin_effects (scope_id VARBINARY(120) NOT NULL PRIMARY KEY) ENGINE=InnoDB")
	options := apps.PluginOptions{
		Parents: map[string]apps.PluginParent{fixture.App.Type: func(_ context.Context, _ *sql.Tx, id string) (apps.PluginScope, bool, error) {
			parent, exists := fixture.Parents[id]
			return apps.PluginScope{Type: fixture.Organization.Type, ID: parent}, exists, nil
		}},
		Checks: []apps.PluginHook{func(_ context.Context, _ *sql.Tx, change apps.PluginChange) error {
			if change.ActorID != fixture.ActorID {
				return guardFailure
			}
			return nil
		}},
		Changed: func(_ context.Context, _ *sql.Tx, change apps.PluginChange) error {
			if change.AppID == child && change.Scope == fixture.Sibling && change.Active {
				return effectFailure
			}
			return nil
		},
	}
	first := startRuntime(t, manager)
	second := startRuntime(t, manager)
	one, err := apps.NewPlugins(first, options)
	requireSuccess(t, err)
	two, err := apps.NewPlugins(second, options)
	requireSuccess(t, err)
	expectPluginState(t, one, base, fixture.App, true)
	expectPluginState(t, one, child, fixture.App, false)
	if _, err := one.SetActive(ctx, child, fixture.Organization, fixture.ActorID, true); !errors.Is(err, apps.ErrPluginScope) {
		t.Fatalf("accepted a switch at another scope type: %v", err)
	}
	if _, err := one.SetActive(ctx, child, fixture.App, "other", true); !errors.Is(err, guardFailure) {
		t.Fatalf("ignored the host activation check: %v", err)
	}
	errorsSeen := make(chan error, 2)
	var concurrent sync.WaitGroup
	for _, service := range []*apps.Plugins{one, two} {
		concurrent.Go(func() {
			_, err := service.SetActive(ctx, child, fixture.App, fixture.ActorID, true)
			errorsSeen <- err
		})
	}
	concurrent.Wait()
	close(errorsSeen)
	for err := range errorsSeen {
		requireSuccess(t, err)
	}
	if effects.Load() != 1 {
		t.Fatalf("duplicate activation effects: %d", effects.Load())
	}
	states, err := two.List(ctx, fixture.App)
	requireSuccess(t, err)
	if len(states) != 2 || states[0] != (apps.PluginState{AppID: base, Scope: fixture.Organization, Active: true}) ||
		states[1] != (apps.PluginState{AppID: child, Scope: fixture.App, Active: true}) {
		t.Fatalf("list did not resolve the effective scopes: %+v", states)
	}
	if _, err := two.SetActive(ctx, base, fixture.Organization, fixture.ActorID, false); !errors.Is(err, apps.ErrPluginDependency) {
		t.Fatalf("withdrawal stranded a dependent plugin: %v", err)
	}
	if _, err := one.SetActive(ctx, child, fixture.Sibling, fixture.ActorID, true); !errors.Is(err, effectFailure) {
		t.Fatalf("expected effect failure to reject the transition: %v", err)
	}
	expectPluginState(t, two, child, fixture.Sibling, false)
	var rows int
	requireSuccess(t, pool.QueryRowContext(ctx, "SELECT COUNT(*) FROM plugin_effects").Scan(&rows))
	if rows != 1 {
		t.Fatalf("failed effect left app data committed: %d rows", rows)
	}
	_, err = one.SetActive(ctx, child, fixture.App, fixture.ActorID, false)
	requireSuccess(t, err)
	_, err = two.SetActive(ctx, base, fixture.Organization, fixture.ActorID, false)
	requireSuccess(t, err)
	expectPluginState(t, one, base, fixture.OtherOrganization, true)
	if _, err := two.SetActive(ctx, child, fixture.App, fixture.ActorID, true); !errors.Is(err, apps.ErrPluginDependency) {
		t.Fatalf("activation skipped the parent scope requirement: %v", err)
	}
	requireSuccess(t, first.Close(ctx))
	requireSuccess(t, second.Close(ctx))
	restarted := startRuntime(t, manager)
	store, err := apps.NewPlugins(restarted, options)
	requireSuccess(t, err)
	expectPluginState(t, store, base, fixture.Organization, false)
}

// expectPluginState checks a fresh effective availability lookup.
func expectPluginState(t *testing.T, service *apps.Plugins, id string, scope apps.PluginScope, want bool) {
	t.Helper()
	got, err := service.IsActive(t.Context(), id, scope)
	requireSuccess(t, err)
	if got != want {
		t.Fatalf("plugin %s at %v active=%t, expected %t", id, scope, got, want)
	}
}
