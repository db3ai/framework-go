package apps_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/db3ai/framework-go/apps"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/internal/testdb"
)

// TestManagedHostDrainsAndRestores proves the old service remains usable until an admitted operation exits.
func TestManagedHostDrainsAndRestores(t *testing.T) {
	ctx := t.Context()
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		root = filepath.Join("..", "contracts")
	}
	data, err := os.ReadFile(filepath.Join(root, "fixtures", "app-management-v1.json"))
	requireSuccess(t, err)
	var fixture struct {
		Version         int
		Action          apps.Action
		CompetingAction apps.Action
		Refusal         string
	}
	requireSuccess(t, json.Unmarshal(data, &fixture))
	if fixture.Version != 1 {
		t.Fatalf("unexpected online management fixture version %d", fixture.Version)
	}
	refusal := errors.New(fixture.Refusal)
	var stopped atomic.Int32
	definition := apps.Definition{
		Manifest: apps.Manifest{ID: "reports", Name: "Reports", Version: "1.0.0", APIVersion: 1},
		Start: func(_ context.Context, start *apps.StartContext) error {
			start.Service = "reports"
			start.Defer(func(context.Context) error { stopped.Add(1); return nil })
			return nil
		},
		BeforeUninstall: func(_ context.Context, _ *sql.Tx) error { return refusal },
	}
	pool := testdb.Open(t, "app_managed_host")
	manager := newManager(t, pool, definition)
	updated := definition
	updated.Version = "1.0.1"
	candidate := newManager(t, pool, updated)
	requireSuccess(t, manager.Initialize(ctx))
	requireSuccess(t, manager.Install(ctx, definition.ID, migrations.Policy{}))
	initial := startRuntime(t, manager)
	quiescing := make(chan struct{}, 1)
	host, err := apps.NewManagedHost(apps.Generation[*apps.Runtime]{
		Runtime: initial, Service: initial,
		Quiesce: func(context.Context) error { quiescing <- struct{}{}; return nil },
	}, func(ctx context.Context) (apps.Generation[*apps.Runtime], error) {
		runtime, err := manager.StartRuntime(ctx)
		return apps.Generation[*apps.Runtime]{Runtime: runtime, Service: runtime}, err
	}, 5*time.Second)
	requireSuccess(t, err)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := host.Close(cleanup); err != nil {
			t.Error(err)
		}
	})
	second := startRuntime(t, manager)
	_, refused := host.Manage(ctx, fixture.Action, definition.ID)
	requireSuccess(t, second.Close(ctx))
	if !errors.Is(refused, apps.ErrRuntimesPresent) {
		t.Fatalf("expected another process to block the transition, got %v", refused)
	}
	select {
	case <-quiescing:
		t.Fatal("host quiesced despite a second running process")
	default:
	}
	old, leave, err := host.Acquire()
	requireSuccess(t, err)
	defer leave()
	client, cancel := context.WithCancel(ctx)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := host.Manage(client, fixture.Action, definition.ID)
		result <- err
	}()
	select {
	case <-quiescing:
	case err := <-result:
		t.Fatalf("action failed before draining: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("app management did not start draining")
	}
	cancel()
	if _, done, err := host.Acquire(); !errors.Is(err, apps.ErrRuntimeClosing) {
		if done != nil {
			done()
		}
		t.Fatalf("admitted new request during app management: %v", err)
	}
	if _, err := host.Manage(ctx, fixture.CompetingAction, definition.ID); !errors.Is(err, apps.ErrManagementBusy) {
		t.Fatalf("admitted a competing action: %v", err)
	}
	if err := candidate.Expand(ctx, definition.ID); !errors.Is(err, apps.ErrManagementBusy) {
		t.Fatalf("admitted expansion during a serving process handoff: %v", err)
	}
	nested, err := old.Enter()
	requireSuccess(t, err)
	if service, available := old.Service(definition.ID); !available || service != "reports" || stopped.Load() != 1 {
		t.Errorf("work admitted before the drain lost access to the previous service: %v", service)
	}
	nested()
	leave()
	if err := <-result; !errors.Is(err, refusal) {
		t.Fatalf("expected lifecycle refusal and successful recovery, got %v", err)
	}
	replacement, release, err := host.Acquire()
	requireSuccess(t, err)
	defer release()
	if replacement.ID() == old.ID() || !replacement.Active(definition.ID) || stopped.Load() != 2 {
		t.Fatal("rejected uninstall did not restore a fresh enabled runtime")
	}
}
