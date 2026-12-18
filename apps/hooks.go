package apps

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/db3ai/framework-go/queue"
)

// MaintenanceHook performs app-owned data writes or checks on the locked maintenance transaction.
// Keep writes retry-safe and put schema changes in authored migrations.
type MaintenanceHook func(context.Context, *sql.Tx) error

// StartHook runs after admission validates the full installed schema and dependency order.
type StartHook func(context.Context, *StartContext) error

// Cleanup releases one acquired resource. A failed or interrupted cleanup may be tried again.
type Cleanup func(context.Context) error

// StartContext binds a feature's setup to this process. Use it only during the start hook.
type StartContext struct {
	// Database is the host's pool. The process marker owns a separate connection.
	Database *sql.DB
	// App is the admitted release for this hook.
	App Installation
	// Service optionally publishes one app-owned handle after successful startup.
	Service any

	services map[string]any
	cleanup  []Cleanup
	runtime  *Runtime
}

// Queue binds a service producer to the host's admitted job factories.
func (startup *StartContext) Queue() (*queue.Queue, error) {
	return startup.runtime.Queue()
}

// Dependency resolves a started parent or declared dependency's public service.
func (startup *StartContext) Dependency(id string) (any, bool) {
	if id != parent(startup.App.ID) && startup.App.Requires[id] == 0 && startup.App.Optional[id] == 0 {
		return nil, false
	}
	service, exists := startup.services[id]
	return service, exists
}

// Defer records cleanup immediately after acquiring a process-local resource.
func (startup *StartContext) Defer(cleanup Cleanup) {
	if cleanup != nil {
		startup.cleanup = append(startup.cleanup, cleanup)
	}
}

type deferredCleanup struct {
	app string
	run Cleanup
}

// startApps starts admitted hooks in dependency order and captures cleanup even after failure.
func (runtime *Runtime) startApps(ctx context.Context) error {
	runtime.services = make(map[string]any)
	for _, id := range runtime.manager.order {
		app, active := runtime.apps[id]
		hook := runtime.manager.definitions[id].start
		if !active || hook == nil {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		startup := &StartContext{
			Database: runtime.manager.pool,
			App:      copyInstallation(app),
			services: runtime.services,
			runtime:  runtime,
		}
		err := hook(ctx, startup)
		for _, cleanup := range startup.cleanup {
			runtime.cleanup = append(runtime.cleanup, deferredCleanup{app: id, run: cleanup})
		}
		if err != nil {
			return fmt.Errorf("start app %q: %w", id, err)
		}
		if startup.Service != nil {
			runtime.services[id] = startup.Service
		}
	}
	return ctx.Err()
}

// closeApps drains acquired resources in reverse order, retaining only unresolved callbacks for retry.
func (runtime *Runtime) closeApps(ctx context.Context) error {
	var failure error
	for index := len(runtime.cleanup) - 1; index >= 0; index-- {
		item := &runtime.cleanup[index]
		if item.run == nil {
			continue
		}
		if err := ctx.Err(); err != nil {
			return errors.Join(failure, err)
		}
		if err := item.run(ctx); err != nil {
			failure = errors.Join(failure, fmt.Errorf("clean up app %q: %w", item.app, err))
		} else {
			item.run = nil
		}
	}
	if failure == nil {
		runtime.cleanup = nil
		runtime.mu.Lock()
		clear(runtime.services)
		runtime.mu.Unlock()
	}
	return failure
}
