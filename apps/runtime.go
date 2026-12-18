package apps

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/db3ai/framework-go/apps/browser"
	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/queue"
)

// ErrRuntimeClosing means shutdown has stopped admitting new operations.
var ErrRuntimeClosing = errors.New("app runtime is closing")

// RecoveryConfirmation records the operator's independent verification that a runtime stopped.
type RecoveryConfirmation uint8

// AllWorkStopped confirms the process and any detached work can no longer use the app schema.
const AllWorkStopped RecoveryConfirmation = 1

// Runtime is an admitted process with a durable marker and one reserved connection.
// Its active catalogue is immutable for the process lifetime.
type Runtime struct {
	manager *Manager
	id      string
	apps    map[string]Installation

	mu         sync.Mutex
	closing    bool
	operations int
	drained    chan struct{}
	services   map[string]any

	closeGate    chan struct{}
	conn         *sql.Conn
	unregistered bool
	cleanup      []deferredCleanup
}

// RuntimeStatus reports a retained marker and whether its process lock is held.
type RuntimeStatus struct {
	ID       string `json:"id"`
	OwnsLock bool   `json:"ownsLock"`
}

// Runtimes lists the markers for a maintenance operator without exposing connection identities.
func (manager *Manager) Runtimes(ctx context.Context) (result []RuntimeStatus, err error) {
	err = migrations.WithLock(ctx, manager.pool, func(storage migrations.Maintenance) error {
		result, err = runtimeStatuses(ctx, storage.SQL())
		return err
	})
	return result, err
}

// runtimeStatuses projects the durable markers through the current maintenance connection.
func runtimeStatuses(ctx context.Context, conn *sql.Conn) ([]RuntimeStatus, error) {
	rows, err := conn.QueryContext(ctx, `SELECT id,IS_USED_LOCK(CONCAT(?,id)) IS NOT NULL
		FROM db3_go_app_runtimes ORDER BY started_at,id`, runtimeLock(""))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]RuntimeStatus, 0)
	for rows.Next() {
		var status RuntimeStatus
		if err := rows.Scan(&status.ID, &status.OwnsLock); err != nil {
			return nil, err
		}
		result = append(result, status)
	}
	return result, rows.Err()
}

// StartRuntime validates the installed catalogue, publishes a process marker and starts app resources.
// It runs no migrations. The marker protects the schema during startup and teardown.
func (manager *Manager) StartRuntime(ctx context.Context) (*Runtime, error) {
	if manager.pool.Stats().MaxOpenConnections == 1 {
		return nil, errors.New("app runtime needs a pool with room for its marker connection and application queries")
	}
	id, err := db.NewID()
	if err != nil {
		return nil, err
	}
	conn, err := manager.pool.Conn(ctx)
	if err != nil {
		return nil, err
	}
	runtime := &Runtime{
		manager: manager, id: id, conn: conn, drained: make(chan struct{}),
		closeGate: make(chan struct{}, 1),
	}
	admitted := false
	defer func() {
		if !admitted && runtime.conn != nil {
			discard(runtime.conn)
		}
	}()
	err = migrations.WithConnectionLock(ctx, conn, func(storage migrations.Maintenance) error {
		active, err := manager.active(ctx, storage)
		if err != nil {
			return err
		}
		contracts := make(map[string]releaseReference, len(active))
		for id := range active {
			release, err := reference(manager.definitions[id].record)
			if err != nil {
				return err
			}
			contracts[id] = release
		}
		body, err := json.Marshal(contracts)
		if err != nil {
			return err
		}
		var locked sql.NullInt64
		if err := conn.QueryRowContext(ctx, "SELECT GET_LOCK(?,0)", runtimeLock(id)).Scan(&locked); err != nil {
			return err
		}
		if !locked.Valid || locked.Int64 != 1 {
			return errors.New("could not reserve the app runtime lock")
		}
		if _, err := conn.ExecContext(ctx, "INSERT INTO db3_go_app_runtimes (id,app_contracts) VALUES (?,?)", id, body); err != nil {
			return err
		}
		runtime.apps = active
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("admit app runtime %s: %w", id, err)
	}
	if err := runtime.startApps(ctx); err != nil {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		return nil, errors.Join(err, runtime.Close(cleanup))
	}
	admitted = true
	return runtime, nil
}

// ID returns the persisted identity needed for explicit runtime recovery.
func (runtime *Runtime) ID() string { return runtime.id }

// Active reports whether this process admitted the requested feature.
func (runtime *Runtime) Active(id string) bool {
	_, active := runtime.apps[id]
	return active
}

// Service returns the public handle published by an admitted app's start hook.
// Retain an operation permit when using a handle during concurrent shutdown.
func (runtime *Runtime) Service(id string) (any, bool) {
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	service, exists := runtime.services[id]
	return service, exists
}

// Installations returns the admitted releases in dependency order.
func (runtime *Runtime) Installations() []Installation {
	active := make([]Installation, 0, len(runtime.apps))
	for _, id := range runtime.manager.order {
		if app, found := runtime.apps[id]; found {
			active = append(active, copyInstallation(app))
		}
	}
	return active
}

// BrowserClients returns the compiled browser resources of globally admitted features.
// Scoped plugin views require the host's additional scope authorization.
func (runtime *Runtime) BrowserClients() []browser.Published {
	return runtime.browserClients("/assets/app-clients/", false)
}

// ScopedBrowserClients supplies routes from admitted plugins for a host-owned prefix.
// The host authorizes the scope and checks plugin activation before publishing or serving these assets.
func (runtime *Runtime) ScopedBrowserClients(root string) []browser.Published {
	return runtime.browserClients(root, true)
}

// browserClients binds compiled assets to an app path and the chosen route namespace.
func (runtime *Runtime) browserClients(root string, scoped bool) []browser.Published {
	clients := make([]browser.Published, 0)
	for _, id := range runtime.manager.order {
		feature := runtime.manager.definitions[id]
		if runtime.Active(id) && feature.client != nil && (feature.Plugin != nil) == scoped {
			clients = append(clients, feature.client.PublishAt(root, id, feature.Name, feature.Version))
		}
	}
	return clients
}

// Queue prepares a producer with the exact versioned factories admitted for this process.
func (runtime *Runtime) Queue() (*queue.Queue, error) {
	work, err := queue.New(runtime.manager.pool)
	if err != nil {
		return nil, err
	}
	factories := make(map[queue.JobType]queue.RecordedJobFactory)
	for id := range runtime.apps {
		for job, factory := range runtime.manager.definitions[id].recordedJobs {
			if _, exists := factories[job]; exists {
				return nil, fmt.Errorf("duplicate recorded queue job %q version %d", job.Name, job.Version)
			}
			factories[job] = factory
		}
	}
	return work.WithRecordedJobs(factories), nil
}

// Enter admits an operation until the caller invokes the returned idempotent release.
// It holds no connection or lock during that operation's application work.
func (runtime *Runtime) Enter() (func(), error) {
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	if runtime.closing {
		return nil, ErrRuntimeClosing
	}
	runtime.operations++
	return sync.OnceFunc(runtime.leave), nil
}

// leave releases one operation and unblocks shutdown when the final operation exits.
func (runtime *Runtime) leave() {
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	runtime.operations--
	if runtime.closing && runtime.operations == 0 {
		close(runtime.drained)
	}
}

// Handler retains an admission permit for each HTTP handler invocation.
func (runtime *Runtime) Handler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		release, err := runtime.Enter()
		if err != nil {
			http.Error(writer, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
			return
		}
		defer release()
		next.ServeHTTP(writer, request)
	})
}

// Close stops admission, drains work, releases app resources and then removes the process marker.
// An interrupted or unsuccessful cleanup retains the marker and can be retried.
func (runtime *Runtime) Close(ctx context.Context) error {
	runtime.mu.Lock()
	if !runtime.closing {
		runtime.closing = true
		if runtime.operations == 0 {
			close(runtime.drained)
		}
	}
	runtime.mu.Unlock()
	select {
	case <-runtime.drained:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case runtime.closeGate <- struct{}{}:
		defer func() { <-runtime.closeGate }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if runtime.unregistered {
		return nil
	}
	if err := runtime.closeApps(ctx); err != nil {
		return err
	}
	if runtime.conn != nil {
		discard(runtime.conn)
		runtime.conn = nil
	}
	err := migrations.WithLock(ctx, runtime.manager.pool, func(storage migrations.Maintenance) error {
		_, err := storage.SQL().ExecContext(ctx, "DELETE FROM db3_go_app_runtimes WHERE id=?", runtime.id)
		return err
	})
	if err == nil {
		runtime.unregistered = true
	}
	return err
}

// RecoverRuntime removes an uncertain marker after an operator verifies the process stopped.
// MariaDB must also report that the runtime no longer owns its process lock.
func (manager *Manager) RecoverRuntime(ctx context.Context, id string, confirmation RecoveryConfirmation) error {
	if confirmation != AllWorkStopped || !db.ValidID(id) {
		return errors.New("runtime recovery requires a valid ID and explicit stop confirmation")
	}
	return migrations.WithLock(ctx, manager.pool, func(storage migrations.Maintenance) error {
		conn := storage.SQL()
		var owner sql.NullInt64
		if err := conn.QueryRowContext(ctx, "SELECT IS_USED_LOCK(?)", runtimeLock(id)).Scan(&owner); err != nil {
			return err
		}
		if owner.Valid {
			return errors.New("the app runtime still owns its process lock")
		}
		_, err := conn.ExecContext(ctx, "DELETE FROM db3_go_app_runtimes WHERE id=?", id)
		return err
	})
}

// runtimeLock uses a unique persisted ID to distinguish this process on the database server.
func runtimeLock(id string) string { return "db3.go.app.runtime:" + id }

// discard closes the physical connection so its named locks cannot leak back into the pool.
func discard(conn *sql.Conn) {
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	_ = conn.Close()
}
