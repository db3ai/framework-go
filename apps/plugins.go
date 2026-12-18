package apps

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"unicode/utf8"

	"github.com/db3ai/framework-go/db/migrations"
)

var (
	// ErrPluginUnavailable means the compiled plugin is absent from this runtime.
	ErrPluginUnavailable = errors.New("plugin unavailable")
	// ErrPluginScope means a scope or actor identity is invalid for the operation.
	ErrPluginScope = errors.New("invalid plugin scope or actor")
	// ErrPluginDependency means a required plugin is off or a dependant still uses this plugin.
	ErrPluginDependency = errors.New("plugin dependency prevents the change")
)

var scopeType = regexp.MustCompile(`^[a-z][a-z0-9_]{0,23}$`)

// PluginSpec describes the scope and default for a compiled feature's switch.
type PluginSpec struct {
	Scope     string `json:"scope"`
	DefaultOn bool   `json:"defaultOn,omitempty"`
}

// PluginScope identifies one host-defined organization, app or other resource.
type PluginScope struct {
	Type string `json:"type"`
	ID   string `json:"id"`
}

// PluginState describes effective availability at the plugin's own scope.
type PluginState struct {
	AppID  string      `json:"appId"`
	Scope  PluginScope `json:"scope"`
	Active bool        `json:"active"`
}

// PluginChange identifies one pending transition and the host-authorized actor.
type PluginChange struct {
	PluginState
	ActorID string `json:"actorId"`
}

// PluginParent resolves the next enclosing scope using the caller's transaction.
type PluginParent func(context.Context, *sql.Tx, string) (PluginScope, bool, error)

// PluginHook participates in one serialized transition. Use the supplied transaction for app writes.
// External effects must tolerate retry after a failed transaction.
type PluginHook func(context.Context, *sql.Tx, PluginChange) error

// PluginHooks run an app preflight, activation effect or withdrawal effect.
type PluginHooks struct {
	Activating  PluginHook
	Activated   PluginHook
	Deactivated PluginHook
}

// PluginOptions binds host-owned ancestry, activation checks and change effects.
type PluginOptions struct {
	Parents map[string]PluginParent
	Checks  []PluginHook
	Changed PluginHook
}

// Plugins manages scoped availability over the catalogue admitted to this process.
// The host independently authenticates actors and authorizes access to each scope.
type Plugins struct {
	runtime *Runtime
	options PluginOptions
}

// NewPlugins binds app-owned policies without reading or changing the database.
func NewPlugins(runtime *Runtime, options PluginOptions) (*Plugins, error) {
	if runtime == nil {
		return nil, errors.New("plugins require an admitted runtime")
	}
	for name, parent := range options.Parents {
		if !scopeType.MatchString(name) || parent == nil {
			return nil, fmt.Errorf("%w for parent type %q", ErrPluginScope, name)
		}
	}
	options.Parents = maps.Clone(options.Parents)
	options.Checks = slices.Clone(options.Checks)
	return &Plugins{runtime: runtime, options: options}, nil
}

// IsActive checks the admitted feature, its own switch and required plugin switches.
func (service *Plugins) IsActive(ctx context.Context, id string, scope PluginScope) (active bool, err error) {
	if !scope.valid() {
		return false, ErrPluginScope
	}
	err = service.read(ctx, func(view pluginView) error {
		var err error
		active, err = view.active(ctx, id, scope)
		return err
	})
	return active, err
}

// Allows applies the admitted plugin's scope switch to a route's captured parameters.
// The caller authorizes those parameters against the authenticated actor first.
func (service *Plugins) Allows(ctx context.Context, id string, params map[string]string) (bool, error) {
	app, admitted := service.runtime.apps[id]
	if !admitted {
		return false, nil
	}
	if app.Plugin == nil {
		release, err := service.runtime.Enter()
		if err != nil {
			return false, err
		}
		release()
		return true, nil
	}
	scope := PluginScope{Type: app.Plugin.Scope, ID: params[app.Plugin.Scope]}
	if !scope.valid() {
		return false, nil
	}
	return service.IsActive(ctx, id, scope)
}

// List returns the admitted plugins that reach a scope, in dependency order.
func (service *Plugins) List(ctx context.Context, scope PluginScope) (states []PluginState, err error) {
	if !scope.valid() {
		return nil, ErrPluginScope
	}
	states = make([]PluginState, 0)
	err = service.read(ctx, func(view pluginView) error {
		for _, id := range service.runtime.manager.order {
			app, admitted := service.runtime.apps[id]
			if !admitted || app.Plugin == nil {
				continue
			}
			at, found, err := view.at(ctx, scope, app.Plugin.Scope)
			if err != nil {
				return err
			}
			if !found {
				continue
			}
			active, err := view.active(ctx, id, at)
			if err != nil {
				return err
			}
			states = append(states, PluginState{AppID: id, Scope: at, Active: active})
		}
		return nil
	})
	return states, err
}

// SetActive switches an admitted plugin at its own scope using a verified actor ID.
// Repeated requests for a committed state skip preflight and change callbacks.
func (service *Plugins) SetActive(ctx context.Context, id string, scope PluginScope, actor string, active bool) (PluginState, error) {
	release, err := service.runtime.Enter()
	if err != nil {
		return PluginState{}, err
	}
	defer release()
	app, admitted := service.runtime.apps[id]
	if !admitted || app.Plugin == nil {
		return PluginState{}, ErrPluginUnavailable
	}
	if !scope.valid() || scope.Type != app.Plugin.Scope || !validScopeID(actor) {
		return PluginState{}, ErrPluginScope
	}
	change := PluginChange{PluginState: PluginState{AppID: id, Scope: scope, Active: active}, ActorID: actor}
	hooks := service.runtime.manager.definitions[id].pluginHooks
	err = migrations.WithLock(ctx, service.runtime.manager.pool, func(storage migrations.Maintenance) error {
		// Checks, app effects and the switch must observe one transition across processes.
		tx, err := storage.SQL().BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			return err
		}
		defer tx.Rollback()
		view := pluginView{service: service, tx: tx}
		current, err := view.own(ctx, app, scope)
		if err != nil {
			return err
		}
		if active {
			if err := view.requireDependencies(ctx, app, scope); err != nil {
				return err
			}
		}
		if current == active {
			return nil
		}
		if active {
			for _, check := range service.options.Checks {
				if err := runPluginHook(ctx, tx, change, check); err != nil {
					return err
				}
			}
			if err := runPluginHook(ctx, tx, change, hooks.Activating); err != nil {
				return err
			}
		} else if err := view.checkDependants(ctx, id, scope); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO db3_go_plugin_activations
			(app_id,scope_type,scope_id,active,changed_by,changed_at) VALUES (?,?,?,?,?,UTC_TIMESTAMP(6))
			ON DUPLICATE KEY UPDATE active=VALUES(active),changed_by=VALUES(changed_by),changed_at=VALUES(changed_at)`,
			id, scope.Type, scope.ID, active, actor); err != nil {
			return err
		}
		hook := hooks.Deactivated
		if active {
			hook = hooks.Activated
		}
		if err := runPluginHook(ctx, tx, change, hook); err != nil {
			return err
		}
		if err := runPluginHook(ctx, tx, change, service.options.Changed); err != nil {
			return err
		}
		return tx.Commit()
	})
	if err != nil {
		return PluginState{}, err
	}
	return change.PluginState, nil
}

// read holds runtime admission and one repeatable-read snapshot for availability queries.
func (service *Plugins) read(ctx context.Context, query func(pluginView) error) error {
	release, err := service.runtime.Enter()
	if err != nil {
		return err
	}
	defer release()
	tx, err := service.runtime.manager.pool.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := query(pluginView{service: service, tx: tx}); err != nil {
		return err
	}
	return tx.Commit()
}

// runPluginHook invokes an optional app or host hook in the pending transaction.
func runPluginHook(ctx context.Context, tx *sql.Tx, change PluginChange, hook PluginHook) error {
	if hook == nil {
		return nil
	}
	return hook(ctx, tx, change)
}

// valid verifies a scope without interpreting its app-owned identity.
func (scope PluginScope) valid() bool {
	return scopeType.MatchString(scope.Type) && validScopeID(scope.ID)
}

// validScopeID bounds an opaque UTF-8 identifier to its exact persisted size.
func validScopeID(id string) bool { return id != "" && len(id) <= 120 && utf8.ValidString(id) }

// clonePlugin detaches public metadata from the compiled catalogue.
func clonePlugin(plugin *PluginSpec) *PluginSpec {
	if plugin == nil {
		return nil
	}
	clone := *plugin
	return &clone
}

// samePlugin matches scoped declarations for one installed or online compatible release.
func samePlugin(left, right *PluginSpec) bool {
	if left == nil || right == nil {
		return left == right
	}
	return *left == *right
}

// requiredPlugins finds explicit requirements and the implicit parent app.
func requiredPlugins(app Manifest) []string {
	ids := slices.Sorted(maps.Keys(app.Requires))
	if parent := parent(app.ID); parent != "" && app.Requires[parent] == 0 {
		ids = append(ids, parent)
	}
	return ids
}

// validatePluginDependencies ensures a default-on dependant can be discovered during withdrawal.
func validatePluginDependencies(definitions map[string]definition) error {
	for id, app := range definitions {
		if app.Plugin == nil || !app.Plugin.DefaultOn {
			continue
		}
		for _, required := range requiredPlugins(app.Manifest) {
			if dependency := definitions[required].Plugin; dependency != nil && dependency.Scope != app.Plugin.Scope {
				return fmt.Errorf("default-on plugin %q requires %q at another scope", id, required)
			}
		}
	}
	return nil
}
