package apps

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
)

type pluginView struct {
	service *Plugins
	tx      *sql.Tx
}

type scopedPlugin struct {
	id    string
	scope PluginScope
}

// own reads the exact scoped switch, falling back to the declared default for a missing row.
func (view pluginView) own(ctx context.Context, app Installation, scope PluginScope) (bool, error) {
	var active bool
	err := view.tx.QueryRowContext(ctx,
		`SELECT active FROM db3_go_plugin_activations WHERE app_id=? AND scope_type=? AND scope_id=?`,
		app.ID, scope.Type, scope.ID).Scan(&active)
	if errors.Is(err, sql.ErrNoRows) {
		return app.Plugin.DefaultOn, nil
	}
	return active, err
}

// at resolves a scope through at most eight host-owned levels.
func (view pluginView) at(ctx context.Context, scope PluginScope, kind string) (PluginScope, bool, error) {
	for range 8 {
		if scope.Type == kind {
			return scope, true, nil
		}
		resolve := view.service.options.Parents[scope.Type]
		if resolve == nil {
			break
		}
		parent, found, err := resolve(ctx, view.tx, scope.ID)
		if err != nil || !found {
			return PluginScope{}, false, err
		}
		if !parent.valid() {
			return PluginScope{}, false, ErrPluginScope
		}
		scope = parent
	}
	return PluginScope{}, false, nil
}

// active evaluates required switches in the context where each plugin is actually enabled.
func (view pluginView) active(ctx context.Context, id string, scope PluginScope) (bool, error) {
	pending := []scopedPlugin{{id: id, scope: scope}}
	seen := make(map[scopedPlugin]bool)
	for len(pending) > 0 {
		entry := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		app, admitted := view.service.runtime.apps[entry.id]
		if !admitted {
			return false, nil
		}
		if app.Plugin == nil {
			continue
		}
		at, found, err := view.at(ctx, entry.scope, app.Plugin.Scope)
		if err != nil || !found {
			return false, err
		}
		normalized := scopedPlugin{id: entry.id, scope: at}
		if seen[normalized] {
			continue
		}
		seen[normalized] = true
		on, err := view.own(ctx, app, at)
		if err != nil || !on {
			return false, err
		}
		for _, dependency := range requiredPlugins(app.Manifest) {
			pending = append(pending, scopedPlugin{id: dependency, scope: at})
		}
	}
	return true, nil
}

// requireDependencies preflights activation independently of the target plugin's current state.
func (view pluginView) requireDependencies(ctx context.Context, app Installation, scope PluginScope) error {
	for _, dependency := range requiredPlugins(app.Manifest) {
		active, err := view.active(ctx, dependency, scope)
		if err != nil {
			return err
		}
		if !active {
			return fmt.Errorf("%w: activate %q first", ErrPluginDependency, dependency)
		}
	}
	return nil
}

// checkDependants refuses withdrawal whenever an admitted dependant still owns an active switch inside this scope.
func (view pluginView) checkDependants(ctx context.Context, id string, scope PluginScope) error {
	for _, dependant := range view.service.runtime.manager.order {
		app, admitted := view.service.runtime.apps[dependant]
		if !admitted || app.Plugin == nil || !slices.Contains(requiredPlugins(app.Manifest), id) {
			continue
		}
		var inside bool
		var err error
		if app.Plugin.Scope == scope.Type {
			inside, err = view.own(ctx, app, scope)
		} else {
			inside, err = view.hasChildActivation(ctx, app, scope)
		}
		if err != nil {
			return err
		}
		if inside {
			return fmt.Errorf("%w: deactivate %q first", ErrPluginDependency, dependant)
		}
	}
	return nil
}

// hasChildActivation checks explicit descendant rows in bounded pages before resolving ancestry.
func (view pluginView) hasChildActivation(ctx context.Context, app Installation, scope PluginScope) (bool, error) {
	const pageSize = 128
	var after string
	for {
		page, err := view.childActivationIDs(ctx, app, after, pageSize)
		if err != nil {
			return false, err
		}
		for _, id := range page {
			parent, found, err := view.at(ctx, PluginScope{Type: app.Plugin.Scope, ID: id}, scope.Type)
			if err != nil {
				return false, err
			}
			if found && parent == scope {
				return true, nil
			}
		}
		if len(page) < pageSize {
			return false, nil
		}
		after = page[len(page)-1]
	}
}

// childActivationIDs closes the page before an ancestry callback uses the same SQL connection.
func (view pluginView) childActivationIDs(ctx context.Context, app Installation, after string, limit int) ([]string, error) {
	rows, err := view.tx.QueryContext(ctx, `SELECT scope_id FROM db3_go_plugin_activations
		WHERE app_id=? AND scope_type=? AND active=1 AND scope_id>?
		ORDER BY scope_id LIMIT ?`, app.ID, app.Plugin.Scope, after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}
