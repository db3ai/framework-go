package apps

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/queue"
	"github.com/db3ai/framework-go/scheduler"
)

var (
	// ErrUnknownApp means the requested app has no compiled or applicable retained definition.
	ErrUnknownApp = errors.New("unknown app")
	// ErrRuntimesPresent means an active or unconfirmed process prevents offline maintenance.
	ErrRuntimesPresent = errors.New("app maintenance requires stopped and drained runtimes")
	// ErrNotEnabled means this runtime did not admit the requested app.
	ErrNotEnabled = errors.New("app is not enabled")
)

// List describes both compiled features and retained installations without starting app code.
func (manager *Manager) List(ctx context.Context) (result []Installation, err error) {
	err = migrations.WithLock(ctx, manager.pool, func(storage migrations.Maintenance) error {
		rows, err := readInstallations(ctx, storage.SQL())
		if err != nil {
			return err
		}
		for id, app := range manager.definitions {
			if _, present := rows[id]; !present {
				rows[id] = app.record
			}
		}
		result = make([]Installation, 0, len(rows))
		for _, id := range slices.Sorted(maps.Keys(rows)) {
			result = append(result, copyInstallation(rows[id].Installation))
		}
		return nil
	})
	return result, err
}

// Install applies reviewed migrations and enables the compiled release in offline maintenance.
func (manager *Manager) Install(ctx context.Context, id string, policy migrations.Policy) error {
	return manager.install(ctx, id, policy, false)
}

// InstallInitial registers a legacy opt-in only when no operator decision has been recorded.
// Later release commands can change or upgrade the retained installation explicitly.
func (manager *Manager) InstallInitial(ctx context.Context, id string, policy migrations.Policy) error {
	return manager.install(ctx, id, policy, true)
}

// install preflights all refusal conditions and publishes a validated installation after SQL succeeds.
func (manager *Manager) install(ctx context.Context, id string, policy migrations.Policy, initial bool) error {
	app, exists := manager.definitions[id]
	if !exists {
		return fmt.Errorf("%w: %s", ErrUnknownApp, id)
	}
	return migrations.WithLock(ctx, manager.pool, func(storage migrations.Maintenance) error {
		conn := storage.SQL()
		rows, err := readInstallations(ctx, conn)
		if err != nil {
			return err
		}
		previous, exists := rows[id]
		if initial && exists {
			if previous.State == Failed {
				return fmt.Errorf("app %q requires inspected repair or an explicit install", id)
			}
			return nil
		}
		if err := verifyQuiescent(ctx, conn); err != nil {
			return err
		}
		next := app.record
		next.State = Enabled
		if err := verifyRelease(next, previous); err != nil {
			return err
		}
		next.OwnedJobs = union(previous.OwnedJobs, next.OwnedJobs)
		next.OwnedSchedules = union(previous.OwnedSchedules, next.OwnedSchedules)
		if err := validateReplacement(next, rows); err != nil {
			return err
		}
		plan := migrations.Plan{Matches: true, Compatible: true}
		if len(app.migrations) > 0 {
			plan, err = storage.Preview(ctx, app.migrations...)
			if err != nil {
				return err
			}
		}
		if err := plan.ValidateApply(policy); err != nil {
			return err
		}
		if previous.State != Failed {
			for _, step := range plan.Pending {
				if slices.Contains(previous.MigrationAssets, step) && !slices.Contains(plan.Reversed, step) {
					return fmt.Errorf("app %q: previously installed migration %s/%s is pending", id, step.Owner, step.ID)
				}
			}
		}
		if err := scheduler.CheckAppWork(ctx, conn, next.OwnedJobs, next.Jobs); err != nil {
			return fmt.Errorf("app %q: %w", id, err)
		}
		if len(plan.Pending) > 0 || app.afterInstall != nil {
			// Persist failure before DDL or setup so a partial release cannot admit runtimes.
			staged := next
			staged.State = Failed
			if err := saveInstallation(ctx, conn, staged); err != nil {
				return err
			}
		}
		if len(plan.Pending) > 0 {
			if _, err := storage.Apply(ctx, policy, app.migrations...); err != nil {
				return err
			}
		}
		return finishChange(ctx, conn, next, next.Jobs, app.afterInstall)
	})
}

// Enable restores an installed release after verifying its retained schema and dependencies.
func (manager *Manager) Enable(ctx context.Context, id string) error {
	return manager.change(ctx, id, Enabled)
}

// Disable withdraws an app on the next boot and retains its tables, data and ownership.
func (manager *Manager) Disable(ctx context.Context, id string) error {
	return manager.change(ctx, id, Disabled)
}

// Uninstall removes enablement and retains the app's data and migration ledger.
func (manager *Manager) Uninstall(ctx context.Context, id string) error {
	return manager.change(ctx, id, Uninstalled)
}

// change handles retained lifecycle transitions under a single database lock and full runtime drain.
func (manager *Manager) change(ctx context.Context, id string, target State) error {
	return migrations.WithLock(ctx, manager.pool, func(storage migrations.Maintenance) error {
		conn := storage.SQL()
		rows, err := readInstallations(ctx, conn)
		if err != nil {
			return err
		}
		app, installed := rows[id]
		if !installed {
			return fmt.Errorf("%w: %s has no installation", ErrUnknownApp, id)
		}
		if err := verifyQuiescent(ctx, conn); err != nil {
			return err
		}
		if app.Expanding != nil {
			return fmt.Errorf("%w: app %q requires release %s", ErrExpansionPending, id, app.Expanding.Version)
		}
		if target == Enabled {
			if app.State != Disabled && app.State != Enabled {
				return fmt.Errorf("install app %q before enabling it", id)
			}
			if err := manager.verifyEnabled(ctx, storage, app, rows); err != nil {
				return err
			}
			if err := validateReplacement(app, rows); err != nil {
				return err
			}
			app.State = Enabled
			return saveInstallation(ctx, conn, app)
		}
		if app.State == target {
			return nil
		}
		if target == Disabled && app.State != Enabled {
			return fmt.Errorf("install app %q before disabling it", id)
		}
		if err := verifyDependants(id, rows, target); err != nil {
			return err
		}
		app.State = target
		var hook MaintenanceHook
		if target == Uninstalled {
			hook = manager.definitions[id].beforeUninstall
		}
		return finishChange(ctx, conn, app, nil, hook)
	})
}

// finishChange commits app-owned setup or removal checks with enablement and scheduled-work retirement.
func finishChange(ctx context.Context, conn *sql.Conn, app record, retained []queue.JobType, hook MaintenanceHook) error {
	// Hook writes and receipt retirement must roll back if the app state cannot be saved.
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := scheduler.CheckAppWork(ctx, tx, app.OwnedJobs, retained); err != nil {
		return fmt.Errorf("app %q: %w", app.ID, err)
	}
	if err := scheduler.RetireAppSchedules(ctx, tx, app.OwnedJobs, retained); err != nil {
		return err
	}
	if hook != nil {
		if err := hook(ctx, tx); err != nil {
			return fmt.Errorf("app %q lifecycle hook for %s: %w", app.ID, app.State, err)
		}
	}
	if err := saveInstallation(ctx, tx, app); err != nil {
		return err
	}
	return tx.Commit()
}

// Check validates the installed app set without executing app code or registering a runtime.
func (manager *Manager) Check(ctx context.Context) error {
	return migrations.WithLock(ctx, manager.pool, func(storage migrations.Maintenance) error {
		_, err := manager.active(ctx, storage)
		return err
	})
}

// active captures a validated release snapshot without allowing new apps to appear during admission.
func (manager *Manager) active(ctx context.Context, storage migrations.Maintenance) (map[string]Installation, error) {
	rows, err := readInstallations(ctx, storage.SQL())
	if err != nil {
		return nil, err
	}
	active := make(map[string]Installation)
	for _, id := range slices.Sorted(maps.Keys(rows)) {
		app := rows[id]
		if app.State != Enabled {
			continue
		}
		if err := manager.verifyEnabled(ctx, storage, app, rows); err != nil {
			return nil, err
		}
		release := manager.definitions[id].Installation
		release.State = Enabled
		active[id] = release
	}
	return active, nil
}

// verifyEnabled admits the current release or an explicitly verified compatible binary.
func (manager *Manager) verifyEnabled(ctx context.Context, storage migrations.Maintenance, app record, rows map[string]record) error {
	compiled, found := manager.definitions[app.ID]
	if app.Expanding != nil {
		return fmt.Errorf("%w: app %q requires release %s", ErrExpansionPending, app.ID, app.Expanding.Version)
	}
	if !found {
		return fmt.Errorf("compiled code for app %q is missing", app.ID)
	}
	if app.Version == compiled.Version && !sameRelease(app, compiled.record) {
		return fmt.Errorf("compiled code does not match installed app %q release %s", app.ID, app.Version)
	}
	if err := verifyDependencies(app, rows); err != nil {
		return err
	}
	if app.Version != compiled.Version {
		if err := verifyPreviousRelease(ctx, storage, app, compiled.record); err != nil {
			return err
		}
	}
	if len(compiled.migrations) == 0 {
		return nil
	}
	plan, err := storage.Preview(ctx, compiled.migrations...)
	if err != nil {
		return err
	}
	if !plan.Compatible || app.Version == compiled.Version && !plan.Matches {
		return fmt.Errorf("installed app %q has pending or newer migrations", app.ID)
	}
	return nil
}

// verifyRelease requires immutable declarations within a version and keeps prior migration ownership.
func verifyRelease(next, previous record) error {
	if previous.ID == "" {
		return nil
	}
	before, _ := release(previous.Version)
	after, _ := release(next.Version)
	if slices.Compare(after[:], before[:]) < 0 {
		return fmt.Errorf("refusing to downgrade app %q from %s", next.ID, previous.Version)
	}
	if next.Version == previous.Version && !sameRelease(next, previous) {
		return fmt.Errorf("app %q changed its declared release without a new version", next.ID)
	}
	for _, owner := range previous.MigrationOwners {
		if !slices.Contains(next.MigrationOwners, owner) {
			return fmt.Errorf("app %q removed migration owner %q", next.ID, owner)
		}
	}
	for _, asset := range previous.MigrationAssets {
		if !slices.Contains(next.MigrationAssets, asset) {
			return fmt.Errorf("app %q changed immutable migration %s/%s", next.ID, asset.Owner, asset.ID)
		}
	}
	return nil
}

// sameRelease compares the public compatibility metadata, independent of enablement and prior ownership.
func sameRelease(left, right record) bool {
	return left.Name == right.Name && left.APIVersion == right.APIVersion &&
		samePlugin(left.Plugin, right.Plugin) &&
		maps.Equal(left.Requires, right.Requires) && maps.Equal(left.Optional, right.Optional) &&
		slices.Equal(left.Jobs, right.Jobs) && slices.Equal(left.MigrationOwners, right.MigrationOwners) &&
		slices.Equal(left.MigrationAssets, right.MigrationAssets) && slices.Equal(left.Bindings, right.Bindings)
}

// validateReplacement reserves stable ownership and checks the installed dependants before changing an API generation.
func validateReplacement(app record, rows map[string]record) error {
	if err := verifyDependencies(app, rows); err != nil {
		return err
	}
	reserved := make(map[string]string)
	for _, item := range rows {
		if err := reserveOwnership(reserved, item); err != nil {
			return err
		}
		if item.ID == app.ID || item.State == Uninstalled {
			continue
		}
		if generation := item.Requires[app.ID]; generation > 0 && generation != app.APIVersion {
			return fmt.Errorf("app %q requires %q API generation %d", item.ID, app.ID, generation)
		}
		if generation := item.Optional[app.ID]; generation > 0 && generation != app.APIVersion && item.State == Enabled {
			return fmt.Errorf("app %q expects %q API generation %d when enabled", item.ID, app.ID, generation)
		}
	}
	return reserveOwnership(reserved, app)
}

// verifyDependencies checks required, optional-enabled and implicit parent relationships.
func verifyDependencies(app record, rows map[string]record) error {
	if id := parent(app.ID); id != "" && rows[id].State != Enabled {
		return fmt.Errorf("app %q requires its enabled parent %q", app.ID, id)
	}
	for id, generation := range app.Requires {
		match := rows[id]
		if match.State != Enabled || match.APIVersion != generation {
			return fmt.Errorf("app %q requires enabled %q API generation %d", app.ID, id, generation)
		}
	}
	for id, generation := range app.Optional {
		match := rows[id]
		if match.State == Enabled && match.APIVersion != generation {
			return fmt.Errorf("app %q expects optional %q API generation %d", app.ID, id, generation)
		}
	}
	return nil
}

// verifyDependants protects active dependants on disable and all retained requirements on uninstall.
func verifyDependants(id string, rows map[string]record, target State) error {
	for _, app := range rows {
		if app.ID == id || app.State == Uninstalled || target == Disabled && app.State != Enabled {
			continue
		}
		if app.Requires[id] != 0 || parent(app.ID) == id {
			return fmt.Errorf("app %q depends on %q", app.ID, id)
		}
	}
	return nil
}

// copyInstallation keeps catalogue and runtime metadata immutable to callers.
func copyInstallation(value Installation) Installation {
	value.Requires = maps.Clone(value.Requires)
	value.Optional = maps.Clone(value.Optional)
	value.Plugin = clonePlugin(value.Plugin)
	value.Icon = copyPointer(value.Icon)
	if value.Navigation != nil {
		value.Navigation = (Navigation{Items: value.Navigation}).copy().Items
	}
	value.Jobs = slices.Clone(value.Jobs)
	return value
}
