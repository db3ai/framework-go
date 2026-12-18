package apps

import (
	"context"
	"database/sql"
	"fmt"
	"slices"

	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/scheduler"
)

// Rollback executes the exact latest authored reversal for an offline, disabled app.
// The app requires an explicit install after reversal to enable its handlers again.
func (manager *Manager) Rollback(ctx context.Context, id string, policy migrations.Policy) (reversed migrations.Step, err error) {
	if !policy.AllowContract {
		return migrations.Step{}, migrations.ErrContract
	}
	compiled, found := manager.definitions[id]
	if !found {
		return migrations.Step{}, fmt.Errorf("%w: %s", ErrUnknownApp, id)
	}
	err = migrations.WithLock(ctx, manager.pool, func(storage migrations.Maintenance) error {
		conn := storage.SQL()
		rows, err := readInstallations(ctx, conn)
		if err != nil {
			return err
		}
		current := rows[id]
		if err := verifyQuiescent(ctx, conn); err != nil {
			return err
		}
		if current.Expanding != nil {
			return fmt.Errorf("%w: app %q requires release %s", ErrExpansionPending, id, current.Expanding.Version)
		}
		if err := verifyExactInstallation(compiled.record, current); err != nil {
			return err
		}
		if current.State != Disabled && current.State != Uninstalled && current.State != Failed {
			return fmt.Errorf("disable or uninstall app %q before reversing its schema", id)
		}
		if err := verifyDependants(id, rows, Uninstalled); err != nil {
			return err
		}
		reversed, err = storage.Rollback(ctx, policy, func(tx *sql.Tx) error {
			if err := scheduler.CheckNoAppWork(ctx, tx, current.OwnedJobs); err != nil {
				return fmt.Errorf("app %q: %w", id, err)
			}
			current.State = Failed
			current.Compatible = nil
			return saveInstallation(ctx, tx, current)
		}, compiled.migrations...)
		return err
	})
	return reversed, err
}

// RepairMigration records an inspected outcome for an exact authored migration owned by this app.
// An interrupted online expansion can be repaired by its staged release while admitted runtimes serve.
func (manager *Manager) RepairMigration(ctx context.Context, id, owner, migrationID, checksum string, outcome migrations.RepairOutcome) error {
	compiled, found := manager.definitions[id]
	if !found {
		return fmt.Errorf("%w: %s", ErrUnknownApp, id)
	}
	index := slices.IndexFunc(compiled.migrations, func(set migrations.Set) bool { return set.Owner() == owner })
	if index < 0 {
		return fmt.Errorf("app %q does not own migration scope %q", id, owner)
	}
	return migrations.WithLock(ctx, manager.pool, func(storage migrations.Maintenance) error {
		conn := storage.SQL()
		rows, err := readInstallations(ctx, conn)
		if err != nil {
			return err
		}
		current := rows[id]
		if current.Expanding != nil {
			target, err := reference(compiled.record)
			if err != nil {
				return err
			}
			if target != *current.Expanding {
				return fmt.Errorf("%w: app %q requires release %s", ErrExpansionPending, id, current.Expanding.Version)
			}
			if outcome != migrations.AppliedAfterInspection || slices.ContainsFunc(current.MigrationAssets, func(step migrations.Step) bool {
				return step.Owner == owner && step.ID == migrationID
			}) {
				return fmt.Errorf("%w: expansion repair requires a newly staged forward asset", migrations.ErrHistory)
			}
			if err := verifyRuntimeReleases(ctx, conn, current); err != nil {
				return err
			}
		} else {
			if err := verifyExactInstallation(compiled.record, current); err != nil {
				return err
			}
			if current.State != Failed && current.State != Uninstalled {
				return fmt.Errorf("app %q has no quarantined installation to repair", id)
			}
			if err := verifyQuiescent(ctx, conn); err != nil {
				return err
			}
			if outcome != migrations.AppliedAfterInspection {
				if err := scheduler.CheckNoAppWork(ctx, conn, current.OwnedJobs); err != nil {
					return fmt.Errorf("app %q: %w", id, err)
				}
			}
		}
		return storage.Repair(ctx, compiled.migrations[index], migrationID, checksum, outcome)
	})
}

// verifyExactInstallation binds destructive maintenance to the retained release and immutable assets.
func verifyExactInstallation(compiled, installed record) error {
	if installed.ID == "" {
		return fmt.Errorf("%w: %s has no installation", ErrUnknownApp, compiled.ID)
	}
	if compiled.Version != installed.Version || !sameRelease(compiled, installed) {
		return fmt.Errorf("%w: app %q requires the exact installed release %s", migrations.ErrHistory, installed.ID, installed.Version)
	}
	return nil
}
