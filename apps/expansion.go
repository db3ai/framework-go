package apps

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/queue"
	"github.com/db3ai/framework-go/scheduler"
)

// ErrExpansionPending means an interrupted expansion needs its exact source and inspected recovery.
var ErrExpansionPending = errors.New("unfinished app expansion")

type releaseReference struct {
	Version     string `json:"version"`
	Fingerprint string `json:"fingerprint"`
}

// Expand applies a reviewed compatible app release while existing runtimes may serve.
// It verifies the durable work contract and seals the earlier release for binary rollback.
func (manager *Manager) Expand(ctx context.Context, id string) error {
	compiled, found := manager.definitions[id]
	if !found {
		return fmt.Errorf("%w: %s", ErrUnknownApp, id)
	}
	return migrations.WithLock(ctx, manager.pool, func(storage migrations.Maintenance) error {
		conn := storage.SQL()
		if err := requireNoHandoff(ctx, conn); err != nil {
			return err
		}
		rows, err := readInstallations(ctx, conn)
		if err != nil {
			return err
		}
		current := rows[id]
		if current.State != Enabled {
			return fmt.Errorf("app %q must be enabled before expansion", id)
		}
		next := compiled.record
		target, err := reference(next)
		if err != nil {
			return err
		}
		if current.Expanding != nil && *current.Expanding != target {
			return fmt.Errorf("%w: app %q requires release %s", ErrExpansionPending, id, current.Expanding.Version)
		}
		if err := verifyRelease(next, current); err != nil {
			return err
		}
		if next.Version == current.Version {
			return manager.verifyEnabled(ctx, storage, current, rows)
		}
		if compiled.afterInstall != nil {
			return fmt.Errorf("app %q has an install hook and requires offline installation", id)
		}
		if !sameOnlineContract(next, current) {
			return fmt.Errorf("app %q changes its API, dependencies, jobs or schedules; use offline installation", id)
		}
		next.State = Enabled
		next.OwnedJobs = union(current.OwnedJobs, next.OwnedJobs)
		next.OwnedSchedules = union(current.OwnedSchedules, next.OwnedSchedules)
		if err := validateReplacement(next, rows); err != nil {
			return err
		}
		if current.Expanding == nil {
			if err := storage.VerifyApplied(ctx, current.MigrationAssets); err != nil {
				return err
			}
		}
		if err := verifyRuntimeReleases(ctx, conn, current); err != nil {
			return err
		}
		if err := scheduler.CheckExpansionWork(ctx, conn, next.OwnedJobs, next.Jobs, next.Bindings); err != nil {
			return fmt.Errorf("app %q: %w", id, err)
		}
		if err := expandSchema(ctx, storage, &current, target, compiled.migrations); err != nil {
			return err
		}
		previous, err := reference(current)
		if err != nil {
			return err
		}
		// One row publishes the new installed release and previous admission together.
		next.Compatible = append(slices.Clone(current.Compatible), previous)
		return saveInstallation(ctx, conn, next)
	})
}

// expandSchema admits only additive forward work and seals its intent before nontransactional DDL.
func expandSchema(ctx context.Context, storage migrations.Maintenance, current *record, target releaseReference, sets []migrations.Set) error {
	if len(sets) == 0 {
		return nil
	}
	plan, err := storage.Preview(ctx, sets...)
	if err != nil {
		return err
	}
	if err := plan.ValidateApply(migrations.Policy{}); err != nil {
		return err
	}
	for _, step := range plan.Pending {
		if slices.Contains(current.MigrationAssets, step) {
			return fmt.Errorf("%w: previously installed migration %s/%s is pending", migrations.ErrHistory, step.Owner, step.ID)
		}
	}
	if len(plan.Pending) == 0 {
		return nil
	}
	if current.Expanding == nil {
		// Keep the serving release's identity. New admission waits for the exact
		// target to finish or for explicitly inspected offline repair.
		current.Expanding = &target
		if err := saveInstallation(ctx, storage.SQL(), *current); err != nil {
			return err
		}
	}
	if _, err := storage.Apply(ctx, migrations.Policy{}, sets...); err != nil {
		return err
	}
	verified, err := storage.Preview(ctx, sets...)
	if err != nil {
		return err
	}
	if !verified.Matches {
		return fmt.Errorf("%w: expansion did not verify the complete app schema", migrations.ErrSchema)
	}
	return nil
}

// reference seals the release's declared API, durable work, and immutable SQL assets.
func reference(app record) (releaseReference, error) {
	exact := struct {
		Manifest  Manifest             `json:"manifest"`
		Migration []migrations.Step    `json:"migration"`
		Jobs      []queue.JobType      `json:"jobs,omitempty"`
		Schedules []scheduler.Contract `json:"schedules,omitempty"`
	}{app.Manifest, app.MigrationAssets, app.Jobs, app.Bindings}
	body, err := json.Marshal(exact)
	if err != nil {
		return releaseReference{}, err
	}
	return releaseReference{
		Version: app.Version, Fingerprint: fmt.Sprintf("%x", sha256.Sum256(body)),
	}, nil
}

// sameOnlineContract checks the behaviors that must agree across concurrent consumers.
func sameOnlineContract(left, right record) bool {
	return left.APIVersion == right.APIVersion && maps.Equal(left.Requires, right.Requires) &&
		samePlugin(left.Plugin, right.Plugin) &&
		maps.Equal(left.Optional, right.Optional) && slices.Equal(left.Jobs, right.Jobs) &&
		slices.Equal(left.Bindings, right.Bindings)
}

// verifyRuntimeReleases requires every retained runtime to report a known compatible release.
func verifyRuntimeReleases(ctx context.Context, conn *sql.Conn, app record) error {
	current, err := reference(app)
	if err != nil {
		return err
	}
	rows, err := conn.QueryContext(ctx, "SELECT id,app_contracts FROM db3_go_app_runtimes")
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var payload sql.NullString
		if err := rows.Scan(&id, &payload); err != nil {
			return err
		}
		var admitted map[string]releaseReference
		if !payload.Valid || json.Unmarshal([]byte(payload.String), &admitted) != nil {
			return fmt.Errorf("%w: runtime %s has no verified release declarations", ErrRuntimesPresent, id)
		}
		release := admitted[app.ID]
		if release != current && !slices.Contains(app.Compatible, release) {
			return fmt.Errorf("%w: runtime %s has an incompatible release of %q", ErrRuntimesPresent, id, app.ID)
		}
	}
	return rows.Err()
}

// verifyPreviousRelease verifies rollback admission against the current ledger and sealed source.
func verifyPreviousRelease(ctx context.Context, storage migrations.Maintenance, installed, compiled record) error {
	previous, err := reference(compiled)
	if err != nil {
		return err
	}
	if !slices.Contains(installed.Compatible, previous) || !sameOnlineContract(installed, compiled) {
		return fmt.Errorf("app %q release %s has no compatible admission at %s", installed.ID, compiled.Version, installed.Version)
	}
	return storage.VerifyApplied(ctx, installed.MigrationAssets)
}
