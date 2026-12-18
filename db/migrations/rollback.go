package migrations

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// Rollback runs the latest applied step's authored down SQL and retains its fingerprint.
// The caller arranges maintenance for affected application processes before reversing a schema.
func Rollback(ctx context.Context, pool *sql.DB, policy Policy, set Set) (reversed Step, err error) {
	if !policy.AllowContract {
		return Step{}, ErrContract
	}
	if err := validateSets([]Set{set}); err != nil {
		return Step{}, err
	}
	err = WithLock(ctx, pool, func(maintenance Maintenance) error {
		var err error
		reversed, err = maintenance.reverse(ctx, nil, []Set{set}, false)
		return err
	})
	return reversed, err
}

// Rollback reverses the last applied asset from the complete installed sets under the existing lock.
// It commits optional app metadata and the exact ledger intent together before running authored SQL.
func (maintenance Maintenance) Rollback(ctx context.Context, policy Policy, stage func(*sql.Tx) error, sets ...Set) (Step, error) {
	if !policy.AllowContract {
		return Step{}, ErrContract
	}
	if len(sets) == 0 {
		return Step{}, ErrNoReversal
	}
	if err := validateSets(sets); err != nil {
		return Step{}, err
	}
	return maintenance.reverse(ctx, stage, sets, true)
}

// reverse commits intent, executes the authored statements and acknowledges the result in order.
func (maintenance Maintenance) reverse(ctx context.Context, stage func(*sql.Tx) error, sets []Set, complete bool) (Step, error) {
	step, err := latestReversal(ctx, maintenance.conn, sets, complete)
	if err != nil {
		return Step{}, err
	}
	tx, err := maintenance.conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return Step{}, err
	}
	defer tx.Rollback()
	if stage != nil {
		if err := stage(tx); err != nil {
			return Step{}, err
		}
	}
	if err := transition(ctx, tx, step.Step, applied, reverting); err != nil {
		return Step{}, err
	}
	if err := tx.Commit(); err != nil {
		return Step{}, fmt.Errorf("%w recording reversal of %s/%s (%s): %w", ErrUncertain, step.Owner, step.ID, step.Checksum, err)
	}
	if err := completeReversal(ctx, maintenance.conn, step); err != nil {
		return Step{}, err
	}
	return step.Step, nil
}

// latestReversal verifies every scope and selects the latest durable applied acknowledgement.
func latestReversal(ctx context.Context, conn *sql.Conn, sets []Set, complete bool) (asset, error) {
	var latest asset
	var changedAt string
	var tied bool
	for _, set := range sets {
		entries, err := readHistory(ctx, conn, set.owner)
		if err != nil {
			return asset{}, err
		}
		_, newer, err := set.plan(entries)
		if err != nil {
			return asset{}, err
		}
		if len(newer) > 0 {
			return asset{}, fmt.Errorf("%w: use the latest migration source to roll back", ErrHistory)
		}
		if complete && len(entries) != len(set.migrations) {
			return asset{}, fmt.Errorf("%w: rollback requires complete installed history for %s", ErrHistory, set.owner)
		}
		for index := len(entries) - 1; index >= 0; index-- {
			entry := entries[index]
			if entry.state != applied {
				continue
			}
			if entry.changedAt > changedAt {
				latest, changedAt, tied = set.migrations[index], entry.changedAt, false
			} else if entry.changedAt == changedAt {
				tied = true
			}
			break
		}
	}
	if tied {
		return asset{}, fmt.Errorf("%w: latest reversal is ambiguous across migration owners", ErrHistory)
	}
	if latest.ID == "" {
		return asset{}, ErrNoReversal
	}
	if err := refuseAdoptedReversal(ctx, conn, latest.Step); err != nil {
		return asset{}, err
	}
	if len(latest.down) == 0 {
		return asset{}, fmt.Errorf("%w for %s/%s", ErrNoReversal, latest.Owner, latest.ID)
	}
	return latest, nil
}

// completeReversal applies the staged SQL and acknowledges the exact recorded intent.
func completeReversal(ctx context.Context, conn *sql.Conn, step asset) error {
	if err := execute(ctx, conn, step.down); err != nil {
		_ = transition(ctx, conn, step.Step, reverting, rollbackFailed)
		return fmt.Errorf("%w reversing %s/%s (%s): %w", ErrUncertain, step.Owner, step.ID, step.Checksum, err)
	}
	if err := transition(ctx, conn, step.Step, reverting, rolledBack); err != nil {
		return fmt.Errorf("%w acknowledging reversal of %s/%s (%s): %w", ErrUncertain, step.Owner, step.ID, step.Checksum, err)
	}
	return nil
}

// RepairOutcome describes the state an operator observed after inspecting the live schema.
type RepairOutcome string

const (
	// AppliedAfterInspection confirms the complete applied schema is present.
	AppliedAfterInspection RepairOutcome = "applied"
	// RolledBackAfterInspection confirms that the complete authored reversal is present.
	RolledBackAfterInspection RepairOutcome = "rolled_back"
	// RestoredAfterInspection confirms the applied schema was restored after an uncertain reversal.
	RestoredAfterInspection RepairOutcome = "restored"
)

// Repair acknowledges one inspected uncertain step by immutable checksum. It executes no migration SQL.
func Repair(ctx context.Context, pool *sql.DB, set Set, id, checksum string, outcome RepairOutcome) error {
	return WithLock(ctx, pool, func(maintenance Maintenance) error {
		return maintenance.repair(ctx, set, id, checksum, outcome, true)
	})
}

// Repair updates only the exact uncertain asset after inspection while holding the existing lock.
// An uncertain reversal requires an explicit restored or rolled-back outcome.
func (maintenance Maintenance) Repair(ctx context.Context, set Set, id, checksum string, outcome RepairOutcome) error {
	return maintenance.repair(ctx, set, id, checksum, outcome, false)
}

// repair validates the inspected result against the operation direction and full immutable history.
func (maintenance Maintenance) repair(ctx context.Context, set Set, id, checksum string, outcome RepairOutcome, acceptAppliedForRestoration bool) error {
	if err := validateSets([]Set{set}); err != nil {
		return err
	}
	var next state
	switch outcome {
	case AppliedAfterInspection, RestoredAfterInspection:
		next = applied
	case RolledBackAfterInspection:
		next = rolledBack
	default:
		return errors.New("repair requires an explicit inspected outcome")
	}
	entries, err := readHistory(ctx, maintenance.conn, set.owner)
	if err != nil {
		return err
	}
	for index, entry := range entries {
		if entry.ID != id {
			continue
		}
		if entry.Checksum != checksum {
			return fmt.Errorf("%w: repair requires the recorded checksum", ErrHistory)
		}
		forward := entry.state == pending || entry.state == failed
		reverse := entry.state == reverting || entry.state == rollbackFailed
		if !(forward && outcome == AppliedAfterInspection ||
			reverse && (outcome != AppliedAfterInspection || acceptAppliedForRestoration)) {
			return fmt.Errorf("%w: the recorded state cannot be repaired to %s", ErrHistory, outcome)
		}
		entries[index].state = next
		_, newer, err := set.plan(entries)
		if err != nil {
			return err
		}
		if len(newer) > 0 {
			return fmt.Errorf("%w: use the latest migration source to repair history", ErrHistory)
		}
		return transition(ctx, maintenance.conn, entry.Step, entry.state, next)
	}
	return fmt.Errorf("%w: no uncertain migration %s/%s", ErrHistory, set.owner, id)
}
