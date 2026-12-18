package migrations

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"time"
)

const migrationLockWaitSeconds = 5

var (
	// ErrBusy means another connection held the database's migration lock.
	ErrBusy = errors.New("the database is busy with migrations")
	// ErrHistory means the supplied immutable sources disagree with the recorded history.
	ErrHistory = errors.New("incompatible migration history")
	// ErrPending means runtime admission requires additional migrations.
	ErrPending = errors.New("schema migrations are pending")
	// ErrUncertain means an interrupted operation requires inspected repair.
	ErrUncertain = errors.New("migration outcome requires inspection")
	// ErrContract means the operation requires an explicit compatibility-breaking grant.
	ErrContract = errors.New("migration requires explicit contract permission")
	// ErrRetirementOrder means an existing database still needs its retirement release.
	ErrRetirementOrder = errors.New("apply the schema retirement in an earlier release before dropping its storage")
	// ErrSchema means the live schema is missing declared runtime requirements.
	ErrSchema = errors.New("database schema is incompatible")
	// ErrNoReversal means the latest installed migration has no authored down SQL.
	ErrNoReversal = errors.New("no authored reversal is available")
)

// Policy gives the migration run explicit permission to change old-release compatibility.
type Policy struct {
	AllowContract bool
}

// Plan reports the reviewed forward work and any newer compatible history.
type Plan struct {
	Pending    []Step `json:"pending"`
	Newer      []Step `json:"newer"`
	Matches    bool   `json:"matches"`
	Compatible bool   `json:"compatible"`
	// Reversed identifies pending assets whose immutable recorded reversals can be reapplied.
	Reversed []Step `json:"-"`
}

type forwardStep struct {
	asset
	previous state
}

type preparedSet struct {
	set     Set
	pending []forwardStep
}

// Preview inspects the history and applicable schema without installing ledger tables or running DDL.
func Preview(ctx context.Context, pool *sql.DB, sets ...Set) (Plan, error) {
	return preview(ctx, pool, migrationLockWaitSeconds, sets)
}

// preview holds the database's schema reservation for the complete read-only check.
func preview(ctx context.Context, pool *sql.DB, waitSeconds float64, sets []Set) (plan Plan, err error) {
	if err := validateSets(sets); err != nil {
		return Plan{}, err
	}
	err = onLockedConnection(ctx, pool, waitSeconds, func(conn *sql.Conn) error {
		var err error
		plan, _, err = prepare(ctx, conn, sets)
		return err
	})
	return plan, err
}

// Check admits a runtime when its required schema and immutable migration history are compatible.
// The caller's deadline bounds the wait when another role is checking the same schema.
func Check(ctx context.Context, pool *sql.DB, sets ...Set) error {
	waitSeconds := float64(migrationLockWaitSeconds)
	if deadline, ok := ctx.Deadline(); ok {
		waitSeconds = max(0, time.Until(deadline).Seconds())
	}
	plan, err := preview(ctx, pool, waitSeconds, sets)
	if err != nil {
		return err
	}
	if len(plan.Pending) > 0 {
		step := plan.Pending[0]
		return fmt.Errorf("%w starting at %s/%s", ErrPending, step.Owner, step.ID)
	}
	return nil
}

// Apply preflights all owners under one lock and executes their reviewed migrations in dependency order.
func Apply(ctx context.Context, pool *sql.DB, policy Policy, sets ...Set) (completed []Step, err error) {
	if err := validateSets(sets); err != nil {
		return nil, err
	}
	err = onLockedConnection(ctx, pool, migrationLockWaitSeconds, func(conn *sql.Conn) error {
		var err error
		completed, err = applyLocked(ctx, conn, policy, sets)
		return err
	})
	return completed, err
}

// ValidateApply rejects downgrades and unapproved contract phases before any schema changes.
func (plan Plan) ValidateApply(policy Policy) error {
	if len(plan.Newer) > 0 {
		return fmt.Errorf("%w: use the latest migration source to apply changes", ErrHistory)
	}
	for _, step := range plan.Pending {
		if step.Phase == Contract && !policy.AllowContract {
			return fmt.Errorf("%w for %s/%s", ErrContract, step.Owner, step.ID)
		}
	}
	return nil
}

// applyLocked executes a fully preflighted batch while the caller owns the schema lock.
func applyLocked(ctx context.Context, conn *sql.Conn, policy Policy, sets []Set) (completed []Step, err error) {
	plan, prepared, err := prepare(ctx, conn, sets)
	if err != nil {
		return nil, err
	}
	if err := plan.ValidateApply(policy); err != nil || len(plan.Pending) == 0 {
		return nil, err
	}
	if _, err := conn.ExecContext(ctx, createLedger); err != nil {
		return nil, err
	}
	for _, group := range prepared {
		for index, next := range group.pending {
			if err := applyStep(ctx, conn, group.set, next, index == len(group.pending)-1); err != nil {
				return completed, err
			}
			completed = append(completed, next.Step)
		}
	}
	return completed, nil
}

// applyStep persists its intent before authored SQL and acknowledges only verified completion.
func applyStep(ctx context.Context, conn *sql.Conn, set Set, next forwardStep, last bool) error {
	if err := beginForward(ctx, conn, next.Step, next.previous); err != nil {
		return err
	}
	err := execute(ctx, conn, next.up)
	if err == nil && last {
		err = set.verifySchema(ctx, conn, false)
	}
	if err != nil {
		// A lost connection may leave pending instead of failed. Both states require inspection.
		_ = transition(ctx, conn, next.Step, pending, failed)
		return fmt.Errorf("%w for %s/%s (%s): %w", ErrUncertain, next.Owner, next.ID, next.Checksum, err)
	}
	if err := transition(ctx, conn, next.Step, pending, applied); err != nil {
		return fmt.Errorf("%w acknowledging %s/%s (%s): %w", ErrUncertain, next.Owner, next.ID, next.Checksum, err)
	}
	return nil
}

// validateSets prevents duplicate ownership and incomplete public declarations.
func validateSets(sets []Set) error {
	if len(sets) == 0 {
		return errors.New("at least one migration set is required")
	}
	seen := make(map[string]bool, len(sets))
	for _, set := range sets {
		if set.owner == "" || seen[set.owner] {
			return fmt.Errorf("missing or duplicate migration owner %q", set.owner)
		}
		seen[set.owner] = true
	}
	return nil
}

// prepare inspects every owner before returning any executable work.
func prepare(ctx context.Context, conn *sql.Conn, sets []Set) (Plan, []preparedSet, error) {
	plan := Plan{Pending: []Step{}, Newer: []Step{}}
	var prepared []preparedSet
	for _, set := range sets {
		entries, err := readHistory(ctx, conn, set.owner)
		if err != nil {
			return Plan{}, nil, err
		}
		steps, newer, err := set.plan(entries)
		if err != nil {
			return Plan{}, nil, err
		}
		if len(steps) == 0 {
			hasExpansion := false
			for _, entry := range entries[len(set.migrations):] {
				if entry.state == applied && entry.Phase == Expand {
					hasExpansion = true
					break
				}
			}
			if err := set.verifySchema(ctx, conn, hasExpansion); err != nil {
				return Plan{}, nil, err
			}
		}
		for _, next := range steps {
			plan.Pending = append(plan.Pending, next.Step)
			if next.previous == rolledBack {
				plan.Reversed = append(plan.Reversed, next.Step)
			}
		}
		plan.Newer = append(plan.Newer, newer...)
		prepared = append(prepared, preparedSet{set: set, pending: steps})
	}
	plan.Compatible = len(plan.Pending) == 0
	plan.Matches = plan.Compatible && len(plan.Newer) == 0
	return plan, prepared, nil
}

// plan verifies an applied prefix, optional reversed suffix and compatible unknown expansions.
func (set Set) plan(entries []historyEntry) ([]forwardStep, []Step, error) {
	var steps []forwardStep
	var newer []Step
	if len(set.migrations) == 0 && len(entries) != 0 {
		return nil, nil, fmt.Errorf("%w: no committed migrations for %s", ErrHistory, set.owner)
	}
	newerReversed := false
	for index, entry := range entries {
		if index >= len(set.migrations) {
			last := set.migrations[len(set.migrations)-1]
			checksum, err := hex.DecodeString(entry.Checksum)
			compatibleExpansion := entry.state == applied && entry.Phase == Expand && !newerReversed && len(steps) == 0
			if !migrationID.MatchString(entry.ID) || err != nil || len(checksum) != 32 ||
				entry.ID <= last.ID || (entry.Phase != Expand && entry.Phase != Contract) ||
				(entry.state != rolledBack && !compatibleExpansion) {
				return nil, nil, fmt.Errorf("%w at unknown step %s/%s", ErrHistory, entry.Owner, entry.ID)
			}
			if entry.state == rolledBack {
				newerReversed = true
			}
			newer = append(newer, entry.Step)
			continue
		}
		step := set.migrations[index]
		if step.Step != entry.Step {
			return nil, nil, fmt.Errorf("%w at %s/%s", ErrHistory, entry.Owner, entry.ID)
		}
		switch entry.state {
		case applied:
			if len(steps) > 0 {
				return nil, nil, fmt.Errorf("%w: applied step follows a rollback at %s/%s", ErrHistory, entry.Owner, entry.ID)
			}
		case rolledBack:
			if len(step.down) == 0 {
				return nil, nil, fmt.Errorf("%w: no authored reversal for %s/%s", ErrHistory, entry.Owner, entry.ID)
			}
			steps = append(steps, forwardStep{asset: step, previous: rolledBack})
		default:
			return nil, nil, fmt.Errorf("%w for %s/%s (%s, %s)", ErrUncertain, entry.Owner, entry.ID, entry.state, entry.Checksum)
		}
	}
	for index := len(entries); index < len(set.migrations); index++ {
		steps = append(steps, forwardStep{asset: set.migrations[index]})
	}
	if err := checkRetirementOrder(entries, steps); err != nil {
		return nil, nil, err
	}
	return steps, newer, nil
}
