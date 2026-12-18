package migrations

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"slices"
)

// Maintenance is a database connection reserved under the migration lock.
// Its methods and connection are valid only during the WithLock callback.
type Maintenance struct{ conn *sql.Conn }

// WithLock serializes release metadata with the same database lock as DDL and schema checks.
func WithLock(ctx context.Context, pool *sql.DB, operation func(Maintenance) error) error {
	return onLockedConnection(ctx, pool, migrationLockWaitSeconds, func(conn *sql.Conn) error {
		return operation(Maintenance{conn: conn})
	})
}

// WithConnectionLock runs a schema operation on a caller-owned connection.
// It releases the migration lock before returning and does not return the
// connection to the pool. This supports a separately named runtime lock.
func WithConnectionLock(ctx context.Context, conn *sql.Conn, operation func(Maintenance) error) error {
	return lockConnection(ctx, conn, migrationLockWaitSeconds, func(conn *sql.Conn) error {
		return operation(Maintenance{conn: conn})
	})
}

// SQL returns the locked connection for metadata and transactional release writes.
func (maintenance Maintenance) SQL() *sql.Conn { return maintenance.conn }

// Preview validates migration fingerprints and applicable live schema on the reserved connection.
func (maintenance Maintenance) Preview(ctx context.Context, sets ...Set) (Plan, error) {
	if err := validateSets(sets); err != nil {
		return Plan{}, err
	}
	plan, _, err := prepare(ctx, maintenance.conn, sets)
	return plan, err
}

// Apply executes reviewed source on the reserved connection.
func (maintenance Maintenance) Apply(ctx context.Context, policy Policy, sets ...Set) ([]Step, error) {
	if err := validateSets(sets); err != nil {
		return nil, err
	}
	return applyLocked(ctx, maintenance.conn, policy, sets)
}

// VerifyApplied matches the exact applied ledger for the owners represented in a recorded release.
// This check does not require those owners' executable migrations in the current binary.
func (maintenance Maintenance) VerifyApplied(ctx context.Context, assets []Step) error {
	scopes := make(map[string][]Step)
	for _, asset := range assets {
		scopes[asset.Owner] = append(scopes[asset.Owner], asset)
	}
	for _, owner := range slices.Sorted(maps.Keys(scopes)) {
		history, err := readHistory(ctx, maintenance.conn, owner)
		if err != nil {
			return err
		}
		expected := scopes[owner]
		if len(history) != len(expected) {
			return fmt.Errorf("%w: app release has a different applied migration count for %s", ErrHistory, owner)
		}
		for index, entry := range history {
			if entry.state != applied || entry.Step != expected[index] {
				return fmt.Errorf("%w: app release differs at migration %s/%s", ErrHistory, owner, entry.ID)
			}
		}
	}
	return nil
}
