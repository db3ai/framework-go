package billing

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
)

type creditAllocation struct {
	GrantID uint64 `json:"grantId"`
	Credits uint32 `json:"credits"`
}

type creditDebt struct {
	id          uint64
	owed        uint32
	allocations []byte
}

// Grant credits a wallet once and uses the grant to settle older debt before increasing its balance.
func (credits *Credits) Grant(ctx context.Context, wallet Wallet, grant CreditGrant) error {
	if !validReference(grant.Key) || !validReference(grant.Source) || grant.Credits == 0 {
		return errors.New("credit grant requires a key, source and positive amount")
	}
	return credits.withWallet(ctx, wallet, true, func(tx *sql.Tx, id uint64, _ int64, _ creditAccountPolicy) error {
		var owner uint64
		err := tx.QueryRowContext(ctx, "SELECT wallet_id FROM db3_credit_grants WHERE receipt=?", grant.Key).Scan(&owner)
		if err == nil {
			if owner != id {
				return ErrCreditKeyScope
			}
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		_, err = insertCreditGrant(ctx, tx, id, grant)
		return err
	})
}

// insertCreditGrant stores the grant and pays older debt inside the caller's wallet transaction.
func insertCreditGrant(ctx context.Context, tx *sql.Tx, wallet uint64, grant CreditGrant) (uint64, error) {
	var expiry any
	if grant.ExpiresAt != nil {
		expiry = grant.ExpiresAt.Unix() * 1000
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO db3_credit_grants(wallet_id,receipt,credits,remaining,source_name,expires_ms)
		VALUES (?,?,?,?,?,?)`, wallet, grant.Key, grant.Credits, grant.Credits, grant.Source, expiry)
	if err != nil {
		return 0, err
	}
	id, err := result.LastInsertId()
	if err != nil {
		return 0, err
	}
	return uint64(id), repayCreditDebt(ctx, tx, wallet, uint64(id), grant.Credits)
}

// repayCreditDebt attaches the new lot to prior spends in persisted creation order.
func repayCreditDebt(ctx context.Context, tx *sql.Tx, wallet, grant uint64, amount uint32) error {
	rows, err := tx.QueryContext(ctx, `SELECT id,owed,allocations FROM db3_credit_spends
		WHERE wallet_id=? AND owed>0 AND refunded_ms IS NULL ORDER BY created_ms,id`, wallet)
	if err != nil {
		return err
	}
	var debts []creditDebt
	var inspected uint64
	for inspected < uint64(amount) && rows.Next() {
		var debt creditDebt
		if err := rows.Scan(&debt.id, &debt.owed, &debt.allocations); err != nil {
			rows.Close()
			return err
		}
		debts = append(debts, debt)
		inspected += uint64(debt.owed)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	left := amount
	for _, debt := range debts {
		paid := min(left, debt.owed)
		left -= paid
		encoded, err := extendAllocations(debt.allocations, []creditAllocation{{GrantID: grant, Credits: paid}})
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "UPDATE db3_credit_spends SET owed=?,allocations=? WHERE id=?", debt.owed-paid, encoded, debt.id); err != nil {
			return err
		}
	}
	if left == amount {
		return nil
	}
	_, err = tx.ExecContext(ctx, "UPDATE db3_credit_grants SET remaining=? WHERE id=?", left, grant)
	return err
}

// allocateCreditGrants consumes the soonest-expiring available lots before permanent ones.
func allocateCreditGrants(ctx context.Context, tx *sql.Tx, wallet uint64, now int64, amount uint32) ([]creditAllocation, uint32, error) {
	rows, err := tx.QueryContext(ctx, `SELECT id,remaining FROM db3_credit_grants
		WHERE wallet_id=? AND remaining>0 AND (expires_ms IS NULL OR expires_ms>?)
		ORDER BY expires_ms IS NULL, expires_ms,id`, wallet, now)
	if err != nil {
		return nil, 0, err
	}
	left := amount
	allocations := make([]creditAllocation, 0)
	for left > 0 && rows.Next() {
		var id uint64
		var remaining uint32
		if err := rows.Scan(&id, &remaining); err != nil {
			rows.Close()
			return nil, 0, err
		}
		take := min(left, remaining)
		allocations = append(allocations, creditAllocation{GrantID: id, Credits: take})
		left -= take
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, 0, err
	}
	for _, allocation := range allocations {
		if _, err := tx.ExecContext(ctx, "UPDATE db3_credit_grants SET remaining=remaining-? WHERE id=?",
			allocation.Credits, allocation.GrantID); err != nil {
			return nil, 0, err
		}
	}
	return allocations, left, nil
}

// extendAllocations archives the exact lot slices that must be restored on a refund.
func extendAllocations(saved []byte, added []creditAllocation) ([]byte, error) {
	if len(saved) == 0 {
		return json.Marshal(added)
	}
	var original []creditAllocation
	if err := json.Unmarshal(saved, &original); err != nil {
		return nil, err
	}
	return json.Marshal(append(original, added...))
}
