package billing

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

type savedCreditSpend struct {
	id          uint64
	wallet      uint64
	credits     uint32
	owed        uint32
	allocations []byte
	refunded    sql.NullInt64
}

type debitMode uint8

const (
	onceDebit debitMode = iota
	admissionDebit
	cumulativeDebit
)

// Spend records a keyed debit. Set Overdraw when the work has already happened.
func (credits *Credits) Spend(ctx context.Context, wallet Wallet, input CreditSpend) (CreditBalance, error) {
	result, err := credits.spend(ctx, wallet, input, onceDebit)
	return result.Balance, err
}

// SpendForAdmission checks standing and charges a new operation in one transaction.
// A matching prior receipt is already approved, so replay keeps its original debit.
func (credits *Credits) SpendForAdmission(ctx context.Context, wallet Wallet, input CreditSpend) (CreditBalance, error) {
	result, err := credits.spend(ctx, wallet, input, admissionDebit)
	return result.Balance, err
}

// Settle raises a receipt to its measured total, releasing the matching hold and charging only the increase.
func (credits *Credits) Settle(ctx context.Context, wallet Wallet, key, source string, total uint32) (CreditSettlement, error) {
	return credits.spend(ctx, wallet, CreditSpend{Key: key, Source: source, Credits: total, Overdraw: true}, cumulativeDebit)
}

// spend keeps hold release, lot allocation and saved debit in the same wallet transaction.
func (credits *Credits) spend(ctx context.Context, wallet Wallet, input CreditSpend, mode debitMode) (result CreditSettlement, err error) {
	if mode != cumulativeDebit && input.Credits == 0 {
		return result, errors.New("credit spend requires a positive amount")
	}
	if !validReference(input.Key) || !validReference(input.Source) {
		return result, errors.New("credit spend requires a key and source")
	}
	var refused bool
	err = credits.withWallet(ctx, wallet, true, func(tx *sql.Tx, id uint64, now int64, account creditAccountPolicy) error {
		if _, err := findCreditHold(ctx, tx, id, input.Key, now); err != nil {
			return err
		}
		saved, err := readCreditSpend(ctx, tx, input.Key)
		if err != nil {
			return err
		}
		if saved.id != 0 && saved.wallet != id {
			return ErrCreditKeyScope
		}
		if mode == admissionDebit && saved.id == 0 && credits.accountSuspended(account, time.UnixMilli(now)) {
			refused = true
			result.Balance, err = creditBalance(ctx, tx, id, now)
			return err
		}
		if _, err := tx.ExecContext(ctx, "DELETE FROM db3_credit_holds WHERE wallet_id=? AND receipt=?", id, input.Key); err != nil {
			return err
		}
		result.Balance, err = creditBalance(ctx, tx, id, now)
		if err != nil {
			return err
		}
		if saved.refunded.Valid || saved.id != 0 && mode != cumulativeDebit || input.Credits <= saved.credits {
			return nil
		}
		due := input.Credits - saved.credits
		if (mode == admissionDebit || !input.Overdraw) && !account.complimentary && result.Balance.Available < int64(due) {
			refused = true
			return nil
		}
		slices, owed, err := allocateCreditGrants(ctx, tx, id, now, due)
		if err != nil {
			return err
		}
		allocations, err := extendAllocations(saved.allocations, slices)
		if err != nil {
			return err
		}
		if saved.id == 0 {
			_, err = tx.ExecContext(ctx, `INSERT INTO db3_credit_spends(wallet_id,receipt,credits,owed,source_name,allocations,created_ms)
				VALUES (?,?,?,?,?,?,?)`, id, input.Key, due, owed, input.Source, allocations, now)
		} else {
			_, err = tx.ExecContext(ctx, "UPDATE db3_credit_spends SET credits=?,owed=?,allocations=? WHERE id=?",
				input.Credits, saved.owed+owed, allocations, saved.id)
		}
		if err != nil {
			return err
		}
		result.Balance, err = creditBalance(ctx, tx, id, now)
		result.Spent = due
		return err
	})
	if err == nil {
		var toppedUp bool
		if mode != cumulativeDebit {
			toppedUp = credits.topUpIfLow(ctx, wallet, "spend:"+input.Key, result.Balance.Available)
		} else if result.Spent > 0 {
			toppedUp = credits.topUpIfLow(ctx, wallet, fmt.Sprintf("settle:%d:%s", input.Credits, input.Key), result.Balance.Available)
		}
		if refused {
			if toppedUp {
				return result, ErrCreditTopUpStarted
			}
			return result, ErrCreditsExhausted
		}
	}
	return result, err
}

// Refund restores the original grant allocations once, leaving any expired lots expired.
func (credits *Credits) Refund(ctx context.Context, key string) error {
	if !validReference(key) {
		return errors.New("credit refund requires a key")
	}
	var wallet uint64
	err := credits.pool.QueryRowContext(ctx, "SELECT wallet_id FROM db3_credit_spends WHERE receipt=?", key).Scan(&wallet)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	// Restore allocations and mark the receipt in one commit so two refunds cannot restore a grant twice.
	tx, err := credits.pool.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = tx.QueryRowContext(ctx, "SELECT id FROM db3_credit_wallets WHERE id=? FOR UPDATE", wallet).Scan(&wallet); err != nil {
		return err
	}
	now := credits.now().UnixMilli()
	if err := topUpAllowance(ctx, tx, wallet, now); err != nil {
		return err
	}
	spend, err := readCreditSpend(ctx, tx, key)
	if err != nil {
		return err
	}
	if spend.id == 0 || spend.refunded.Valid {
		return tx.Commit()
	}
	var allocations []creditAllocation
	if err := json.Unmarshal(spend.allocations, &allocations); err != nil {
		return err
	}
	for _, allocation := range allocations {
		if _, err := tx.ExecContext(ctx, "UPDATE db3_credit_grants SET remaining=LEAST(credits,remaining+?) WHERE id=? AND wallet_id=?",
			allocation.Credits, allocation.GrantID, wallet); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, "UPDATE db3_credit_spends SET refunded_ms=? WHERE id=?", now, spend.id); err != nil {
		return err
	}
	return tx.Commit()
}

// readCreditSpend loads a stable receipt and its grant provenance under the wallet lock.
func readCreditSpend(ctx context.Context, tx *sql.Tx, key string) (savedCreditSpend, error) {
	var spend savedCreditSpend
	err := tx.QueryRowContext(ctx, `SELECT id,wallet_id,credits,owed,allocations,refunded_ms
		FROM db3_credit_spends WHERE receipt=?`, key).
		Scan(&spend.id, &spend.wallet, &spend.credits, &spend.owed, &spend.allocations, &spend.refunded)
	if errors.Is(err, sql.ErrNoRows) {
		return savedCreditSpend{}, nil
	}
	return spend, err
}
