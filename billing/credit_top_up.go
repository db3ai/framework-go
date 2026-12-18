package billing

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// ErrCreditTopUpStarted wraps ErrCreditsExhausted when a pending or funded refill follows the refused operation.
var ErrCreditTopUpStarted = fmt.Errorf("%w. An automatic top-up has started", ErrCreditsExhausted)

// CreditAutoTopUp is a configured automatic purchase for one owner wallet and bucket.
type CreditAutoTopUp struct {
	Wallet *string `json:"wallet"`
	Bucket string  `json:"bucket"`
	Pack   string  `json:"pack"`
}

// SetAutoTopUp selects a configured pack for the wallet. A nil pack disables the automatic purchase.
func (credits *Credits) SetAutoTopUp(ctx context.Context, wallet Wallet, pack *string) error {
	if wallet.Wallet != "" && !validPackWallet(wallet.Wallet) {
		return errors.New("provide a valid credit wallet")
	}
	if pack != nil && credits.pricing.credits[wallet.Bucket].Packs[*pack].Credits == 0 {
		return fmt.Errorf("credit pack %q is not in db3/billing.json credits.%s", *pack, wallet.Bucket)
	}
	return credits.withWallet(ctx, wallet, pack != nil, func(tx *sql.Tx, id uint64, _ int64, _ creditAccountPolicy) error {
		_, err := tx.ExecContext(ctx, "UPDATE db3_credit_wallets SET auto_top_up_pack=? WHERE id=?", pack, id)
		return err
	})
}

// AutoTopUps lists an authorized owner's configured selections across wallets.
func (credits *Credits) AutoTopUps(ctx context.Context, owner string) ([]CreditAutoTopUp, error) {
	if !validReference(owner) {
		return nil, errors.New("credits require a valid owner")
	}
	rows, err := credits.pool.QueryContext(ctx, `SELECT NULLIF(wallet,''),bucket,auto_top_up_pack FROM db3_credit_wallets
		WHERE owner_id=? AND auto_top_up_pack IS NOT NULL ORDER BY id`, owner)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	selections := []CreditAutoTopUp{}
	for rows.Next() {
		var selection CreditAutoTopUp
		if err := rows.Scan(&selection.Wallet, &selection.Bucket, &selection.Pack); err != nil {
			return nil, err
		}
		selections = append(selections, selection)
	}
	return selections, rows.Err()
}

// topUpIfLow reconciles an automatic refill after the wallet operation commits.
func (credits *Credits) topUpIfLow(ctx context.Context, wallet Wallet, trigger string, available int64) bool {
	if !credits.billingAccounts || available >= credits.pricing.credits[wallet.Bucket].TopUpBelow {
		return false
	}
	service := NewInvoicing(&Usage{pool: credits.pool, pricing: credits.pricing}, credits.packProvider)
	result, err := service.buyPack(ctx, PackPurchaseOptions{Wallet: wallet}, trigger, credits.now())
	return err == nil && (result.Status == InvoicePending || result.Status == InvoicePaid)
}

// chooseAutoPack checks the locked wallet and claims one refill before releasing the account to collection.
func (service *Invoicing) chooseAutoPack(ctx context.Context, tx *sql.Tx, account string, wallet Wallet, trigger string, at time.Time) (savedPack, string, []byte, error) {
	id, err := lockCreditWallet(ctx, tx, wallet, false, at.UnixMilli())
	if err != nil || id == 0 {
		return savedPack{}, "", nil, err
	}
	var selection sql.NullString
	if err := tx.QueryRowContext(ctx, "SELECT auto_top_up_pack FROM db3_credit_wallets WHERE id=?", id).Scan(&selection); err != nil || !selection.Valid {
		return savedPack{}, "", nil, err
	}
	digest := sha256.Sum256([]byte(fmt.Sprintf("%d:%s", id, trigger)))
	existing, err := readSavedPack(tx.QueryRowContext(ctx, savedPackSelect+"WHERE account_id=? AND auto_trigger=? FOR UPDATE", account, digest[:]))
	if !errors.Is(err, sql.ErrNoRows) {
		return existing, "", nil, err
	}
	pending, err := readSavedPack(tx.QueryRowContext(ctx, savedPackSelect+`WHERE account_id=? AND bucket=? AND wallet=?
		AND state='pending' ORDER BY id LIMIT 1 FOR UPDATE`, account, wallet.Bucket, wallet.Wallet))
	if err == nil && !pending.automatic {
		// A manually ordered pack is already able to refill this wallet. Leave its collection with its caller.
		return savedPack{payment: PackPayment{Status: InvoicePending}}, "", nil, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return pending, "", nil, err
	}
	balance, err := creditBalance(ctx, tx, id, at.UnixMilli())
	if err != nil || balance.Available >= service.usage.pricing.credits[wallet.Bucket].TopUpBelow {
		return savedPack{}, "", nil, err
	}
	return savedPack{}, selection.String, digest[:], nil
}
