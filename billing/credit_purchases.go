package billing

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/db3ai/framework-go/db"
)

// CreditPurchase is an owner-visible pack receipt with its current payment state.
type CreditPurchase struct {
	State    InvoiceStatus `json:"state"`
	Amount   int64         `json:"amount"`
	Currency string        `json:"currency"`
	Bucket   string        `json:"bucket"`
	Wallet   *string       `json:"wallet"`
	Credits  uint32        `json:"credits"`
	PayURL   *string       `json:"payUrl,omitempty"`
}

// CreditPurchases returns hosted and saved-card pack history for an authorized owner.
func (service *Invoicing) CreditPurchases(ctx context.Context, owner string) ([]CreditPurchase, error) {
	if !validReference(owner) {
		return nil, errors.New("billing requires a valid owner")
	}
	rows, err := service.usage.pool.QueryContext(ctx, `SELECT p.state,p.amount,p.currency,p.bucket,NULLIF(p.wallet,''),p.credits,
		CASE WHEN p.state IN ('pending','failed') THEN p.pay_url END
		FROM db3_billing_credit_purchases p JOIN db3_billing_invoice_accounts a ON a.id=p.account_id
		WHERE a.owner_id=? ORDER BY COALESCE(p.created_ms,p.paid_ms) DESC,p.id DESC LIMIT 24`, owner)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []CreditPurchase{}
	for rows.Next() {
		var item CreditPurchase
		if err := rows.Scan(&item.State, &item.Amount, &item.Currency, &item.Bucket, &item.Wallet, &item.Credits, &item.PayURL); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

// applyPackPurchase commits the purchase, wallet grants and optional card in the caller's account-locked receipt transaction.
func (service *Invoicing) applyPackPurchase(ctx context.Context, tx *sql.Tx, account, owner string, event WebhookEvent, at time.Time) error {
	var savedAccount, savedCustomer, savedProvider string
	err := tx.QueryRowContext(ctx, `SELECT account_id,customer_id,provider_id FROM db3_billing_credit_purchases
		WHERE checkout_id=? FOR UPDATE`, event.CheckoutID).Scan(&savedAccount, &savedCustomer, &savedProvider)
	if err == nil {
		if savedAccount != account || savedCustomer != event.CustomerID || savedProvider != event.ProviderID {
			return ErrWebhookPayload
		}
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	id, err := db.NewID()
	if err != nil {
		return err
	}
	purchase := *event.Purchase.CreditPackPurchase
	wallet := Wallet{OwnerID: owner, Bucket: purchase.Bucket}
	if purchase.Wallet != nil {
		wallet.Wallet = *purchase.Wallet
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO db3_billing_credit_purchases
		(id,account_id,checkout_id,provider_id,customer_id,state,amount,currency,wallet,bucket,credits,paid_ms)
		VALUES (?,?,?,?,?,'paid',?,?,?,?,?,?)`, id, account, event.CheckoutID, event.ProviderID, event.CustomerID,
		*event.Amount, service.usage.pricing.currency, wallet.Wallet, wallet.Bucket, purchase.Credits, at.UnixMilli()); err != nil {
		return err
	}
	walletID, err := lockCreditWallet(ctx, tx, wallet, true, at.UnixMilli())
	if err != nil {
		return err
	}
	if err := grantPaidPack(ctx, tx, walletID, id, purchase.Credits); err != nil {
		return err
	}
	if event.BonusCredits != nil && *event.BonusCredits > 0 {
		if _, err := insertCreditGrant(ctx, tx, walletID, CreditGrant{Key: "coupon:" + id, Source: "coupon", Credits: *event.BonusCredits}); err != nil {
			return err
		}
	}
	if event.Card != nil {
		if err := storeWebhookCard(ctx, tx, account, event.Card); err != nil {
			return err
		}
	}
	return replayPackReversals(ctx, tx, account, owner, event, at)
}

// grantPaidPack deposits the base lot using the reference later used for refunds and disputes.
func grantPaidPack(ctx context.Context, tx *sql.Tx, walletID uint64, purchaseID string, credits uint32) error {
	_, err := insertCreditGrant(ctx, tx, walletID, CreditGrant{Key: "charge:" + purchaseID, Source: "pack", Credits: credits})
	return err
}

// isPackReversal checks the event kinds that revoke paid pack credits.
func isPackReversal(kind string) bool {
	return kind == "charge.refunded" || kind == "charge.disputed" || kind == "charge.fraud_warning"
}

// replayPackReversals applies verified receipts that arrived before the associated checkout.
func replayPackReversals(ctx context.Context, tx *sql.Tx, account, owner string, event WebhookEvent, at time.Time) error {
	kinds, err := earlyCheckoutReversals(ctx, tx, event, at)
	if err != nil {
		return err
	}
	for _, kind := range kinds {
		event.Type = kind
		if _, err := applyPackReversal(ctx, tx, account, owner, event, at); err != nil {
			return err
		}
	}
	return nil
}

// earlyCheckoutReversals finds verified adjustments delivered before the purchase was bound.
func earlyCheckoutReversals(ctx context.Context, tx *sql.Tx, event WebhookEvent, at time.Time) ([]string, error) {
	rows, err := tx.QueryContext(ctx, `SELECT event_type FROM db3_billing_events WHERE received_ms>=?
		AND event_type IN ('charge.refunded','charge.disputed','charge.fraud_warning')
		AND CAST(JSON_VALUE(event_payload,'$.customerId') AS BINARY)=?
		AND CAST(JSON_VALUE(event_payload,'$.providerId') AS BINARY)=? ORDER BY received_ms,event_id`,
		at.AddDate(0, 0, -90).UnixMilli(), event.CustomerID, event.ProviderID)
	if err != nil {
		return nil, err
	}
	var kinds []string
	for rows.Next() {
		var kind string
		if err := rows.Scan(&kind); err != nil {
			rows.Close()
			return nil, err
		}
		kinds = append(kinds, kind)
	}
	return kinds, errors.Join(rows.Err(), rows.Close())
}

// applyPackReversal updates the matching purchase and takes its paid pack lot back once.
func applyPackReversal(ctx context.Context, tx *sql.Tx, account, owner string, event WebhookEvent, at time.Time) (bool, error) {
	var id string
	var state InvoiceStatus
	wallet := Wallet{OwnerID: owner}
	err := tx.QueryRowContext(ctx, `SELECT id,state,wallet,bucket FROM db3_billing_credit_purchases
		WHERE provider_id=? AND account_id=? AND customer_id=? FOR UPDATE`, event.ProviderID, account, event.CustomerID).
		Scan(&id, &state, &wallet.Wallet, &wallet.Bucket)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if state == InvoicePaid {
		if err := revokePackLot(ctx, tx, wallet, id, at); err != nil {
			return true, err
		}
	}
	next := InvoiceRefunded
	reason := ""
	if event.Type == "charge.disputed" {
		next, reason = InvoiceDisputed, "dispute"
	} else if event.Type == "charge.fraud_warning" {
		next, reason = InvoiceDisputed, "fraud_warning"
	}
	if _, err := tx.ExecContext(ctx, "UPDATE db3_billing_credit_purchases SET state=? WHERE id=?", next, id); err != nil {
		return true, err
	}
	if reason != "" {
		_, err = tx.ExecContext(ctx, "UPDATE db3_billing_invoice_accounts SET standing='suspended',suspension_reason=? WHERE id=?", reason, account)
	}
	return true, err
}

// revokePackLot removes unused paid credits and records the already spent portion as wallet debt.
func revokePackLot(ctx context.Context, tx *sql.Tx, wallet Wallet, purchaseID string, at time.Time) error {
	walletID, err := lockCreditWallet(ctx, tx, wallet, false, at.UnixMilli())
	if err != nil {
		return err
	}
	var id uint64
	var credits, remaining uint32
	if err := tx.QueryRowContext(ctx, "SELECT id,credits,remaining FROM db3_credit_grants WHERE wallet_id=? AND receipt=?", walletID, "charge:"+purchaseID).
		Scan(&id, &credits, &remaining); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "UPDATE db3_credit_grants SET remaining=0 WHERE id=?", id); err != nil {
		return err
	}
	if used := credits - remaining; used > 0 {
		_, err = tx.ExecContext(ctx, `INSERT INTO db3_credit_spends(wallet_id,receipt,credits,owed,source_name,allocations,created_ms)
			VALUES (?,?,?,?,'reversal','[]',?)`, walletID, "reversal:"+purchaseID, used, used, at.UnixMilli())
	}
	return err
}
