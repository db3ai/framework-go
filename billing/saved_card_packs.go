package billing

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/db3ai/framework-go/db"
)

// PackPurchaseOptions identifies an authorized wallet and a catalogue pack. Key resumes the same purchase for this owner.
type PackPurchaseOptions struct {
	Wallet
	Pack string
	Key  string
}

// PackPayment reports the saved purchase outcome and any hosted page for completing payment.
type PackPayment struct {
	Status InvoiceStatus `json:"status"`
	PayURL string        `json:"payUrl,omitempty"`
}

type savedPack struct {
	id, customer, description, currency string
	pack, wallet, bucket                string
	amount                              int64
	reference                           sql.NullString
	payment                             PackPayment
	automatic                           bool
}

// BuyPack charges the saved card for a configured pack and grants credits only after confirmed payment.
func (service *Invoicing) BuyPack(ctx context.Context, input PackPurchaseOptions, at time.Time) (PackPayment, error) {
	if !validReference(input.OwnerID) || input.Wallet.Wallet != "" && !validPackWallet(input.Wallet.Wallet) ||
		input.Key != "" && !validPackWallet(input.Key) {
		return PackPayment{}, errors.New("provide a valid owner, credit wallet and purchase key")
	}
	return service.buyPack(ctx, input, "", at)
}

// buyPack selects the receipt before calling the provider and applies payment in a separate transaction.
func (service *Invoicing) buyPack(ctx context.Context, input PackPurchaseOptions, trigger string, at time.Time) (PackPayment, error) {
	purchase, risk, err := service.openSavedPack(ctx, input, trigger, at)
	if err != nil {
		return PackPayment{}, err
	}
	if purchase.id == "" || purchase.payment.Status != InvoicePending || purchase.payment.PayURL != "" {
		return purchase.payment, nil
	}
	outcome := InvoicePayment{ProviderID: "complimentary:" + purchase.id, Status: InvoicePaid}
	if purchase.customer != "" {
		if service.provider == nil {
			return PackPayment{}, errors.New("billing payment provider is not configured")
		}
		outcome, err = service.provider.ChargeInvoice(ctx, InvoiceCharge{
			CustomerID: purchase.customer, Currency: purchase.currency, Description: purchase.description,
			Lines:          []InvoiceLine{{Price: purchase.pack, Label: purchase.description, Quantity: 1, Unit: "pack", Amount: purchase.amount}},
			IdempotencyKey: "credits:" + purchase.id, Risk: risk, ProviderID: purchase.reference.String,
			BindDraft: func(ctx context.Context, reference string) error {
				return service.bindDraft(ctx, "db3_billing_credit_purchases", purchase.id, reference)
			},
		})
		if err != nil {
			return PackPayment{}, err
		}
	}
	if err := validatePayment(outcome); err != nil {
		return PackPayment{}, err
	}
	// A paid receipt and the pack grant must commit together. The account lock also serializes webhook outcomes.
	tx, err := service.usage.pool.BeginTx(ctx, nil)
	if err != nil {
		return PackPayment{}, err
	}
	defer tx.Rollback()
	if err := lockInvoiceAccount(ctx, tx, risk.AccountID); err != nil {
		return PackPayment{}, err
	}
	payment, err := storePackPayment(ctx, tx, input.OwnerID, purchase.id, outcome, at)
	if err != nil {
		return PackPayment{}, err
	}
	return payment, tx.Commit()
}

// openSavedPack freezes the card route, pack terms and owner-scoped request before collection.
func (service *Invoicing) openSavedPack(ctx context.Context, input PackPurchaseOptions, trigger string, at time.Time) (savedPack, InvoiceRisk, error) {
	var purchase savedPack
	var risk InvoiceRisk
	// Two callers with the same key must agree on one saved purchase and its customer before either charges it.
	tx, err := service.usage.pool.BeginTx(ctx, nil)
	if err != nil {
		return purchase, risk, err
	}
	defer tx.Rollback()
	var customer sql.NullString
	var complimentary, hasCard bool
	var status AccountStatus
	var pastDue sql.NullInt64
	var created int64
	err = tx.QueryRowContext(ctx, `SELECT id,customer_id,complimentary,card_summary IS NOT NULL,standing,past_due_ms,created_ms
		FROM db3_billing_invoice_accounts WHERE owner_id=? FOR UPDATE`, input.OwnerID).
		Scan(&risk.AccountID, &customer, &complimentary, &hasCard, &status, &pastDue, &created)
	if errors.Is(err, sql.ErrNoRows) {
		return purchase, risk, errors.New("billing requires a saved card")
	}
	if err != nil {
		return purchase, risk, err
	}
	risk.AccountCreatedAt = time.UnixMilli(created).UTC()
	if input.Key != "" {
		purchase, err = readSavedPack(tx.QueryRowContext(ctx, savedPackSelect+"WHERE account_id=? AND request_key=? FOR UPDATE", risk.AccountID, input.Key))
		if err == nil {
			if purchase.pack != input.Pack || purchase.wallet != input.Wallet.Wallet || purchase.bucket != input.Bucket {
				return savedPack{}, risk, errors.New("credit purchase key belongs to another pack or wallet")
			}
			return purchase, risk, tx.Commit()
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return savedPack{}, risk, err
		}
	}
	effective, _ := effectiveStanding(status, pastDue, service.usage.pricing.graceDays, at)
	if effective == AccountSuspended {
		return purchase, risk, errors.New("billing is suspended for this owner")
	}
	var autoTrigger []byte
	if trigger != "" {
		purchase, input.Pack, autoTrigger, err = service.chooseAutoPack(ctx, tx, risk.AccountID, input.Wallet, trigger, at)
		if err != nil {
			return purchase, risk, err
		}
		if input.Pack == "" {
			return purchase, risk, tx.Commit()
		}
	}
	if !complimentary && (!hasCard || !customer.Valid) {
		return purchase, risk, errors.New("billing requires a saved card")
	}
	if !complimentary && service.provider == nil {
		return purchase, risk, errors.New("billing payment provider is not configured")
	}
	bucket := service.usage.pricing.credits[input.Bucket]
	pack, ok := bucket.Packs[input.Pack]
	if !ok {
		return purchase, risk, fmt.Errorf("credit pack %q is not in db3/billing.json credits.%s", input.Pack, input.Bucket)
	}
	purchase.id, err = db.NewID()
	if err != nil {
		return purchase, risk, err
	}
	if !complimentary {
		purchase.customer = customer.String
	}
	purchase.description = fmt.Sprintf("%s: %d", bucket.Label, pack.Credits)
	purchase.pack = input.Pack
	purchase.currency, purchase.amount = service.usage.pricing.currency, pack.Amount
	purchase.payment.Status = InvoicePending
	_, err = tx.ExecContext(ctx, `INSERT INTO db3_billing_credit_purchases
		(id,account_id,request_key,pack_key,customer_id,state,amount,currency,wallet,bucket,credits,description,created_ms,auto_trigger)
		VALUES (?,?,NULLIF(?,''),?,?,'pending',?,?,?,?,?,?,?,?)`,
		purchase.id, risk.AccountID, input.Key, input.Pack, purchase.customer, purchase.amount, purchase.currency,
		input.Wallet.Wallet, input.Bucket, pack.Credits, purchase.description, at.UnixMilli(), autoTrigger)
	if err != nil {
		return purchase, risk, err
	}
	return purchase, risk, tx.Commit()
}

const savedPackSelect = `SELECT id,customer_id,description,currency,amount,provider_id,state,COALESCE(pay_url,''),pack_key,wallet,bucket,
	auto_trigger IS NOT NULL FROM db3_billing_credit_purchases `

// readSavedPack decodes a pending or saved off-session receipt for collection and replay.
func readSavedPack(row *sql.Row) (savedPack, error) {
	var purchase savedPack
	err := row.Scan(&purchase.id, &purchase.customer, &purchase.description, &purchase.currency, &purchase.amount,
		&purchase.reference, &purchase.payment.Status, &purchase.payment.PayURL, &purchase.pack, &purchase.wallet,
		&purchase.bucket, &purchase.automatic)
	purchase.payment = purchaseResult(purchase.payment.Status, purchase.payment.PayURL)
	return purchase, err
}

// storePackPayment applies a direct or verified outcome under the account lock and never regrants a reversed purchase.
func storePackPayment(ctx context.Context, tx *sql.Tx, owner, id string, payment InvoicePayment, at time.Time) (PackPayment, error) {
	var state InvoiceStatus
	var url string
	var reference sql.NullString
	var credits uint32
	wallet := Wallet{OwnerID: owner}
	err := tx.QueryRowContext(ctx, `SELECT state,provider_id,COALESCE(pay_url,''),wallet,bucket,credits
		FROM db3_billing_credit_purchases WHERE id=? FOR UPDATE`, id).
		Scan(&state, &reference, &url, &wallet.Wallet, &wallet.Bucket, &credits)
	if err != nil {
		return PackPayment{}, err
	}
	if reference.Valid && reference.String != payment.ProviderID {
		return PackPayment{}, errors.New("provider changed the reference of an existing pack purchase")
	}
	if state == InvoicePaid || state == InvoiceRefunded || state == InvoiceDisputed {
		return purchaseResult(state, ""), nil
	}
	if state != InvoiceFailed || payment.Status == InvoicePaid {
		state = payment.Status
	}
	if payment.PayURL != "" {
		url = payment.PayURL
	}
	var paidAt *int64
	if state == InvoicePaid {
		millis := at.UnixMilli()
		paidAt = &millis
		url = ""
		walletID, err := lockCreditWallet(ctx, tx, wallet, true, millis)
		if err != nil {
			return PackPayment{}, err
		}
		if err := grantPaidPack(ctx, tx, walletID, id, credits); err != nil {
			return PackPayment{}, err
		}
	}
	_, err = tx.ExecContext(ctx, `UPDATE db3_billing_credit_purchases
		SET state=?,provider_id=?,pay_url=NULLIF(?,''),paid_ms=? WHERE id=?`, state, payment.ProviderID, url, paidAt, id)
	return purchaseResult(state, url), err
}

// purchaseResult maps a terminal reversal to a failed purchase while history retains the reversal state.
func purchaseResult(state InvoiceStatus, url string) PackPayment {
	switch state {
	case InvoicePaid:
		return PackPayment{Status: state}
	case InvoicePending, InvoiceFailed:
		return PackPayment{Status: state, PayURL: url}
	default:
		return PackPayment{Status: InvoiceFailed}
	}
}
