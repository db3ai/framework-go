package billing

import (
	"context"
	"database/sql"
	"errors"
)

// InvoiceAdjustment names a verified post-collection provider result.
type InvoiceAdjustment string

const (
	RefundInvoice  InvoiceAdjustment = "refunded"
	DisputeInvoice InvoiceAdjustment = "disputed"
	FlagInvoice    InvoiceAdjustment = "fraud_warning"
)

// ApplyVerifiedAdjustment records a provider-confirmed change for the matching invoice and customer.
// A dispute or fraud warning also suspends the account in the same commit.
func (service *Invoicing) ApplyVerifiedAdjustment(ctx context.Context, customer, providerID string, adjustment InvoiceAdjustment) error {
	var state InvoiceStatus
	var reason string
	switch adjustment {
	case RefundInvoice:
		state = InvoiceRefunded
	case DisputeInvoice:
		state, reason = InvoiceDisputed, "dispute"
	case FlagInvoice:
		state, reason = InvoiceDisputed, "fraud_warning"
	default:
		return errors.New("unknown verified invoice adjustment")
	}
	account, invoice, err := service.verifiedInvoice(ctx, customer, providerID)
	if err != nil || invoice == "" {
		return err
	}
	// The reversal and any suspension must become visible together, ahead of a later payment result.
	tx, err := service.usage.pool.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := lockInvoiceAccount(ctx, tx, account); err != nil {
		return err
	}
	if err := storeInvoiceAdjustment(ctx, tx, account, invoice, state, reason); err != nil {
		return err
	}
	return tx.Commit()
}

// storeInvoiceAdjustment applies a reversal and any hold using the caller's account lock.
func storeInvoiceAdjustment(ctx context.Context, tx *sql.Tx, account, invoice string, state InvoiceStatus, reason string) error {
	if _, err := tx.ExecContext(ctx, "UPDATE db3_billing_invoices SET state=? WHERE id=?", state, invoice); err != nil {
		return err
	}
	if reason != "" {
		if _, err := tx.ExecContext(ctx, `UPDATE db3_billing_invoice_accounts
			SET standing='suspended',suspension_reason=? WHERE id=?`, reason, account); err != nil {
			return err
		}
	}
	return nil
}

// verifiedInvoice resolves a provider object only when its frozen route matches the verified customer.
func (service *Invoicing) verifiedInvoice(ctx context.Context, customer, providerID string) (account, id string, err error) {
	if !validReference(customer) || !validReference(providerID) {
		return "", "", errors.New("billing requires a verified customer and invoice reference")
	}
	err = service.usage.pool.QueryRowContext(ctx, `SELECT account_id,id FROM db3_billing_invoices
		WHERE provider_id=? AND routed_customer_id=?`, providerID, customer).Scan(&account, &id)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return account, id, err
}

// lockInvoiceAccount takes the common account lock before updating any of its invoices.
func lockInvoiceAccount(ctx context.Context, tx *sql.Tx, account string) error {
	return tx.QueryRowContext(ctx, "SELECT id FROM db3_billing_invoice_accounts WHERE id=? FOR UPDATE", account).Scan(&account)
}
