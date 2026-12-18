package billing

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"

	"github.com/db3ai/framework-go/db"
)

// InvoiceStatus describes a saved metered invoice's collection state.
type InvoiceStatus string

const (
	InvoicePending  InvoiceStatus = "pending"
	InvoicePaid     InvoiceStatus = "paid"
	InvoiceFailed   InvoiceStatus = "failed"
	InvoiceRefunded InvoiceStatus = "refunded"
	InvoiceDisputed InvoiceStatus = "disputed"
)

// InvoiceRisk identifies the billed account without exposing payment details.
type InvoiceRisk struct {
	AccountID        string    `json:"accountId"`
	AccountCreatedAt time.Time `json:"accountCreatedAt"`
}

// InvoiceCharge contains the frozen payment inputs for one account and billing month.
type InvoiceCharge struct {
	CustomerID     string        `json:"customerId"`
	Currency       string        `json:"currency"`
	Lines          []InvoiceLine `json:"lines"`
	Description    string        `json:"description"`
	IdempotencyKey string        `json:"idempotencyKey"`
	Risk           InvoiceRisk   `json:"risk"`
	// ProviderID is already bound when resuming a draft or a pending payment.
	ProviderID string `json:"providerId,omitempty"`
	// BindDraft durably records a new provider draft before any collection side effects.
	BindDraft func(context.Context, string) error `json:"-"`
}

// InvoicePayment contains the provider's stable reference and current outcome.
type InvoicePayment struct {
	ProviderID string        `json:"providerId"`
	Status     InvoiceStatus `json:"status"`
	PayURL     string        `json:"payUrl,omitempty"`
}

// InvoiceProvider collects a metered invoice. It must reuse the same provider
// object for the same idempotency key, including concurrent or interrupted attempts.
type InvoiceProvider interface {
	ChargeInvoice(context.Context, InvoiceCharge) (InvoicePayment, error)
}

// Invoice is an owner-visible record with the amount and lines captured at issue.
type Invoice struct {
	ID            string        `json:"id"`
	PeriodStart   time.Time     `json:"periodStart"`
	State         InvoiceStatus `json:"state"`
	Amount        int64         `json:"amount"`
	Currency      string        `json:"currency"`
	Lines         []InvoiceLine `json:"lines"`
	PayURL        *string       `json:"payUrl"`
	Complimentary bool          `json:"complimentary"`
	PaidAt        *time.Time    `json:"paidAt"`
	CreatedAt     time.Time     `json:"createdAt"`
}

// InvoiceTally counts a batch's new complimentary or provider-handled invoices and reported failures.
type InvoiceTally struct {
	Invoiced int `json:"invoiced"`
	Failed   int `json:"failed"`
}

// Invoicing closes metered periods using an application-supplied payment adapter.
type Invoicing struct {
	usage       *Usage
	provider    InvoiceProvider
	planStarted func(context.Context, PlanStarted) error
}

// NewInvoicing uses the same database and catalogue as the metering service.
func NewInvoicing(usage *Usage, provider InvoiceProvider) *Invoicing {
	return &Invoicing{usage: usage, provider: provider}
}

// SetCustomer associates an owner with a customer already verified by the host's payment adapter.
func (service *Invoicing) SetCustomer(ctx context.Context, owner, customer string, at time.Time) error {
	if !validReference(customer) {
		return errors.New("billing requires a valid provider customer")
	}
	if err := service.ensureAccount(ctx, owner, at); err != nil {
		return err
	}
	_, err := service.usage.pool.ExecContext(ctx, `UPDATE db3_billing_invoice_accounts
		SET card_summary=IF(customer_id=?,card_summary,NULL),customer_id=? WHERE owner_id=?`, customer, customer, owner)
	return err
}

// SetComplimentary waives payment on subsequently issued invoices for one billed owner.
func (service *Invoicing) SetComplimentary(ctx context.Context, owner string, enabled bool, at time.Time) error {
	if err := service.ensureAccount(ctx, owner, at); err != nil {
		return err
	}
	_, err := service.usage.pool.ExecContext(ctx, "UPDATE db3_billing_invoice_accounts SET complimentary=? WHERE owner_id=?", enabled, owner)
	return err
}

// ensureAccount preserves the account identity and its provider idempotency namespace across retries.
func (service *Invoicing) ensureAccount(ctx context.Context, owner string, at time.Time) error {
	if !validReference(owner) {
		return errors.New("billing requires a valid owner")
	}
	id, err := db.NewID()
	if err != nil {
		return err
	}
	_, err = service.usage.pool.ExecContext(ctx, `INSERT INTO db3_billing_invoice_accounts(id,owner_id,created_ms)
		VALUES (?,?,?) ON DUPLICATE KEY UPDATE id=id`, id, owner, at.UnixMilli())
	return err
}

// InvoicePeriod saves one invoice per billed owner and UTC start month, then collects it outside the issue transaction.
func (service *Invoicing) InvoicePeriod(ctx context.Context, period Period, at time.Time) (InvoiceTally, error) {
	var tally InvoiceTally
	if !period.End.After(period.Start) {
		return tally, errors.New("billing period must have a positive duration")
	}
	month := period.Start.UTC().Format("2006-01")
	owners, err := service.periodOwners(ctx, period, month)
	if err != nil {
		return tally, err
	}
	for _, owner := range owners {
		id, status, charge, err := service.issue(ctx, owner, month, period, at)
		if err != nil {
			return tally, err
		}
		if charge != nil {
			if service.provider == nil {
				return tally, errors.New("no invoice payment provider is configured")
			}
			payment, err := service.provider.ChargeInvoice(ctx, *charge)
			if err != nil {
				return tally, err
			}
			if err := service.saveOutcome(ctx, charge.Risk.AccountID, id, payment, at); err != nil {
				return tally, err
			}
			status = payment.Status
		}
		switch status {
		case InvoicePaid, InvoicePending:
			tally.Invoiced++
		case InvoiceFailed:
			tally.Failed++
		}
	}
	return tally, nil
}

// periodOwners includes pending invoices even if historical usage has since been archived.
func (service *Invoicing) periodOwners(ctx context.Context, period Period, month string) ([]string, error) {
	rows, err := service.usage.pool.QueryContext(ctx, `SELECT owner_id FROM db3_billing_meter_spans
		WHERE started_ms<? AND (ended_ms IS NULL OR ended_ms>?)
		UNION SELECT owner_id FROM db3_billing_meter_uses WHERE recorded_ms>=? AND recorded_ms<?
		UNION SELECT a.owner_id FROM db3_billing_invoices i JOIN db3_billing_invoice_accounts a ON a.id=i.account_id
		WHERE i.month=? AND i.state='pending' ORDER BY owner_id`,
		period.End.UnixMilli(), period.Start.UnixMilli(), period.Start.UnixMilli(), period.End.UnixMilli(), month)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var owners []string
	for rows.Next() {
		var owner string
		if err := rows.Scan(&owner); err != nil {
			return nil, err
		}
		owners = append(owners, owner)
	}
	return owners, rows.Err()
}

// issue serializes the first snapshot and route decision per owner. Terminal and zero-value periods have no work.
func (service *Invoicing) issue(ctx context.Context, owner, month string, period Period, at time.Time) (string, InvoiceStatus, *InvoiceCharge, error) {
	if err := service.ensureAccount(ctx, owner, at); err != nil {
		return "", "", nil, err
	}
	// The account lock prevents concurrent closes from freezing different amounts or payment routes for one month.
	tx, err := service.usage.pool.BeginTx(ctx, nil)
	if err != nil {
		return "", "", nil, err
	}
	defer tx.Rollback()
	var account string
	var customer sql.NullString
	var accountCreated int64
	var complimentary bool
	err = tx.QueryRowContext(ctx, `SELECT id,customer_id,complimentary,created_ms
		FROM db3_billing_invoice_accounts WHERE owner_id=? FOR UPDATE`, owner).
		Scan(&account, &customer, &complimentary, &accountCreated)
	if err != nil {
		return "", "", nil, err
	}

	var id, currency string
	var customerRoute, providerRef sql.NullString
	var state InvoiceStatus
	var lines []byte
	err = tx.QueryRowContext(ctx, `SELECT id,state,currency,line_items,routed_customer_id,provider_id FROM db3_billing_invoices
		WHERE account_id=? AND month=? FOR UPDATE`, account, month).Scan(&id, &state, &currency, &lines, &customerRoute, &providerRef)
	if err == nil && state != InvoicePending {
		return "", "", nil, nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		preview, err := service.usage.previewPeriod(ctx, tx, owner, period)
		if err != nil || preview.Amount == 0 {
			return "", "", nil, err
		}
		id, err = db.NewID()
		if err != nil {
			return "", "", nil, err
		}
		lines, err = json.Marshal(preview.Lines)
		if err != nil {
			return "", "", nil, err
		}
		currency, state = preview.Currency, InvoicePending
		var paidAt *int64
		switch {
		case complimentary:
			state = InvoicePaid
			paid := at.UnixMilli()
			paidAt = &paid
		case !customer.Valid:
			state = InvoiceFailed
		default:
			customerRoute = customer
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO db3_billing_invoices
			(id,account_id,month,period_start_ms,state,amount,currency,line_items,routed_customer_id,complimentary,paid_ms,created_ms)
			VALUES (?,?,?,?,?,?,?,?,?,?,?,?)`, id, account, month, period.Start.UnixMilli(), state, preview.Amount,
			currency, lines, customerRoute, complimentary, paidAt, at.UnixMilli())
		if err != nil {
			return "", "", nil, err
		}
		if err := updateInvoiceStanding(ctx, tx, account, state, at); err != nil {
			return "", "", nil, err
		}
	} else if err != nil {
		return "", "", nil, err
	}
	if err := tx.Commit(); err != nil || state != InvoicePending {
		return id, state, nil, err
	}

	var items []InvoiceLine
	if err := json.Unmarshal(lines, &items); err != nil {
		return "", "", nil, err
	}
	return id, state, &InvoiceCharge{
		CustomerID: customerRoute.String, Currency: currency, Lines: items,
		Description: "Usage for " + month, IdempotencyKey: "invoice:" + account + ":" + month,
		Risk:       InvoiceRisk{AccountID: account, AccountCreatedAt: time.UnixMilli(accountCreated).UTC()},
		ProviderID: providerRef.String,
		BindDraft: func(ctx context.Context, reference string) error {
			return service.bindDraft(ctx, "db3_billing_invoices", id, reference)
		},
	}, nil
}

// bindDraft fixes a single provider reference before charging. Its table name comes from the issuing service.
func (service *Invoicing) bindDraft(ctx context.Context, table, id, reference string) error {
	if !validReference(reference) {
		return errors.New("invalid provider invoice reference")
	}
	_, err := service.usage.pool.ExecContext(ctx, "UPDATE "+table+" SET provider_id=? WHERE id=? AND provider_id IS NULL", reference, id)
	if err != nil {
		return err
	}
	var stored sql.NullString
	if err := service.usage.pool.QueryRowContext(ctx, "SELECT provider_id FROM "+table+" WHERE id=?", id).Scan(&stored); err != nil {
		return err
	}
	if !stored.Valid || stored.String != reference {
		return errors.New("provider changed the reference of an existing invoice")
	}
	return nil
}

// ApplyVerifiedPayment applies an authenticated adapter event for the matching customer and invoice.
func (service *Invoicing) ApplyVerifiedPayment(ctx context.Context, customer string, payment InvoicePayment, at time.Time) error {
	if payment.Status != InvoicePaid && payment.Status != InvoiceFailed {
		return errors.New("billing requires a customer and a final verified payment outcome")
	}
	account, id, err := service.verifiedInvoice(ctx, customer, payment.ProviderID)
	if err != nil || id == "" {
		return err
	}
	return service.saveOutcome(ctx, account, id, payment, at)
}

// saveOutcome keeps paid invoices terminal and rejects a provider response with a different object reference.
func (service *Invoicing) saveOutcome(ctx context.Context, account, id string, payment InvoicePayment, at time.Time) error {
	if err := validatePayment(payment); err != nil {
		return err
	}
	// Serialize updates for this account so invoice outcomes and admission standing commit together.
	tx, err := service.usage.pool.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := lockInvoiceAccount(ctx, tx, account); err != nil {
		return err
	}
	if err := storeInvoiceOutcome(ctx, tx, account, id, payment, at); err != nil {
		return err
	}
	return tx.Commit()
}

// validatePayment checks the provider response before it can change a saved purchase or invoice.
func validatePayment(payment InvoicePayment) error {
	switch payment.Status {
	case InvoicePending, InvoicePaid, InvoiceFailed:
	default:
		return errors.New("unknown invoice payment status")
	}
	if !validReference(payment.ProviderID) || !utf8.ValidString(payment.PayURL) || utf8.RuneCountInString(payment.PayURL) > 2048 {
		return errors.New("invalid invoice payment reference")
	}
	return nil
}

// storeInvoiceOutcome updates an invoice and standing using the caller's account lock.
func storeInvoiceOutcome(ctx context.Context, tx *sql.Tx, account, id string, payment InvoicePayment, at time.Time) error {
	var state InvoiceStatus
	var reference sql.NullString
	if err := tx.QueryRowContext(ctx, "SELECT state,provider_id FROM db3_billing_invoices WHERE id=? FOR UPDATE", id).
		Scan(&state, &reference); err != nil {
		return err
	}
	if reference.Valid && reference.String != payment.ProviderID {
		return errors.New("provider changed the reference of an existing invoice")
	}
	if state != InvoicePending && !(state == InvoiceFailed && payment.Status == InvoicePaid) {
		// A decline webhook can win the state update before collection receives the hosted payment URL.
		if state == InvoiceFailed && payment.PayURL != "" {
			_, err := tx.ExecContext(ctx, "UPDATE db3_billing_invoices SET pay_url=? WHERE id=?", payment.PayURL, id)
			return err
		}
		return nil
	}
	var paidAt *int64
	if payment.Status == InvoicePaid {
		paid := at.UnixMilli()
		paidAt = &paid
	}
	if _, err := tx.ExecContext(ctx, `UPDATE db3_billing_invoices
		SET state=?,provider_id=?,pay_url=COALESCE(NULLIF(?,''),pay_url),paid_ms=? WHERE id=?`,
		payment.Status, payment.ProviderID, payment.PayURL, paidAt, id); err != nil {
		return err
	}
	return updateInvoiceStanding(ctx, tx, account, payment.Status, at)
}

// History returns up to 100 invoices for one owner, most recently issued first.
func (service *Invoicing) History(ctx context.Context, owner string, limit int) ([]Invoice, error) {
	if !validReference(owner) || limit < 0 {
		return nil, errors.New("billing requires a valid owner and history limit")
	}
	rows, err := service.usage.pool.QueryContext(ctx, `SELECT i.id,i.period_start_ms,i.state,i.amount,i.currency,i.line_items,
		CASE WHEN i.state='paid' THEN NULL ELSE i.pay_url END,i.complimentary,i.paid_ms,i.created_ms
		FROM db3_billing_invoices i JOIN db3_billing_invoice_accounts a ON a.id=i.account_id
		WHERE a.owner_id=? ORDER BY i.created_ms DESC,i.id DESC LIMIT ?`, owner, min(limit, 100))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []Invoice{}
	for rows.Next() {
		var invoice Invoice
		var start, created int64
		var lines []byte
		var paid sql.NullInt64
		if err := rows.Scan(&invoice.ID, &start, &invoice.State, &invoice.Amount, &invoice.Currency, &lines,
			&invoice.PayURL, &invoice.Complimentary, &paid, &created); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(lines, &invoice.Lines); err != nil {
			return nil, fmt.Errorf("read saved billing lines: %w", err)
		}
		invoice.PeriodStart, invoice.CreatedAt = time.UnixMilli(start).UTC(), time.UnixMilli(created).UTC()
		if paid.Valid {
			at := time.UnixMilli(paid.Int64).UTC()
			invoice.PaidAt = &at
		}
		result = append(result, invoice)
	}
	return result, rows.Err()
}
