package billing

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"
	"unicode/utf8"
)

// AccountStatus describes whether a billed owner can start paid work.
type AccountStatus string

const (
	AccountNone      AccountStatus = "none"
	AccountActive    AccountStatus = "active"
	AccountPastDue   AccountStatus = "past_due"
	AccountSuspended AccountStatus = "suspended"
)

// CardSummary contains only the display details reported by a verified provider.
type CardSummary struct {
	Brand    string `json:"brand"`
	Last4    string `json:"last4"`
	ExpMonth uint32 `json:"expMonth"`
	ExpYear  uint32 `json:"expYear"`
}

// AccountStanding is the owner-visible invoicing and admission state.
type AccountStanding struct {
	OwnerID       string        `json:"ownerId"`
	Status        AccountStatus `json:"status"`
	Card          *CardSummary  `json:"card"`
	MonthToDate   int64         `json:"monthToDate"`
	SpendLimit    *int64        `json:"spendLimit"`
	GraceEndsAt   *time.Time    `json:"graceEndsAt"`
	Complimentary bool          `json:"complimentary"`
}

// SpendCheck reports whether a projected monthly change is allowed.
type SpendCheck struct {
	Allowed     bool   `json:"allowed"`
	Reason      string `json:"reason,omitempty"`
	MonthToDate int64  `json:"monthToDate"`
	Projected   int64  `json:"projected"`
	SpendLimit  *int64 `json:"spendLimit"`
}

// SaveVerifiedCard records an authorized owner's provider customer and display card together.
func (service *Invoicing) SaveVerifiedCard(ctx context.Context, owner, customer string, card CardSummary, at time.Time) error {
	if !validReference(customer) || !validCardSummary(card) {
		return errors.New("invalid verified billing card")
	}
	if err := service.ensureAccount(ctx, owner, at); err != nil {
		return err
	}
	snapshot, err := json.Marshal(card)
	if err != nil {
		return err
	}
	_, err = service.usage.pool.ExecContext(ctx, `UPDATE db3_billing_invoice_accounts
		SET customer_id=?,card_summary=?,standing=IF(standing='none','active',standing) WHERE owner_id=?`,
		customer, snapshot, owner)
	return err
}

// validCardSummary bounds display-only card fields shared by direct setup and verified events.
func validCardSummary(card CardSummary) bool {
	if !validReference(card.Brand) || utf8.RuneCountInString(card.Brand) > 40 || len(card.Last4) != 4 ||
		card.ExpMonth < 1 || card.ExpMonth > 12 || card.ExpYear < 1 || card.ExpYear > 9999 {
		return false
	}
	for _, digit := range card.Last4 {
		if digit < '0' || digit > '9' {
			return false
		}
	}
	return true
}

// RemoveVerifiedCard clears a matching customer's card while retaining its invoices and standing.
func (service *Invoicing) RemoveVerifiedCard(ctx context.Context, owner, customer string) error {
	if !validReference(owner) || !validReference(customer) {
		return errors.New("billing requires an owner and verified customer")
	}
	_, err := service.usage.pool.ExecContext(ctx, `UPDATE db3_billing_invoice_accounts
		SET card_summary=NULL WHERE owner_id=? AND customer_id=?`, owner, customer)
	return err
}

// SetSpendLimit overrides the allowance for one owner. A nil limit restores the default policy.
func (service *Invoicing) SetSpendLimit(ctx context.Context, owner string, limit *int64, at time.Time) error {
	if limit != nil && (*limit < 0 || *limit > maxSafeAmount) {
		return errors.New("billing spend limit must be a nonnegative minor-unit amount")
	}
	if err := service.ensureAccount(ctx, owner, at); err != nil {
		return err
	}
	_, err := service.usage.pool.ExecContext(ctx, "UPDATE db3_billing_invoice_accounts SET spend_limit=? WHERE owner_id=?", limit, owner)
	return err
}

// Standing returns an owner's payment standing, month-to-date usage and current spend limit.
func (service *Invoicing) Standing(ctx context.Context, owner string, at time.Time) (AccountStanding, error) {
	account, err := service.readStanding(ctx, owner, at)
	if err != nil {
		return account, err
	}
	preview, err := service.usage.Preview(ctx, owner, at)
	account.MonthToDate = preview.Amount
	return account, err
}

// HasBilling checks card presence and standing without reading usage or contacting a provider.
func (service *Invoicing) HasBilling(ctx context.Context, owner string, at time.Time) (bool, error) {
	account, err := service.readStanding(ctx, owner, at)
	if err != nil {
		return false, err
	}
	if account.Complimentary {
		return account.Status != AccountSuspended, nil
	}
	return account.Card != nil && (account.Status == AccountActive || account.Status == AccountPastDue), nil
}

// CheckSpend applies card, standing and projected monthly spend rules, including signed resize deltas.
func (service *Invoicing) CheckSpend(ctx context.Context, owner string, monthly int64, at time.Time) (SpendCheck, error) {
	if monthly < -maxSafeAmount || monthly > maxSafeAmount {
		return SpendCheck{}, errors.New("billing monthly change must be a safe minor-unit amount")
	}
	account, err := service.readStanding(ctx, owner, at)
	if err != nil {
		return SpendCheck{}, err
	}
	at = at.UTC()
	start := time.Date(at.Year(), at.Month(), 1, 0, 0, 0, 0, time.UTC)
	month := Period{Start: start, End: start.AddDate(0, 1, 0)}
	spans, uses, err := service.usage.snapshot(ctx, service.usage.pool, owner, month)
	if err != nil {
		return SpendCheck{}, err
	}
	prices := service.usage.pricing
	forecast, err := prices.Preview(month, spans, uses)
	if err != nil {
		return SpendCheck{}, err
	}
	soFar, err := prices.Preview(Period{Start: start, End: at}, spans, uses)
	if err != nil {
		return SpendCheck{}, err
	}
	projected := forecast.Amount + monthly
	if forecast.Amount == 0 && monthly > 0 {
		projected += prices.fee.Amount
	}
	if projected > maxSafeAmount {
		return SpendCheck{}, errors.New("billing projected spend exceeds the portable integer range")
	}
	check := SpendCheck{MonthToDate: soFar.Amount, Projected: projected, SpendLimit: account.SpendLimit}
	switch {
	case account.Complimentary && account.Status != AccountSuspended:
		check.Allowed, check.SpendLimit = true, nil
	case !account.Complimentary && account.Card == nil:
		check.Reason = "no_card"
	case account.Status == AccountSuspended:
		check.Reason = "suspended"
	case account.SpendLimit != nil && projected > *account.SpendLimit:
		check.Reason = "spend_limit"
	default:
		check.Allowed = true
	}
	return check, nil
}

// readStanding resolves the owner's effective standing and recognizes invoices issued before the account upgrade.
func (service *Invoicing) readStanding(ctx context.Context, owner string, at time.Time) (AccountStanding, error) {
	if !validReference(owner) {
		return AccountStanding{}, errors.New("billing requires a valid owner")
	}
	limit := service.usage.pricing.newAccountSpendLimit
	account := AccountStanding{OwnerID: owner, Status: AccountNone, SpendLimit: &limit}
	var card []byte
	var pastDue, override sql.NullInt64
	var paid bool
	err := service.usage.pool.QueryRowContext(ctx, `SELECT a.standing,a.card_summary,a.past_due_ms,a.spend_limit,a.complimentary,
		(a.first_paid_ms IS NOT NULL OR EXISTS (SELECT 1 FROM db3_billing_invoices i WHERE i.account_id=a.id AND i.paid_ms IS NOT NULL))
		FROM db3_billing_invoice_accounts a WHERE a.owner_id=?`, owner).
		Scan(&account.Status, &card, &pastDue, &override, &account.Complimentary, &paid)
	if errors.Is(err, sql.ErrNoRows) {
		return account, nil
	}
	if err != nil {
		return account, err
	}
	if len(card) > 0 {
		if err := json.Unmarshal(card, &account.Card); err != nil {
			return account, err
		}
	}
	if override.Valid {
		account.SpendLimit = &override.Int64
	} else if paid {
		account.SpendLimit = nil
	}
	account.Status, account.GraceEndsAt = effectiveStanding(account.Status, pastDue, service.usage.pricing.graceDays, at)
	return account, nil
}

// effectiveStanding is shared by provisioning checks and account-bound credit admission.
func effectiveStanding(status AccountStatus, pastDue sql.NullInt64, days int64, at time.Time) (AccountStatus, *time.Time) {
	if status == AccountPastDue && pastDue.Valid && days <= maxSafeAmount/dayMillis {
		end := time.UnixMilli(pastDue.Int64 + days*dayMillis).UTC()
		if end.Year() <= 9999 {
			if !at.Before(end) {
				status = AccountSuspended
			}
			return status, &end
		}
	}
	return status, nil
}

// updateInvoiceStanding runs with the account row locked so a payment cannot clear another unresolved failure.
func updateInvoiceStanding(ctx context.Context, tx *sql.Tx, account string, state InvoiceStatus, at time.Time) error {
	switch state {
	case InvoiceFailed:
		_, err := tx.ExecContext(ctx, `UPDATE db3_billing_invoice_accounts SET standing='past_due',past_due_ms=?
			WHERE id=? AND standing='active'`, at.UnixMilli(), account)
		return err
	case InvoicePaid:
		if _, err := tx.ExecContext(ctx, `UPDATE db3_billing_invoice_accounts SET first_paid_ms=? WHERE id=? AND first_paid_ms IS NULL`,
			at.UnixMilli(), account); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `UPDATE db3_billing_invoice_accounts SET standing='active',past_due_ms=NULL
			WHERE id=? AND standing='past_due'
			AND NOT EXISTS (SELECT 1 FROM db3_billing_invoices WHERE account_id=? AND state='failed')`, account, account)
		return err
	}
	return nil
}
