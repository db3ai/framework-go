package billing

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"time"

	"github.com/db3ai/framework-go/db"
)

// BillingCustomer is the provider request for a customer's stable account identity.
type BillingCustomer struct {
	AccountID      string
	Name           string
	Email          string
	IdempotencyKey string
}

// CardSetup is a provider request for a hosted card setup session.
type CardSetup struct {
	CustomerID     string
	ReturnURL      string
	IdempotencyKey string
}

// CardSetupOptions identifies the authorized owner and application return location.
type CardSetupOptions struct {
	OwnerID   string
	Name      string
	Email     string
	ReturnURL string
}

// HostedBillingProvider adds customer creation and hosted pages to the invoice adapter.
type HostedBillingProvider interface {
	CreateCustomer(context.Context, BillingCustomer) (string, error)
	CardSetupURL(context.Context, CardSetup) (string, error)
	PortalURL(context.Context, string, string) (string, error)
}

// CardSetupURL binds one provider customer and opens setup for the authorized billing owner.
func (service *Invoicing) CardSetupURL(ctx context.Context, input CardSetupOptions, at time.Time) (string, error) {
	provider, ok := service.provider.(HostedBillingProvider)
	if !ok {
		return "", errors.New("hosted billing provider is not configured")
	}
	if !validBillingURL(input.ReturnURL) {
		return "", errors.New("provide an HTTP or HTTPS billing return URL")
	}
	customer, risk, err := service.ensureCustomer(ctx, provider, input, at)
	if err != nil {
		return "", err
	}
	id, err := db.NewID()
	if err != nil {
		return "", err
	}
	return provider.CardSetupURL(ctx, CardSetup{CustomerID: customer, ReturnURL: input.ReturnURL,
		IdempotencyKey: "card-setup:" + risk.AccountID + ":" + id})
}

// PortalURL opens provider billing settings for an owner with an already linked customer.
func (service *Invoicing) PortalURL(ctx context.Context, owner, returnURL string) (string, error) {
	provider, ok := service.provider.(HostedBillingProvider)
	if !ok {
		return "", errors.New("hosted billing provider is not configured")
	}
	if !validReference(owner) || !validBillingURL(returnURL) {
		return "", errors.New("provide a billed owner and a billing return URL")
	}
	var customer sql.NullString
	err := service.usage.pool.QueryRowContext(ctx, "SELECT customer_id FROM db3_billing_invoice_accounts WHERE owner_id=?", owner).Scan(&customer)
	if errors.Is(err, sql.ErrNoRows) || err == nil && !customer.Valid {
		return "", errors.New("billing customer is not set up")
	}
	if err != nil {
		return "", err
	}
	return provider.PortalURL(ctx, customer.String, returnURL)
}

// ensureCustomer keeps provider work outside SQL and binds the first verified customer once per account.
func (service *Invoicing) ensureCustomer(ctx context.Context, provider HostedBillingProvider, input CardSetupOptions, at time.Time) (string, InvoiceRisk, error) {
	var risk InvoiceRisk
	if err := service.ensureAccount(ctx, input.OwnerID, at); err != nil {
		return "", risk, err
	}
	var customer sql.NullString
	var createdMS int64
	if err := service.usage.pool.QueryRowContext(ctx, "SELECT id,customer_id,created_ms FROM db3_billing_invoice_accounts WHERE owner_id=?", input.OwnerID).Scan(&risk.AccountID, &customer, &createdMS); err != nil {
		return "", risk, err
	}
	risk.AccountCreatedAt = time.UnixMilli(createdMS).UTC()
	if customer.Valid {
		return customer.String, risk, nil
	}
	created, err := provider.CreateCustomer(ctx, BillingCustomer{AccountID: risk.AccountID, Name: input.Name,
		Email: input.Email, IdempotencyKey: "customer:" + risk.AccountID})
	if err != nil {
		return "", risk, err
	}
	if !validReference(created) {
		return "", risk, errors.New("invalid provider customer reference")
	}
	if _, err := service.usage.pool.ExecContext(ctx, "UPDATE db3_billing_invoice_accounts SET customer_id=? WHERE id=? AND customer_id IS NULL", created, risk.AccountID); err != nil {
		return "", risk, err
	}
	var saved string
	err = service.usage.pool.QueryRowContext(ctx, "SELECT customer_id FROM db3_billing_invoice_accounts WHERE id=?", risk.AccountID).Scan(&saved)
	return saved, risk, err
}

// validBillingURL accepts a server-selected web URL without user credentials.
func validBillingURL(raw string) bool {
	value, err := url.Parse(raw)
	return err == nil && value.Hostname() != "" && value.User == nil && len(raw) <= 2048 &&
		(value.Scheme == "https" || value.Scheme == "http")
}
