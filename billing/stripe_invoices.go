package billing

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
)

// stripeInvoice is the portion of the Stripe invoice used during collection and recovery.
type stripeInvoice struct {
	ID       string          `json:"id"`
	Status   string          `json:"status"`
	Customer json.RawMessage `json:"customer"`
	Currency string          `json:"currency"`
	PayURL   string          `json:"hosted_invoice_url"`
}

// ChargeInvoice assembles one Stripe invoice and pays that same invoice off-session on every retry.
func (api *StripeAPI) ChargeInvoice(ctx context.Context, charge InvoiceCharge) (InvoicePayment, error) {
	if !validStripeResource(charge.CustomerID) || charge.IdempotencyKey == "" || len(charge.Lines) == 0 || len(charge.Lines) > 250 {
		return InvoicePayment{}, errors.New("invalid Stripe invoice inputs")
	}
	invoice, err := api.openInvoice(ctx, charge)
	if err != nil {
		return InvoicePayment{}, err
	}
	if invoice.Status == "draft" {
		invoice, err = api.finalizeInvoice(ctx, charge, invoice.ID)
		if err != nil {
			return InvoicePayment{}, err
		}
	}
	return api.payInvoice(ctx, invoice, charge.IdempotencyKey)
}

// openInvoice uses a bound provider reference or records a new automatic-charge draft before touching its items.
func (api *StripeAPI) openInvoice(ctx context.Context, charge InvoiceCharge) (stripeInvoice, error) {
	var invoice stripeInvoice
	if charge.ProviderID != "" {
		if !validStripeResource(charge.ProviderID) {
			return invoice, errors.New("invalid bound Stripe invoice reference")
		}
		if err := api.request(ctx, http.MethodGet, "invoices/"+url.PathEscape(charge.ProviderID), nil, "", &invoice); err != nil {
			return invoice, err
		}
		if invoice.ID != charge.ProviderID || stripeID(invoice.Customer) != charge.CustomerID || invoice.Currency != charge.Currency {
			return invoice, errors.New("Stripe invoice does not match the saved customer or currency")
		}
		return invoice, nil
	}
	form := url.Values{"customer": {charge.CustomerID}, "currency": {charge.Currency}, "description": {charge.Description},
		"collection_method": {"charge_automatically"}, "auto_advance": {"false"}, "pending_invoice_items_behavior": {"exclude"},
		"metadata[db3_account_id]":         {charge.Risk.AccountID},
		"metadata[db3_account_created_at]": {charge.Risk.AccountCreatedAt.UTC().Format("2006-01-02T15:04:05.000Z")}}
	if err := api.request(ctx, http.MethodPost, "invoices", form, charge.IdempotencyKey+":create", &invoice); err != nil {
		return invoice, err
	}
	if !validStripeResource(invoice.ID) || invoice.Status != "draft" || stripeID(invoice.Customer) != charge.CustomerID || invoice.Currency != charge.Currency {
		return invoice, ErrStripeAPI
	}
	if charge.BindDraft != nil {
		if err := charge.BindDraft(ctx, invoice.ID); err != nil {
			return invoice, err
		}
	}
	return invoice, nil
}

// finalizeInvoice attaches each frozen line once, reconciling previously attached items when resuming a draft.
func (api *StripeAPI) finalizeInvoice(ctx context.Context, charge InvoiceCharge, invoiceID string) (stripeInvoice, error) {
	var invoice stripeInvoice
	var attached map[int]bool
	if charge.ProviderID != "" {
		var err error
		attached, err = api.listInvoiceItems(ctx, charge, invoiceID)
		if err != nil {
			return invoice, err
		}
	}
	for index, line := range charge.Lines {
		if attached[index] {
			continue
		}
		sequence := strconv.Itoa(index)
		form := url.Values{"customer": {charge.CustomerID}, "invoice": {invoiceID}, "currency": {charge.Currency},
			"amount": {strconv.FormatInt(line.Amount, 10)}, "description": {stripeLineText(line)}, "metadata[db3_line_index]": {sequence}}
		if err := api.request(ctx, http.MethodPost, "invoiceitems", form, charge.IdempotencyKey+":item:"+sequence, &struct{}{}); err != nil {
			return invoice, err
		}
	}
	if err := api.request(ctx, http.MethodPost, "invoices/"+url.PathEscape(invoiceID)+"/finalize", nil, charge.IdempotencyKey+":finalize", &invoice); err != nil {
		return invoice, err
	}
	if invoice.ID != invoiceID {
		return invoice, ErrStripeAPI
	}
	return invoice, nil
}

// listInvoiceItems checks persisted item identity and values before resuming a bound draft.
func (api *StripeAPI) listInvoiceItems(ctx context.Context, charge InvoiceCharge, invoiceID string) (map[int]bool, error) {
	found := make(map[int]bool)
	query := url.Values{"invoice": {invoiceID}, "limit": {"100"}}
	for {
		var page struct {
			Data []struct {
				ID          string            `json:"id"`
				Currency    string            `json:"currency"`
				Description string            `json:"description"`
				Amount      int64             `json:"amount"`
				Metadata    map[string]string `json:"metadata"`
			} `json:"data"`
			HasMore bool `json:"has_more"`
		}
		if err := api.request(ctx, http.MethodGet, "invoiceitems", query, "", &page); err != nil {
			return nil, err
		}
		if page.Data == nil || page.HasMore && len(page.Data) == 0 {
			return nil, ErrStripeAPI
		}
		for _, item := range page.Data {
			number, err := strconv.Atoi(item.Metadata["db3_line_index"])
			if err != nil || number < 0 || number >= len(charge.Lines) || found[number] {
				return nil, errors.New("Stripe draft items do not match the saved invoice")
			}
			line := charge.Lines[number]
			if item.Currency != charge.Currency || item.Amount != line.Amount || item.Description != stripeLineText(line) {
				return nil, errors.New("Stripe draft items do not match the saved invoice")
			}
			found[number] = true
		}
		if !page.HasMore {
			return found, nil
		}
		cursor := page.Data[len(page.Data)-1].ID
		if !validStripeResource(cursor) || cursor == query.Get("starting_after") {
			return nil, ErrStripeAPI
		}
		query.Set("starting_after", cursor)
	}
}

// payInvoice preserves paid and terminal outcomes and distinguishes card refusal from uncertain transport errors.
func (api *StripeAPI) payInvoice(ctx context.Context, invoice stripeInvoice, key string) (InvoicePayment, error) {
	result := InvoicePayment{ProviderID: invoice.ID, PayURL: invoice.PayURL}
	switch invoice.Status {
	case "paid":
		result.Status = InvoicePaid
		return result, nil
	case "void", "uncollectible":
		result.Status = InvoiceFailed
		return result, nil
	case "open":
	default:
		return InvoicePayment{}, ErrStripeAPI
	}
	var paid stripeInvoice
	err := api.request(ctx, http.MethodPost, "invoices/"+url.PathEscape(invoice.ID)+"/pay",
		url.Values{"off_session": {"true"}}, key+":pay", &paid)
	switch {
	case errors.Is(err, errStripeAuthentication):
		result.Status = InvoicePending
	case errors.Is(err, errStripeDecline):
		result.Status = InvoiceFailed
	case err != nil:
		return InvoicePayment{}, err
	case paid.ID != invoice.ID:
		return InvoicePayment{}, ErrStripeAPI
	case paid.Status == "paid":
		result.Status = InvoicePaid
	case paid.Status == "open":
		result.Status = InvoicePending
		if paid.PayURL != "" {
			result.PayURL = paid.PayURL
		}
	default:
		return InvoicePayment{}, ErrStripeAPI
	}
	return result, nil
}

// stripeLineText formats the receipt line using the shared quantity and unit vocabulary.
func stripeLineText(line InvoiceLine) string {
	if line.Unit == "pack" && line.Quantity == 1 {
		return line.Label
	}
	unit := line.Unit
	if line.Quantity != 1 {
		unit += "s"
	}
	return fmt.Sprintf("%s · %d %s", line.Label, line.Quantity, unit)
}
