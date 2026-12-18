package billing

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"
)

// ErrWebhookSignature means the provider could not authenticate the delivery's raw bytes.
var ErrWebhookSignature = errors.New("billing webhook signature did not verify")

// ErrWebhookPayload means a verified delivery did not contain a supported event shape.
var ErrWebhookPayload = errors.New("invalid billing webhook event")

// ErrWebhookAwaitingInvoice means an event arrived before its invoice reference was saved.
var ErrWebhookAwaitingInvoice = errors.New("billing webhook is waiting for the invoice reference")

// VerifiedCard carries the display card and private provider identity used by billing.
type VerifiedCard struct {
	CardSummary
	Fingerprint string  `json:"fingerprint,omitempty"`
	Country     *string `json:"country"`
}

// WebhookEvent is a normalized provider event. It contains the billing fields needed for replay.
type WebhookEvent struct {
	EventID      string            `json:"eventId"`
	Type         string            `json:"type"`
	CustomerID   string            `json:"customerId"`
	ProviderID   string            `json:"providerId,omitempty"`
	ProviderType string            `json:"providerType,omitempty"`
	Reason       string            `json:"reason,omitempty"`
	Amount       *int64            `json:"amount,omitempty"`
	Card         *VerifiedCard     `json:"card,omitempty"`
	CheckoutID   string            `json:"checkoutId,omitempty"`
	Purchase     *CheckoutPurchase `json:"purchase,omitempty"`
	BonusCredits *uint32           `json:"bonusCredits,omitempty"`
}

// WebhookVerifier authenticates raw delivery bytes and maps the provider's event.
// Provider lookups take place here, before the framework begins a transaction.
type WebhookVerifier interface {
	VerifyWebhook(context.Context, []byte, string, time.Time) (WebhookEvent, error)
}

// AuthenticatedWebhook carries a verified ID and resolves data only when the receipt is new.
type AuthenticatedWebhook struct {
	EventID string
	Resolve func(context.Context) (WebhookEvent, error)
}

// WebhookAuthenticator optionally splits authentication from provider lookups so redelivery can reuse a saved receipt.
type WebhookAuthenticator interface {
	AuthenticateWebhook([]byte, string, time.Time) (AuthenticatedWebhook, error)
}

// HandleWebhook authenticates first, durably saves the normalized event and applies its local effects.
func (service *Invoicing) HandleWebhook(ctx context.Context, verifier WebhookVerifier, raw []byte, signature string, at time.Time) error {
	if verifier == nil {
		return errors.New("billing webhook verifier is required")
	}
	if authenticator, ok := verifier.(WebhookAuthenticator); ok {
		delivery, err := authenticator.AuthenticateWebhook(raw, signature, at)
		if err != nil {
			return err
		}
		return service.applyAuthenticatedWebhook(ctx, delivery, at)
	}
	event, err := verifier.VerifyWebhook(ctx, raw, signature, at)
	if err != nil {
		return err
	}
	return service.saveWebhook(ctx, event, at)
}

// applyAuthenticatedWebhook avoids provider requests for deliveries that already have a verified receipt.
func (service *Invoicing) applyAuthenticatedWebhook(ctx context.Context, delivery AuthenticatedWebhook, at time.Time) error {
	if !validReference(delivery.EventID) || delivery.Resolve == nil {
		return ErrWebhookPayload
	}
	var processed sql.NullInt64
	err := service.usage.pool.QueryRowContext(ctx, "SELECT processed_ms FROM db3_billing_events WHERE event_id=?", delivery.EventID).Scan(&processed)
	if err == nil {
		if processed.Valid {
			return nil
		}
		return service.ReplayWebhook(ctx, delivery.EventID, at)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	event, err := delivery.Resolve(ctx)
	if err != nil {
		return err
	}
	if event.EventID != delivery.EventID {
		return ErrWebhookPayload
	}
	return service.saveWebhook(ctx, event, at)
}

// saveWebhook persists the first normalized event and applies it through the replay transaction.
func (service *Invoicing) saveWebhook(ctx context.Context, event WebhookEvent, at time.Time) error {
	if err := validateWebhookEvent(event); err != nil {
		return err
	}
	payload, err := json.Marshal(event)
	if err != nil {
		return err
	}
	if _, err := service.usage.pool.ExecContext(ctx, `INSERT INTO db3_billing_events(event_id,event_type,event_payload,received_ms)
		VALUES (?,?,?,?) ON DUPLICATE KEY UPDATE event_id=event_id`, event.EventID, event.Type, payload, at.UnixMilli()); err != nil {
		return err
	}
	return service.ReplayWebhook(ctx, event.EventID, at)
}

// ReplayWebhook retries a previously verified event by its saved ID.
func (service *Invoicing) ReplayWebhook(ctx context.Context, eventID string, at time.Time) error {
	if !validReference(eventID) {
		return ErrWebhookPayload
	}
	err := service.applySavedWebhook(ctx, eventID, at)
	if err == nil {
		return nil
	}
	reason := "apply_failed"
	if errors.Is(err, ErrWebhookAwaitingInvoice) {
		reason = "invoice_unbound"
	}
	_, report := service.usage.pool.ExecContext(ctx, `UPDATE db3_billing_events SET last_error=?
		WHERE event_id=? AND processed_ms IS NULL`, reason, eventID)
	return errors.Join(err, report)
}

// applySavedWebhook locks the receipt so local changes and its processed timestamp commit together.
func (service *Invoicing) applySavedWebhook(ctx context.Context, eventID string, at time.Time) error {
	// A failed account update must leave the verified receipt available for redelivery.
	tx, err := service.usage.pool.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var payload []byte
	var processed sql.NullInt64
	if err := tx.QueryRowContext(ctx, `SELECT event_payload,processed_ms FROM db3_billing_events
		WHERE event_id=? FOR UPDATE`, eventID).Scan(&payload, &processed); err != nil {
		return err
	}
	if processed.Valid {
		return nil
	}
	var event WebhookEvent
	if err := json.Unmarshal(payload, &event); err != nil {
		return err
	}
	if err := service.applyWebhookEvent(ctx, tx, event, at); err != nil {
		return err
	}
	if event.Type == "checkout.paid" && event.Purchase.Plan != "" {
		return service.notifyPaidPlan(ctx, tx, event, at)
	}
	if _, err := tx.ExecContext(ctx, "UPDATE db3_billing_events SET processed_ms=?,last_error=NULL WHERE event_id=?", at.UnixMilli(), eventID); err != nil {
		return err
	}
	return tx.Commit()
}

// applyWebhookEvent uses the customer's account lock and the exact provider reference before changing billing state.
func (service *Invoicing) applyWebhookEvent(ctx context.Context, tx *sql.Tx, event WebhookEvent, at time.Time) error {
	if event.Type == "ignored" {
		return nil
	}
	var account, owner string
	err := tx.QueryRowContext(ctx, "SELECT id,owner_id FROM db3_billing_invoice_accounts WHERE customer_id=? FOR UPDATE", event.CustomerID).Scan(&account, &owner)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	switch event.Type {
	case "checkout.paid":
		if event.Purchase.Plan != "" {
			return service.applyPaidPlan(ctx, tx, account, owner, event, at)
		}
		return service.applyPackPurchase(ctx, tx, account, owner, event, at)
	case "card.saved":
		return storeWebhookCard(ctx, tx, account, event.Card)
	case "card.removed":
		_, err := tx.ExecContext(ctx, "UPDATE db3_billing_invoice_accounts SET card_summary=NULL WHERE id=?", account)
		return err
	}
	if event.Type == "charge.paid" || event.Type == "charge.failed" {
		var purchase string
		err := tx.QueryRowContext(ctx, `SELECT id FROM db3_billing_credit_purchases
			WHERE account_id=? AND customer_id=? AND provider_id=? FOR UPDATE`,
			account, event.CustomerID, event.ProviderID).Scan(&purchase)
		if err == nil {
			status := InvoicePaid
			if event.Type == "charge.failed" {
				status = InvoiceFailed
			}
			_, err = storePackPayment(ctx, tx, owner, purchase, InvoicePayment{ProviderID: event.ProviderID, Status: status}, at)
			return err
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
	}
	if isPackReversal(event.Type) {
		handled, err := applyPackReversal(ctx, tx, account, owner, event, at)
		if handled || err != nil {
			return err
		}
	}
	var invoice string
	err = tx.QueryRowContext(ctx, `SELECT id FROM db3_billing_invoices WHERE account_id=? AND routed_customer_id=? AND provider_id=? FOR UPDATE`,
		account, event.CustomerID, event.ProviderID).Scan(&invoice)
	if errors.Is(err, sql.ErrNoRows) {
		// If collection has an unresolved response for this customer, retain the event until the provider reference is bound.
		var unbound bool
		err = tx.QueryRowContext(ctx, `SELECT
			EXISTS(SELECT 1 FROM db3_billing_invoices WHERE account_id=? AND routed_customer_id=? AND state='pending' AND provider_id IS NULL)
			OR EXISTS(SELECT 1 FROM db3_billing_credit_purchases WHERE account_id=? AND customer_id=? AND state='pending' AND provider_id IS NULL)`,
			account, event.CustomerID, account, event.CustomerID).Scan(&unbound)
		if err != nil {
			return err
		}
		if unbound {
			return ErrWebhookAwaitingInvoice
		}
		return nil
	}
	if err != nil {
		return err
	}
	switch event.Type {
	case "charge.paid":
		return storeInvoiceOutcome(ctx, tx, account, invoice, InvoicePayment{ProviderID: event.ProviderID, Status: InvoicePaid}, at)
	case "charge.failed":
		return storeInvoiceOutcome(ctx, tx, account, invoice, InvoicePayment{ProviderID: event.ProviderID, Status: InvoiceFailed}, at)
	case "charge.refunded":
		return storeInvoiceAdjustment(ctx, tx, account, invoice, InvoiceRefunded, "")
	case "charge.disputed":
		return storeInvoiceAdjustment(ctx, tx, account, invoice, InvoiceDisputed, "dispute")
	case "charge.fraud_warning":
		return storeInvoiceAdjustment(ctx, tx, account, invoice, InvoiceDisputed, "fraud_warning")
	}
	return ErrWebhookPayload
}

// validateWebhookEvent prevents malformed provider results from entering the permanent receipt store.
func validateWebhookEvent(event WebhookEvent) error {
	if !validReference(event.EventID) || event.Type != "ignored" && !validReference(event.CustomerID) {
		return ErrWebhookPayload
	}
	switch event.Type {
	case "ignored":
		if validReference(event.ProviderType) {
			return nil
		}
	case "card.removed":
		return nil
	case "card.saved":
		if event.Card != nil && validWebhookCard(*event.Card) {
			return nil
		}
	case "checkout.paid":
		if validReference(event.CheckoutID) && validReference(event.ProviderID) && event.Amount != nil &&
			*event.Amount >= 0 && *event.Amount <= maxSafeAmount && validCheckoutPurchase(event.Purchase) &&
			(event.Card == nil || validWebhookCard(*event.Card)) {
			return nil
		}
	case "charge.paid", "charge.failed", "charge.refunded", "charge.disputed", "charge.fraud_warning":
		if validReference(event.ProviderID) && (event.Amount == nil || *event.Amount >= 0 && *event.Amount <= maxSafeAmount) {
			return nil
		}
	}
	return ErrWebhookPayload
}

// validCheckoutPurchase verifies that a receipt identifies exactly one supported purchase.
func validCheckoutPurchase(purchase *CheckoutPurchase) bool {
	if purchase == nil {
		return false
	}
	if purchase.Plan != "" {
		return purchase.CreditPackPurchase == nil && validPlanKey(purchase.Plan)
	}
	return purchase.CreditPackPurchase != nil && validPackPurchase(*purchase.CreditPackPurchase)
}

// validWebhookCard bounds the display and provider identity fields saved from a signed event.
func validWebhookCard(card VerifiedCard) bool {
	return validCardSummary(card.CardSummary) && (card.Fingerprint == "" || validReference(card.Fingerprint)) &&
		(card.Country == nil || len(*card.Country) == 2)
}

// storeWebhookCard updates display and standing together under the receipt transaction's account lock.
func storeWebhookCard(ctx context.Context, tx *sql.Tx, account string, card *VerifiedCard) error {
	data, err := json.Marshal(card)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE db3_billing_invoice_accounts SET card_summary=?,
		standing=IF(standing='none','active',standing) WHERE id=?`, data, account)
	return err
}
