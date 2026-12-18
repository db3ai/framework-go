package billing

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const stripeSignatureTolerance = 5 * time.Minute

// StripeInvoiceWebhook verifies Stripe snapshots for invoices, saved cards and reversals.
type StripeInvoiceWebhook struct {
	secrets [][]byte
	api     *StripeAPI
}

// NewStripeInvoiceWebhook configures active webhook endpoint secrets, including overlaps during rotation.
func NewStripeInvoiceWebhook(secrets ...string) (*StripeInvoiceWebhook, error) {
	verifier := &StripeInvoiceWebhook{}
	for _, secret := range secrets {
		if secret == "" || secret != strings.TrimSpace(secret) {
			return nil, errors.New("provide nonempty Stripe webhook endpoint secrets")
		}
		verifier.secrets = append(verifier.secrets, []byte(secret))
	}
	if len(verifier.secrets) == 0 {
		return nil, errors.New("provide a Stripe webhook endpoint secret")
	}
	return verifier, nil
}

// WithAPI returns a verifier that can resolve signed events requiring Stripe object lookups.
func (verifier *StripeInvoiceWebhook) WithAPI(api *StripeAPI) *StripeInvoiceWebhook {
	return &StripeInvoiceWebhook{secrets: verifier.secrets, api: api}
}

// VerifyWebhook authenticates and resolves one delivery for callers without a receipt store.
func (verifier *StripeInvoiceWebhook) VerifyWebhook(ctx context.Context, raw []byte, header string, at time.Time) (WebhookEvent, error) {
	delivery, err := verifier.AuthenticateWebhook(raw, header, at)
	if err != nil {
		return WebhookEvent{}, err
	}
	return delivery.Resolve(ctx)
}

// AuthenticateWebhook returns a verified ID before mapping the event or calling Stripe.
func (verifier *StripeInvoiceWebhook) AuthenticateWebhook(raw []byte, header string, at time.Time) (AuthenticatedWebhook, error) {
	if !verifier.verify(raw, header, at) {
		return AuthenticatedWebhook{}, ErrWebhookSignature
	}
	var envelope struct {
		ID   string `json:"id"`
		Type string `json:"type"`
		Data struct {
			Object   json.RawMessage `json:"object"`
			Previous struct {
				InvoiceSettings json.RawMessage `json:"invoice_settings"`
			} `json:"previous_attributes"`
		} `json:"data"`
	}
	if !utf8.Valid(raw) || json.Unmarshal(raw, &envelope) != nil || !validReference(envelope.ID) || !validReference(envelope.Type) {
		return AuthenticatedWebhook{}, ErrWebhookPayload
	}
	event := WebhookEvent{EventID: envelope.ID, Type: "ignored", ProviderType: envelope.Type}
	return AuthenticatedWebhook{EventID: envelope.ID, Resolve: func(ctx context.Context) (WebhookEvent, error) {
		if envelope.Type == "invoice.paid" || envelope.Type == "invoice.payment_failed" {
			return stripeInvoiceEvent(event, envelope.Data.Object)
		}
		if verifier.api == nil {
			return event, nil
		}
		switch envelope.Type {
		case "checkout.session.completed", "customer.updated":
			return verifier.api.cardEvent(ctx, event, envelope.Data.Object, envelope.Data.Previous.InvoiceSettings)
		case "charge.refunded", "charge.dispute.created", "radar.early_fraud_warning.created":
			return verifier.api.reversalEvent(ctx, event, envelope.Data.Object)
		default:
			return event, nil
		}
	}}, nil
}

// stripeInvoiceEvent maps the outcomes available entirely from the signed invoice snapshot.
func stripeInvoiceEvent(event WebhookEvent, object json.RawMessage) (WebhookEvent, error) {
	var invoice struct {
		ID                    string          `json:"id"`
		Customer              json.RawMessage `json:"customer"`
		AmountPaid            int64           `json:"amount_paid"`
		LastFinalizationError struct {
			Message string `json:"message"`
		} `json:"last_finalization_error"`
	}
	if err := json.Unmarshal(object, &invoice); err != nil || !validReference(invoice.ID) {
		return WebhookEvent{}, ErrWebhookPayload
	}
	event.CustomerID, event.ProviderID = stripeID(invoice.Customer), invoice.ID
	if !validReference(event.CustomerID) {
		return WebhookEvent{}, ErrWebhookPayload
	}
	if event.ProviderType == "invoice.paid" {
		event.Type, event.Amount = "charge.paid", &invoice.AmountPaid
	} else {
		event.Type, event.Reason = "charge.failed", invoice.LastFinalizationError.Message
		if event.Reason == "" {
			event.Reason = "payment failed"
		}
	}
	event.ProviderType = ""
	return event, nil
}

// verify authenticates Stripe's timestamp and raw payload against any active v1 signature.
func (verifier *StripeInvoiceWebhook) verify(raw []byte, header string, at time.Time) bool {
	var timestamp string
	var signatures [][]byte
	for entry := range strings.SplitSeq(header, ",") {
		name, value, ok := strings.Cut(strings.TrimSpace(entry), "=")
		if !ok {
			continue
		}
		switch name {
		case "t":
			if timestamp != "" || value == "" {
				return false
			}
			timestamp = value
		case "v1":
			if len(value) == sha256.Size*2 {
				if decoded, err := hex.DecodeString(value); err == nil {
					signatures = append(signatures, decoded)
				}
			}
		}
	}
	unix, err := strconv.ParseUint(timestamp, 10, 63)
	now := at.Unix()
	tolerance := int64(stripeSignatureTolerance / time.Second)
	if err != nil || int64(unix) < now-tolerance || int64(unix) > now+tolerance {
		return false
	}
	for _, secret := range verifier.secrets {
		mac := hmac.New(sha256.New, secret)
		mac.Write([]byte(timestamp + "."))
		mac.Write(raw)
		digest := mac.Sum(nil)
		for _, candidate := range signatures {
			if hmac.Equal(digest, candidate) {
				return true
			}
		}
	}
	return false
}

// stripeID accepts either the ordinary Stripe reference or an expanded snapshot object.
func stripeID(raw json.RawMessage) string {
	var reference string
	if json.Unmarshal(raw, &reference) == nil {
		return reference
	}
	var expanded struct {
		ID string `json:"id"`
	}
	if json.Unmarshal(raw, &expanded) == nil {
		return expanded.ID
	}
	return ""
}
