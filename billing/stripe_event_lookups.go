package billing

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/url"
)

// cardEvent resolves saved cards from setup sessions or changes to the customer's default.
func (api *StripeAPI) cardEvent(ctx context.Context, event WebhookEvent, object, previous json.RawMessage) (WebhookEvent, error) {
	if event.ProviderType == "checkout.session.completed" {
		return api.setupEvent(ctx, event, object)
	}
	if len(previous) == 0 || string(previous) == "null" {
		return event, nil
	}
	var customer struct {
		ID              string `json:"id"`
		InvoiceSettings struct {
			DefaultMethod json.RawMessage `json:"default_payment_method"`
		} `json:"invoice_settings"`
	}
	if json.Unmarshal(object, &customer) != nil || !validReference(customer.ID) {
		return WebhookEvent{}, ErrWebhookPayload
	}
	method := stripeID(customer.InvoiceSettings.DefaultMethod)
	if method == "" {
		event.Type, event.CustomerID, event.ProviderType = "card.removed", customer.ID, ""
		return event, nil
	}
	return api.savedCard(ctx, event, customer.ID, method)
}

// setupEvent gets the verified setup intent and makes its card the default once per intent.
func (api *StripeAPI) setupEvent(ctx context.Context, event WebhookEvent, object json.RawMessage) (WebhookEvent, error) {
	var session struct {
		ID          string            `json:"id"`
		Mode        string            `json:"mode"`
		Customer    json.RawMessage   `json:"customer"`
		SetupIntent json.RawMessage   `json:"setup_intent"`
		Metadata    map[string]string `json:"metadata"`
	}
	if json.Unmarshal(object, &session) != nil {
		return WebhookEvent{}, ErrWebhookPayload
	}
	customer, intent := stripeID(session.Customer), stripeID(session.SetupIntent)
	if session.Mode == "payment" && (session.Metadata["db3_credits"] != "" || session.Metadata["db3_plan"] != "") {
		return api.paymentCheckoutEvent(ctx, event, session.ID, customer, session.Metadata["db3_plan"])
	}
	if session.Mode != "setup" || customer == "" || intent == "" {
		return event, nil
	}
	if !validStripeResource(customer) || !validStripeResource(intent) {
		return WebhookEvent{}, ErrWebhookPayload
	}
	var setup struct {
		Method json.RawMessage `json:"payment_method"`
	}
	if err := api.request(ctx, http.MethodGet, "setup_intents/"+url.PathEscape(intent), nil, "", &setup); err != nil {
		return WebhookEvent{}, err
	}
	method := stripeID(setup.Method)
	if method == "" {
		return event, nil
	}
	mapped, err := api.savedCard(ctx, event, customer, method)
	if err != nil {
		return WebhookEvent{}, err
	}
	form := url.Values{"invoice_settings[default_payment_method]": {method}}
	digest := sha256.Sum256([]byte(intent))
	if err := api.request(ctx, http.MethodPost, "customers/"+url.PathEscape(customer), form, "db3:setup:"+hex.EncodeToString(digest[:]), &struct{}{}); err != nil {
		return WebhookEvent{}, err
	}
	return mapped, nil
}

// savedCard retrieves Stripe's display fields and the private identity used in billing records.
func (api *StripeAPI) savedCard(ctx context.Context, event WebhookEvent, customer, method string) (WebhookEvent, error) {
	if !validStripeResource(method) {
		return WebhookEvent{}, ErrWebhookPayload
	}
	var result struct {
		ID   string `json:"id"`
		Card *struct {
			Brand       string  `json:"brand"`
			Last4       string  `json:"last4"`
			ExpMonth    uint32  `json:"exp_month"`
			ExpYear     uint32  `json:"exp_year"`
			Fingerprint string  `json:"fingerprint"`
			Country     *string `json:"country"`
		} `json:"card"`
	}
	if err := api.request(ctx, http.MethodGet, "payment_methods/"+url.PathEscape(method), nil, "", &result); err != nil {
		return WebhookEvent{}, err
	}
	if result.Card == nil || result.ID != method {
		return WebhookEvent{}, ErrStripeAPI
	}
	card := result.Card
	fingerprint := card.Fingerprint
	if fingerprint == "" {
		fingerprint = result.ID
	}
	event.Type, event.CustomerID, event.ProviderType = "card.saved", customer, ""
	event.Card = &VerifiedCard{
		CardSummary: CardSummary{Brand: card.Brand, Last4: card.Last4, ExpMonth: card.ExpMonth, ExpYear: card.ExpYear},
		Fingerprint: fingerprint, Country: card.Country,
	}
	return event, nil
}

type stripeChargeSnapshot struct {
	Customer      json.RawMessage `json:"customer"`
	PaymentIntent json.RawMessage `json:"payment_intent"`
	Refunded      *int64          `json:"amount_refunded"`
}

// reversalEvent resolves refunded, disputed or flagged charges to the invoice they paid.
func (api *StripeAPI) reversalEvent(ctx context.Context, event WebhookEvent, object json.RawMessage) (WebhookEvent, error) {
	var charge stripeChargeSnapshot
	kind := "charge.refunded"
	var amount *int64
	if event.ProviderType == "charge.refunded" {
		if json.Unmarshal(object, &charge) != nil {
			return WebhookEvent{}, ErrWebhookPayload
		}
		amount = charge.Refunded
	} else {
		var reversal struct {
			Charge json.RawMessage `json:"charge"`
			Amount *int64          `json:"amount"`
		}
		if json.Unmarshal(object, &reversal) != nil {
			return WebhookEvent{}, ErrWebhookPayload
		}
		reference := stripeID(reversal.Charge)
		if !validStripeResource(reference) {
			return WebhookEvent{}, ErrWebhookPayload
		}
		if err := api.request(ctx, http.MethodGet, "charges/"+url.PathEscape(reference), nil, "", &charge); err != nil {
			return WebhookEvent{}, err
		}
		kind = "charge.fraud_warning"
		if event.ProviderType == "charge.dispute.created" {
			kind, amount = "charge.disputed", reversal.Amount
		}
	}
	customer, intent := stripeID(charge.Customer), stripeID(charge.PaymentIntent)
	if customer == "" || intent == "" {
		return event, nil
	}
	if !validReference(customer) || !validReference(intent) || kind != "charge.fraud_warning" && amount == nil {
		return WebhookEvent{}, ErrWebhookPayload
	}
	form := url.Values{"payment[type]": {"payment_intent"}, "payment[payment_intent]": {intent}, "limit": {"1"}}
	var payments struct {
		Data []struct {
			Invoice json.RawMessage `json:"invoice"`
		} `json:"data"`
	}
	if err := api.request(ctx, http.MethodGet, "invoice_payments", form, "", &payments); err != nil {
		return WebhookEvent{}, err
	}
	if payments.Data == nil {
		return WebhookEvent{}, ErrStripeAPI
	}
	if len(payments.Data) == 0 {
		return event, nil
	}
	invoiced := stripeID(payments.Data[0].Invoice)
	if !validReference(invoiced) {
		return WebhookEvent{}, ErrStripeAPI
	}
	event.Type, event.CustomerID, event.ProviderType, event.ProviderID, event.Amount = kind, customer, "", invoiced, amount
	return event, nil
}
