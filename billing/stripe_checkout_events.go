package billing

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// stripeCheckoutSnapshot carries the fulfilled purchase and its expanded Stripe references.
type stripeCheckoutSnapshot struct {
	ID            string            `json:"id"`
	Mode          string            `json:"mode"`
	Status        string            `json:"status"`
	PaymentStatus string            `json:"payment_status"`
	Customer      json.RawMessage   `json:"customer"`
	Invoice       json.RawMessage   `json:"invoice"`
	Amount        *int64            `json:"amount_total"`
	Intent        json.RawMessage   `json:"payment_intent"`
	Metadata      map[string]string `json:"metadata"`
	Discounts     []struct {
		Coupon    json.RawMessage `json:"coupon"`
		Promotion json.RawMessage `json:"promotion_code"`
	} `json:"discounts"`
}

// paymentCheckoutEvent resolves a completed plan or pack, including no-cost purchases.
func (api *StripeAPI) paymentCheckoutEvent(ctx context.Context, event WebhookEvent, checkoutID, signedCustomer, signedPlan string) (WebhookEvent, error) {
	if !validStripeResource(checkoutID) {
		return WebhookEvent{}, ErrWebhookPayload
	}
	query := url.Values{"expand[0]": {"payment_intent"}, "expand[1]": {"discounts.coupon"}, "expand[2]": {"discounts.promotion_code"}}
	var session stripeCheckoutSnapshot
	if err := api.request(ctx, http.MethodGet, "checkout/sessions/"+url.PathEscape(checkoutID), query, "", &session); err != nil {
		return WebhookEvent{}, err
	}
	customer := stripeID(session.Customer)
	if session.ID != checkoutID || session.Mode != "payment" || signedCustomer != "" && customer != signedCustomer {
		return WebhookEvent{}, ErrStripeAPI
	}
	if session.Status != "complete" || session.PaymentStatus != "paid" && session.PaymentStatus != "no_payment_required" {
		return event, nil
	}
	if session.Amount == nil || *session.Amount < 0 || *session.Amount > maxSafeAmount ||
		session.PaymentStatus == "no_payment_required" && *session.Amount != 0 || !validStripeResource(customer) {
		return WebhookEvent{}, ErrStripeAPI
	}
	providerID := stripeID(session.Invoice)
	if providerID == "" {
		if *session.Amount != 0 {
			return WebhookEvent{}, ErrStripeAPI
		}
		providerID = "checkout:" + checkoutID
	}
	purchase, err := checkoutPurchase(session.Metadata, signedPlan)
	if err != nil {
		return WebhookEvent{}, err
	}
	var bonus uint32
	for _, discount := range session.Discounts {
		ref := discount.Coupon
		if stripeID(ref) == "" {
			var promotion struct {
				Promotion struct {
					Coupon json.RawMessage `json:"coupon"`
				} `json:"promotion"`
			}
			if json.Unmarshal(discount.Promotion, &promotion) == nil {
				ref = promotion.Promotion.Coupon
			}
		}
		quantity, err := api.couponCredits(ctx, ref)
		if err != nil {
			return WebhookEvent{}, err
		}
		if quantity > math.MaxUint32-bonus {
			return WebhookEvent{}, ErrWebhookPayload
		}
		bonus += quantity
	}
	var card *VerifiedCard
	var intent struct {
		Method json.RawMessage `json:"payment_method"`
	}
	if json.Unmarshal(session.Intent, &intent) == nil && stripeID(intent.Method) != "" {
		method := stripeID(intent.Method)
		resolved, err := api.savedCard(ctx, event, customer, method)
		if err != nil {
			return WebhookEvent{}, err
		}
		card = resolved.Card
		digest := sha256.Sum256([]byte(checkoutID))
		if err := api.request(ctx, http.MethodPost, "customers/"+url.PathEscape(customer),
			url.Values{"invoice_settings[default_payment_method]": {method}}, "db3:checkout:"+hex.EncodeToString(digest[:]), &struct{}{}); err != nil {
			return WebhookEvent{}, err
		}
	}
	event.Type, event.CustomerID, event.ProviderID, event.ProviderType = "checkout.paid", customer, providerID, ""
	event.Amount, event.CheckoutID, event.Purchase, event.BonusCredits, event.Card = session.Amount, checkoutID, &purchase, &bonus, card
	return event, nil
}

// checkoutPurchase keeps the signed plan selection and validates the completed purchase metadata.
func checkoutPurchase(metadata map[string]string, signedPlan string) (CheckoutPurchase, error) {
	purchase := CheckoutPurchase{Plan: metadata["db3_plan"]}
	if purchase.Plan != signedPlan || purchase.Plan != "" && metadata["db3_credits"] != "" {
		return CheckoutPurchase{}, ErrWebhookPayload
	}
	if purchase.Plan == "" {
		credits, err := strconv.ParseUint(strings.TrimSpace(metadata["db3_credits"]), 10, 32)
		if err != nil {
			return CheckoutPurchase{}, ErrWebhookPayload
		}
		purchase.CreditPackPurchase = &CreditPackPurchase{Bucket: metadata["db3_bucket"], Credits: uint32(credits)}
		if wallet := metadata["db3_wallet"]; wallet != "" {
			purchase.Wallet = &wallet
		}
	}
	if !validCheckoutPurchase(&purchase) {
		return CheckoutPurchase{}, ErrWebhookPayload
	}
	return purchase, nil
}

// couponCredits reads the coupon's configured bonus, retrieving unexpanded coupon references as needed.
func (api *StripeAPI) couponCredits(ctx context.Context, ref json.RawMessage) (uint32, error) {
	id := stripeID(ref)
	if id == "" {
		return 0, nil
	}
	var coupon struct {
		Metadata map[string]string `json:"metadata"`
	}
	if json.Unmarshal(ref, &coupon) != nil {
		if !validStripeResource(id) {
			return 0, ErrStripeAPI
		}
		if err := api.request(ctx, http.MethodGet, "coupons/"+url.PathEscape(id), nil, "", &coupon); err != nil {
			return 0, err
		}
	}
	credits, err := strconv.ParseUint(strings.TrimSpace(coupon.Metadata["db3_credits"]), 10, 32)
	if err != nil {
		return 0, nil
	}
	return uint32(credits), nil
}
