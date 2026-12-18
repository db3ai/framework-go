package billing

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// CreateCustomer creates or recovers the Stripe customer for one db3 billing account.
func (api *StripeAPI) CreateCustomer(ctx context.Context, input BillingCustomer) (string, error) {
	form := url.Values{"name": {input.Name}, "email": {input.Email}, "metadata[db3_account_id]": {input.AccountID}}
	var customer struct {
		ID string `json:"id"`
	}
	if err := api.request(ctx, http.MethodPost, "customers", form, input.IdempotencyKey, &customer); err != nil {
		return "", err
	}
	if !validStripeResource(customer.ID) {
		return "", ErrStripeAPI
	}
	return customer.ID, nil
}

// CardSetupURL opens Stripe Checkout in setup mode for the account's established customer.
func (api *StripeAPI) CardSetupURL(ctx context.Context, input CardSetup) (string, error) {
	form := url.Values{"mode": {"setup"}, "customer": {input.CustomerID}, "payment_method_types[0]": {"card"},
		"success_url": {input.ReturnURL}, "cancel_url": {input.ReturnURL}}
	return api.hostedURL(ctx, "checkout/sessions", input.CustomerID, input.ReturnURL, input.IdempotencyKey, form)
}

// PackCheckoutURL opens payment-mode Checkout with a hosted invoice and promotion codes.
func (api *StripeAPI) PackCheckoutURL(ctx context.Context, input CreditPackCheckout) (string, error) {
	if !validPackPurchase(input.Purchase) {
		return "", errors.New("invalid Stripe credit pack checkout")
	}
	metadata := url.Values{"metadata[db3_bucket]": {input.Purchase.Bucket}, "metadata[db3_credits]": {strconv.FormatUint(uint64(input.Purchase.Credits), 10)}}
	if input.Purchase.Wallet != nil {
		metadata.Set("metadata[db3_wallet]", *input.Purchase.Wallet)
	}
	return api.paymentCheckoutURL(ctx, input.CustomerID, input.Currency, input.Description, input.ReturnURL, input.IdempotencyKey, input.Amount, input.Risk, metadata)
}

// PlanCheckoutURL charges the first month through Checkout with dedicated plan metadata.
func (api *StripeAPI) PlanCheckoutURL(ctx context.Context, input PlanCheckout) (string, error) {
	if !validPlanKey(input.Plan) {
		return "", errors.New("invalid Stripe plan checkout")
	}
	return api.paymentCheckoutURL(ctx, input.CustomerID, input.Currency, input.Description, input.ReturnURL, input.IdempotencyKey, input.Amount, input.Risk,
		url.Values{"metadata[db3_plan]": {input.Plan}})
}

// paymentCheckoutURL builds the common request for hosted packs and first-month plan charges.
func (api *StripeAPI) paymentCheckoutURL(ctx context.Context, customer, currency, description, returnURL, key string, amount int64, risk InvoiceRisk, metadata url.Values) (string, error) {
	if amount < 0 || amount > maxSafeAmount {
		return "", errors.New("invalid Stripe checkout amount")
	}
	form := url.Values{
		"mode": {"payment"}, "customer": {customer}, "payment_method_types[0]": {"card"},
		"line_items[0][quantity]": {"1"}, "line_items[0][price_data][currency]": {currency},
		"line_items[0][price_data][unit_amount]":        {strconv.FormatInt(amount, 10)},
		"line_items[0][price_data][product_data][name]": {description}, "allow_promotion_codes": {"true"},
		"payment_intent_data[setup_future_usage]": {"off_session"}, "invoice_creation[enabled]": {"true"},
		"invoice_creation[invoice_data][description]":                      {description},
		"invoice_creation[invoice_data][metadata][db3_account_id]":         {risk.AccountID},
		"invoice_creation[invoice_data][metadata][db3_account_created_at]": {risk.AccountCreatedAt.UTC().Format("2006-01-02T15:04:05.000Z")},
		"success_url": {returnURL}, "cancel_url": {returnURL},
	}
	for field, values := range metadata {
		form[field] = values
	}
	return api.hostedURL(ctx, "checkout/sessions", customer, returnURL, key, form)
}

// PortalURL starts a customer portal session for billing settings.
func (api *StripeAPI) PortalURL(ctx context.Context, customerID, returnURL string) (string, error) {
	form := url.Values{"customer": {customerID}, "return_url": {returnURL}}
	return api.hostedURL(ctx, "billing_portal/sessions", customerID, returnURL, "", form)
}

// hostedURL validates the application return page and accepts the provider's HTTPS session link.
func (api *StripeAPI) hostedURL(ctx context.Context, path, customer, returnURL, key string, form url.Values) (string, error) {
	if !validStripeResource(customer) || !validBillingURL(returnURL) {
		return "", errors.New("invalid Stripe customer or billing return URL")
	}
	var session struct {
		URL string `json:"url"`
	}
	if err := api.request(ctx, http.MethodPost, path, form, key, &session); err != nil {
		return "", err
	}
	if !validBillingURL(session.URL) || !strings.HasPrefix(session.URL, "https:") {
		return "", ErrStripeAPI
	}
	return session.URL, nil
}
