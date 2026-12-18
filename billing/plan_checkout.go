package billing

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/db3ai/framework-go/db"
)

// PlanCheckout is the provider request for one plan's first month in hosted Checkout.
type PlanCheckout struct {
	CustomerID, Currency, Description, ReturnURL, IdempotencyKey, Plan string
	Amount                                                             int64
	Risk                                                               InvoiceRisk
}

// PlanCheckoutProvider offers upfront plan payment in addition to customer and card setup.
type PlanCheckoutProvider interface {
	HostedBillingProvider
	PlanCheckoutURL(context.Context, PlanCheckout) (string, error)
}

// PlanCheckoutOptions identifies an authorized owner and configured upfront plan.
type PlanCheckoutOptions struct {
	CardSetupOptions
	Plan string
}

// CheckoutPurchase is either a prepaid pack or a plan's first month in a verified receipt.
type CheckoutPurchase struct {
	*CreditPackPurchase
	Plan string `json:"plan,omitempty"`
}

// PlanCheckoutURL opens first-month payment for an owner whose plan supports upfront billing.
func (service *Invoicing) PlanCheckoutURL(ctx context.Context, input PlanCheckoutOptions, at time.Time) (string, error) {
	plan, exists := service.usage.pricing.plans[input.Plan]
	if !exists {
		return "", fmt.Errorf("billing plan %q is not in db3/billing.json plans", input.Plan)
	}
	if !plan.upfront {
		return "", fmt.Errorf("billing plan %q is not paid up front", input.Plan)
	}
	if !validBillingURL(input.ReturnURL) {
		return "", errors.New("provide an HTTP or HTTPS billing return URL")
	}
	provider, ok := service.provider.(PlanCheckoutProvider)
	if !ok {
		return "", errors.New("plan checkout is not configured")
	}
	customer, risk, err := service.ensureCustomer(ctx, provider, input.CardSetupOptions, at)
	if err != nil {
		return "", err
	}
	standing, err := service.Standing(ctx, input.OwnerID, at)
	if err != nil {
		return "", err
	}
	if standing.Status == AccountSuspended {
		return "", errors.New("billing is suspended for this owner")
	}
	id, err := db.NewID()
	if err != nil {
		return "", err
	}
	return provider.PlanCheckoutURL(ctx, PlanCheckout{
		CustomerID: customer, Currency: service.usage.pricing.currency, Amount: service.usage.pricing.prices[plan.price].Amount,
		Description: plan.label + ": first month", ReturnURL: input.ReturnURL, IdempotencyKey: "plan-checkout:" + risk.AccountID + ":" + id,
		Plan: input.Plan, Risk: risk,
	})
}

// validPlanKey bounds the portable plan identifier to its catalogue and account representation.
func validPlanKey(plan string) bool {
	return len(plan) <= 120 && priceKey.MatchString(plan)
}
