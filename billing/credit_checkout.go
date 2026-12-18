package billing

import (
	"context"
	"errors"
	"fmt"
	"time"
	"unicode/utf16"

	"github.com/db3ai/framework-go/db"
)

// CreditPackPurchase identifies the wallet and base quantity frozen when a pack is offered.
type CreditPackPurchase struct {
	Bucket  string  `json:"bucket"`
	Wallet  *string `json:"wallet"`
	Credits uint32  `json:"credits"`
}

// CreditPackCheckout is the provider's request for one hosted pack purchase.
type CreditPackCheckout struct {
	CustomerID     string
	Currency       string
	Amount         int64
	Description    string
	Purchase       CreditPackPurchase
	ReturnURL      string
	IdempotencyKey string
	Risk           InvoiceRisk
}

// CreditPackProvider adds hosted prepaid purchases to the billing provider.
type CreditPackProvider interface {
	HostedBillingProvider
	PackCheckoutURL(context.Context, CreditPackCheckout) (string, error)
}

// PackCheckoutOptions identifies an authorized owner and a pack in their billing catalogue.
type PackCheckoutOptions struct {
	CardSetupOptions
	Bucket string
	Pack   string
	Wallet string
}

// PackCheckoutURL opens Checkout using a configured pack and the owner's stable provider customer.
func (service *Invoicing) PackCheckoutURL(ctx context.Context, input PackCheckoutOptions, at time.Time) (string, error) {
	bucket := service.usage.pricing.credits[input.Bucket]
	pack, found := bucket.Packs[input.Pack]
	if !found {
		return "", fmt.Errorf("credit pack %q is not in db3/billing.json credits.%s", input.Pack, input.Bucket)
	}
	provider, ok := service.provider.(CreditPackProvider)
	if !ok {
		return "", errors.New("credit pack checkout is not configured")
	}
	if !validBillingURL(input.ReturnURL) || input.Wallet != "" && !validPackWallet(input.Wallet) {
		return "", errors.New("provide a valid credit wallet and billing return URL")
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
	purchase := CreditPackPurchase{Bucket: input.Bucket, Credits: pack.Credits}
	if input.Wallet != "" {
		purchase.Wallet = &input.Wallet
	}
	return provider.PackCheckoutURL(ctx, CreditPackCheckout{CustomerID: customer, Currency: service.usage.pricing.currency,
		Amount: pack.Amount, Description: fmt.Sprintf("%s: %d", bucket.Label, pack.Credits), Purchase: purchase,
		ReturnURL: input.ReturnURL, IdempotencyKey: "pack-checkout:" + risk.AccountID + ":" + id, Risk: risk})
}

// validPackPurchase checks the verified wallet and quantity without requiring an old pack to remain in the catalogue.
func validPackPurchase(p CreditPackPurchase) bool {
	return p.Credits > 0 && len(p.Bucket) <= 120 && priceKey.MatchString(p.Bucket) &&
		(p.Wallet == nil || validPackWallet(*p.Wallet))
}

// validPackWallet bounds a wallet name to the shared purchase record's storage range.
func validPackWallet(wallet string) bool {
	return validReference(wallet) && len(utf16.Encode([]rune(wallet))) <= 191
}
