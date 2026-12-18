package launcher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/db3ai/framework-go/apps/notes"
	"github.com/db3ai/framework-go/billing"
	"github.com/db3ai/framework-go/db/migrations"
)

const notesInvoiceHelp = "notes:invoices INPUT_JSON (DB3_NOTES_INVOICE_SIMULATION=1 or DB3_NOTES_INVOICE_PROVIDER=stripe)"

type notesInvoiceInput struct {
	Action        string                    `json:"action"`
	Owner         string                    `json:"owner"`
	At            time.Time                 `json:"at"`
	Start         time.Time                 `json:"start"`
	End           time.Time                 `json:"end"`
	SavedCard     *bool                     `json:"savedCard"`
	Complimentary *bool                     `json:"complimentary"`
	Payment       *billing.InvoicePayment   `json:"payment"`
	DropResponse  bool                      `json:"dropResponse"`
	Monthly       int64                     `json:"monthly"`
	Limit         *int64                    `json:"limit"`
	Adjustment    billing.InvoiceAdjustment `json:"adjustment"`
	ProviderID    string                    `json:"providerId"`
	EventID       string                    `json:"eventId"`
	Name          string                    `json:"name"`
	Email         string                    `json:"email"`
	ReturnURL     string                    `json:"returnUrl"`
	Bucket        string                    `json:"bucket"`
	Pack          string                    `json:"pack"`
	Plan          json.RawMessage           `json:"plan"`
	BillFrom      *time.Time                `json:"billFrom"`
	Wallet        string                    `json:"wallet"`
	Key           string                    `json:"key"`
}

type notesInvoiceProvider struct {
	payment *billing.InvoicePayment
	drop    bool
	calls   []billing.InvoiceCharge
}

// ChargeInvoice records the frozen billable inputs and returns the fixture's scripted response.
func (provider *notesInvoiceProvider) ChargeInvoice(_ context.Context, input billing.InvoiceCharge) (billing.InvoicePayment, error) {
	input.ProviderID = ""
	input.BindDraft = nil
	provider.calls = append(provider.calls, input)
	if provider.drop {
		return billing.InvoicePayment{}, fmt.Errorf("simulated lost invoice response for %s", input.IdempotencyKey)
	}
	if provider.payment == nil {
		return billing.InvoicePayment{}, errors.New("supply a simulated Notes invoice payment")
	}
	return *provider.payment, nil
}

// runInvoiceCommand selects the Notes simulator or explicitly configured Stripe adapter for the trusted console.
func runInvoiceCommand(args []string) error {
	if len(args) == 1 && args[0] == "--help" {
		fmt.Fprintln(os.Stdout, notesInvoiceHelp)
		return nil
	}
	simulate := os.Getenv("DB3_NOTES_INVOICE_SIMULATION") == "1"
	stripe := os.Getenv("DB3_NOTES_INVOICE_PROVIDER") == "stripe"
	if len(args) != 1 || simulate == stripe {
		return errors.New(notesInvoiceHelp)
	}
	raw, err := os.ReadFile(args[0])
	if err != nil {
		return err
	}
	var input notesInvoiceInput
	if err := json.Unmarshal(raw, &input); err != nil {
		return err
	}
	if input.Action != "history" && input.Action != "portal" && input.Action != "credit-purchases" && input.Action != "plan" && input.At.IsZero() {
		return errors.New("supply an invoice time in RFC 3339")
	}
	pricing, err := readCreditPricing()
	if err != nil {
		return err
	}
	pool, closeDatabase, err := openDatabase()
	if err != nil {
		return err
	}
	defer closeDatabase()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := migrations.Check(ctx, pool, billing.InvoiceMigrations()); err != nil {
		return err
	}
	usage, err := billing.NewUsage(pool, pricing)
	if err != nil {
		return err
	}
	var simulator *notesInvoiceProvider
	var provider billing.InvoiceProvider
	if simulate {
		simulator = &notesInvoiceProvider{payment: input.Payment, drop: input.DropResponse, calls: []billing.InvoiceCharge{}}
		provider = simulator
	} else {
		provider, err = notesStripeAPI()
		if err != nil {
			return err
		}
	}
	service := billing.NewInvoicing(usage, provider)
	output, err := executeInvoiceCommand(ctx, service, simulator, input)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(output)
}

// notesStripeAPI uses the Stripe settings shared by invoice commands and automatic wallet purchases.
func notesStripeAPI() (*billing.StripeAPI, error) {
	return billing.NewStripeAPI(os.Getenv("DB3_NOTES_STRIPE_API_KEY"), os.Getenv("DB3_NOTES_STRIPE_API_ORIGIN"))
}

// invoicePlan requires an explicit choice so an omitted field cannot cancel a plan.
func invoicePlan(raw json.RawMessage, allowCancel bool) (string, error) {
	var plan *string
	if err := json.Unmarshal(raw, &plan); err != nil || (plan == nil && !allowCancel) || (plan != nil && *plan == "") {
		return "", errors.New("supply a plan key or explicit null to cancel")
	}
	if plan == nil {
		return "", nil
	}
	return *plan, nil
}

// executeInvoiceCommand applies a trusted operation and confines synthetic outcomes to simulation mode.
func executeInvoiceCommand(ctx context.Context, service *billing.Invoicing, simulator *notesInvoiceProvider, input notesInvoiceInput) (any, error) {
	if simulator == nil && (input.SavedCard != nil || input.Payment != nil || input.DropResponse || input.Action == "event" || input.Action == "adjust") {
		return nil, errors.New("synthetic billing outcomes require Notes simulation mode")
	}
	switch input.Action {
	case "plan", "set-plan":
		if input.Action == "set-plan" {
			plan, err := invoicePlan(input.Plan, true)
			if err != nil {
				return nil, err
			}
			if err := service.SetPlan(ctx, billing.PlanSelection{OwnerID: input.Owner, Plan: plan, BillFrom: input.BillFrom}, input.At); err != nil {
				return nil, err
			}
		}
		active, err := service.Plan(ctx, input.Owner)
		return map[string]*string{"plan": active}, err
	case "plan-checkout":
		plan, err := invoicePlan(input.Plan, false)
		if err != nil {
			return nil, err
		}
		url, err := service.PlanCheckoutURL(ctx, billing.PlanCheckoutOptions{
			CardSetupOptions: billing.CardSetupOptions{OwnerID: input.Owner, Name: input.Name, Email: input.Email, ReturnURL: input.ReturnURL}, Plan: plan,
		}, input.At)
		return map[string]string{"url": url}, err
	case "pack-buy":
		return service.BuyPack(ctx, billing.PackPurchaseOptions{
			Wallet: billing.Wallet{OwnerID: input.Owner, Bucket: input.Bucket, Wallet: input.Wallet},
			Pack:   input.Pack, Key: input.Key,
		}, input.At)
	case "pack-checkout":
		url, err := service.PackCheckoutURL(ctx, billing.PackCheckoutOptions{
			CardSetupOptions: billing.CardSetupOptions{OwnerID: input.Owner, Name: input.Name, Email: input.Email, ReturnURL: input.ReturnURL},
			Bucket:           input.Bucket, Pack: input.Pack, Wallet: input.Wallet,
		}, input.At)
		return map[string]string{"url": url}, err
	case "credit-purchases":
		return service.CreditPurchases(ctx, input.Owner)
	case "card-setup":
		url, err := service.CardSetupURL(ctx, billing.CardSetupOptions{OwnerID: input.Owner, Name: input.Name, Email: input.Email, ReturnURL: input.ReturnURL}, input.At)
		return map[string]string{"url": url}, err
	case "portal":
		url, err := service.PortalURL(ctx, input.Owner, input.ReturnURL)
		return map[string]string{"url": url}, err
	case "configure":
		if input.SavedCard != nil && *input.SavedCard {
			card := billing.CardSummary{Brand: "visa", Last4: "4242", ExpMonth: 12, ExpYear: 2050}
			if err := service.SaveVerifiedCard(ctx, input.Owner, "notes:"+input.Owner, card, input.At); err != nil {
				return nil, err
			}
		} else if input.SavedCard != nil {
			if err := service.RemoveVerifiedCard(ctx, input.Owner, "notes:"+input.Owner); err != nil {
				return nil, err
			}
		}
		if input.Complimentary != nil {
			if err := service.SetComplimentary(ctx, input.Owner, *input.Complimentary, input.At); err != nil {
				return nil, err
			}
		}
	case "close":
		if input.Start.IsZero() || input.End.IsZero() {
			return nil, errors.New("supply the invoice period boundaries in RFC 3339")
		}
		tally, err := service.InvoicePeriod(ctx, billing.Period{Start: input.Start, End: input.End}, input.At)
		calls := []billing.InvoiceCharge{}
		if simulator != nil {
			calls = simulator.calls
		}
		return struct {
			billing.InvoiceTally
			Calls []billing.InvoiceCharge `json:"calls"`
		}{tally, calls}, err
	case "history":
		return service.History(ctx, input.Owner, 24)
	case "event":
		if input.Payment == nil {
			return nil, errors.New("supply a simulated Notes invoice payment")
		}
		if err := service.ApplyVerifiedPayment(ctx, "notes:"+input.Owner, *input.Payment, input.At); err != nil {
			return nil, err
		}
	case "account":
		standing, err := service.Standing(ctx, input.Owner, input.At)
		if err != nil {
			return nil, err
		}
		allowed, err := service.HasBilling(ctx, input.Owner, input.At)
		return struct {
			Standing   billing.AccountStanding `json:"standing"`
			HasBilling bool                    `json:"hasBilling"`
		}{standing, allowed}, err
	case "spend":
		return service.CheckSpend(ctx, input.Owner, input.Monthly, input.At)
	case "limit":
		if err := service.SetSpendLimit(ctx, input.Owner, input.Limit, input.At); err != nil {
			return nil, err
		}
	case "adjust":
		if err := service.ApplyVerifiedAdjustment(ctx, "notes:"+input.Owner, input.ProviderID, input.Adjustment); err != nil {
			return nil, err
		}
	case "replay-webhook":
		if err := notes.WithPlanStartedFile(service).ReplayWebhook(ctx, input.EventID, input.At); err != nil {
			return nil, err
		}
	default:
		return nil, errors.New("unknown Notes invoice action")
	}
	return map[string]bool{"ok": true}, nil
}
