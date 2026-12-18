package launcher

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/db3ai/framework-go/billing"
	"github.com/db3ai/framework-go/db/migrations"
)

type creditCommand struct {
	billing.Wallet
	Op        string                `json:"op"`
	Key       string                `json:"key"`
	Source    string                `json:"source"`
	Credits   uint32                `json:"credits"`
	At        *time.Time            `json:"at"`
	ExpiresAt *time.Time            `json:"expiresAt"`
	Until     *time.Time            `json:"until"`
	Total     *uint32               `json:"total"`
	CostMinor *float64              `json:"costMinor"`
	Overdraw  bool                  `json:"overdraw"`
	Allowance *creditAllowanceInput `json:"allowance"`
	Pack      *string               `json:"pack"`
}

type creditAllowanceInput struct {
	Credits     uint32     `json:"credits"`
	Anchor      *time.Time `json:"anchor"`
	FirstPeriod string     `json:"firstPeriod"`
}

const creditCommandHelp = "notes:credits FILE (balance, can-start, grant, hold, release, spend, spend-for-admission, settle, refund, set-allowance, pause-allowance, resume-allowance, end-allowance, set-auto-top-up or auto-top-ups)"

// readCreditPricing loads the same checked-in catalogue for web, worker and console use.
func readCreditPricing() (billing.Pricing, error) {
	raw, err := os.ReadFile("db3/billing.json")
	if err != nil {
		return billing.Pricing{}, err
	}
	return billing.ParsePricing(raw)
}

// openAssistantCredits enables billing with the Notes host's database and live UTC clock.
func openAssistantCredits(pool *sql.DB) (*billing.Credits, error) {
	pricing, err := readCreditPricing()
	if err != nil {
		return nil, err
	}
	credits, err := billing.NewCredits(pool, pricing, nil)
	if err != nil {
		return nil, err
	}
	return configureCreditPayments(credits)
}

// configureCreditPayments gives every Notes wallet role the same explicitly selected billing adapter.
func configureCreditPayments(credits *billing.Credits) (*billing.Credits, error) {
	if os.Getenv("DB3_NOTES_INVOICE_PROVIDER") != "stripe" {
		return credits.WithBillingAccounts(), nil
	}
	provider, err := notesStripeAPI()
	if err != nil {
		return nil, err
	}
	return credits.WithPackPayments(provider), nil
}

// readAssistantCreditLimit reads the configured cap for each Notes assistant turn.
func readAssistantCreditLimit() (uint32, error) {
	raw := strings.TrimSpace(os.Getenv("DB3_NOTES_AI_MAX_CREDITS_PER_RUN"))
	if raw == "" {
		return 0, nil
	}
	limit, err := strconv.ParseUint(raw, 10, 32)
	if err != nil {
		return 0, errors.New("DB3_NOTES_AI_MAX_CREDITS_PER_RUN must be an unsigned integer")
	}
	return uint32(limit), nil
}

// runCreditCommand applies one trusted credit movement or balance read from an operator JSON file.
func runCreditCommand(args []string) error {
	if len(args) != 1 {
		return errors.New(creditCommandHelp)
	}
	if args[0] == "--help" {
		fmt.Fprintln(os.Stdout, creditCommandHelp)
		return nil
	}
	raw, err := os.ReadFile(args[0])
	if err != nil {
		return err
	}
	var command creditCommand
	if err := json.Unmarshal(raw, &command); err != nil {
		return errors.New("invalid Notes credit command")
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
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := migrations.Check(ctx, pool, billing.CreditMigrations(), billing.InvoiceMigrations()); err != nil {
		return err
	}
	var now func() time.Time
	if command.At != nil {
		now = func() time.Time { return *command.At }
	}
	credits, err := billing.NewCredits(pool, pricing, now)
	if err != nil {
		return err
	}
	credits, err = configureCreditPayments(credits)
	if err != nil {
		return err
	}
	output, err := command.execute(ctx, credits, pricing)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(output)
}

// execute delegates each command to the wallet service and returns its committed receipt.
func (command creditCommand) execute(ctx context.Context, credits *billing.Credits, pricing billing.Pricing) (any, error) {
	var err error
	switch command.Op {
	case "auto-top-ups":
		return credits.AutoTopUps(ctx, command.OwnerID)
	case "set-auto-top-up":
		return map[string]bool{"ok": true}, credits.SetAutoTopUp(ctx, command.Wallet, command.Pack)
	case "balance":
		return credits.Balance(ctx, command.Wallet)
	case "can-start":
		allowed, err := credits.CanStart(ctx, command.Wallet)
		return map[string]bool{"allowed": allowed}, err
	case "grant":
		err = credits.Grant(ctx, command.Wallet, billing.CreditGrant{
			Key: command.Key, Source: command.Source, Credits: command.Credits, ExpiresAt: command.ExpiresAt,
		})
	case "hold":
		if command.Until == nil {
			return nil, errors.New("credit hold requires an expiry")
		}
		return credits.Hold(ctx, command.Wallet, billing.CreditHold{Key: command.Key, Credits: command.Credits, Until: *command.Until})
	case "release":
		err = credits.Release(ctx, command.Key)
	case "spend":
		return credits.Spend(ctx, command.Wallet, billing.CreditSpend{
			Key: command.Key, Source: command.Source, Credits: command.Credits, Overdraw: command.Overdraw,
		})
	case "spend-for-admission":
		return credits.SpendForAdmission(ctx, command.Wallet, billing.CreditSpend{
			Key: command.Key, Source: command.Source, Credits: command.Credits,
		})
	case "settle":
		switch {
		case command.Total != nil && command.CostMinor == nil:
			return credits.Settle(ctx, command.Wallet, command.Key, command.Source, *command.Total)
		case command.Total == nil && command.CostMinor != nil:
			total, err := pricing.CreditsForCost(command.Bucket, *command.CostMinor)
			if err != nil {
				return nil, err
			}
			return credits.Settle(ctx, command.Wallet, command.Key, command.Source, total)
		default:
			return nil, errors.New("credit settlement requires total or costMinor")
		}
	case "refund":
		err = credits.Refund(ctx, command.Key)
	case "set-allowance":
		allowance := command.Allowance
		if allowance == nil {
			return nil, errors.New("set-allowance requires an allowance")
		}
		if allowance.FirstPeriod != "" && allowance.FirstPeriod != "full" && allowance.FirstPeriod != "prorated" {
			return nil, errors.New("allowance firstPeriod must be full or prorated")
		}
		err = credits.SetAllowance(ctx, command.Wallet, &billing.CreditAllowance{
			Credits: allowance.Credits, Anchor: allowance.Anchor, Prorated: allowance.FirstPeriod == "prorated",
		})
	case "pause-allowance":
		err = credits.PauseAllowance(ctx, command.Wallet)
	case "resume-allowance":
		err = credits.ResumeAllowance(ctx, command.Wallet)
	case "end-allowance":
		err = credits.SetAllowance(ctx, command.Wallet, nil)
	default:
		return nil, errors.New(creditCommandHelp)
	}
	return map[string]bool{"ok": true}, err
}
