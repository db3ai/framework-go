package billing

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"time"
)

const planResource = "plan"

// PlanSelection changes an authorized owner's plan. An empty Plan cancels future billing and allowances.
type PlanSelection struct {
	OwnerID  string
	Plan     string
	BillFrom *time.Time
}

// Plan reads the current plan for one authorized billing owner.
func (service *Invoicing) Plan(ctx context.Context, owner string) (*string, error) {
	if !validReference(owner) {
		return nil, errors.New("billing requires a valid owner")
	}
	var plan *string
	err := service.usage.pool.QueryRowContext(ctx, "SELECT plan_key FROM db3_billing_invoice_accounts WHERE owner_id=?", owner).Scan(&plan)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return plan, err
}

// SetPlan changes billable usage and replenishment settings while retaining any credits already issued.
func (service *Invoicing) SetPlan(ctx context.Context, input PlanSelection, at time.Time) error {
	if input.Plan != "" {
		if _, exists := service.usage.pricing.plans[input.Plan]; !exists {
			return fmt.Errorf("billing plan %q is not in db3/billing.json plans", input.Plan)
		}
	}
	if err := service.ensureAccount(ctx, input.OwnerID, at); err != nil {
		return err
	}
	// The plan selection, usage change and new allowances must commit together.
	tx, err := service.usage.pool.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var account string
	if err := tx.QueryRowContext(ctx, "SELECT id FROM db3_billing_invoice_accounts WHERE owner_id=? FOR UPDATE", input.OwnerID).Scan(&account); err != nil {
		return err
	}
	if err := service.storePlan(ctx, tx, account, input, at); err != nil {
		return err
	}
	return tx.Commit()
}

// storePlan applies the resource price and wallet allowances under the caller's account lock.
func (service *Invoicing) storePlan(ctx context.Context, tx *sql.Tx, account string, input PlanSelection, at time.Time) error {
	plans := service.usage.pricing.plans
	next := plans[input.Plan]
	var previousKey sql.NullString
	if err := tx.QueryRowContext(ctx, "SELECT plan_key FROM db3_billing_invoice_accounts WHERE id=?", account).Scan(&previousKey); err != nil {
		return err
	}
	previous := plans[previousKey.String]
	billingStart := at
	if input.Plan != "" && input.BillFrom != nil {
		billingStart = *input.BillFrom
	}
	if err := storeUsageSpan(ctx, tx, input.OwnerID, planResource, next.price, billingStart); err != nil {
		return err
	}
	keys := make([]string, 0, len(previous.credits)+len(next.credits))
	for bucket := range previous.credits {
		if next.credits[bucket] == 0 {
			keys = append(keys, bucket)
		}
	}
	for bucket := range next.credits {
		keys = append(keys, bucket)
	}
	slices.Sort(keys)
	for _, bucket := range keys {
		var allowance *CreditAllowance
		if quantity := next.credits[bucket]; quantity != 0 {
			allowance = &CreditAllowance{Credits: quantity}
		}
		wallet, err := lockCreditWallet(ctx, tx, Wallet{OwnerID: input.OwnerID, Bucket: bucket}, allowance != nil, at.UnixMilli())
		if err != nil {
			return err
		}
		if wallet != 0 {
			if err := storeAllowance(ctx, tx, wallet, at.UnixMilli(), allowance); err != nil {
				return err
			}
		}
	}
	_, err := tx.ExecContext(ctx, "UPDATE db3_billing_invoice_accounts SET plan_key=NULLIF(?,'') WHERE id=?", input.Plan, account)
	return err
}

// nextPlanMonth preserves the checkout's UTC day and minute, clamping to a short month's last day.
func nextPlanMonth(paid time.Time) time.Time {
	paid = paid.UTC()
	last := time.Date(paid.Year(), paid.Month()+2, 0, 0, 0, 0, 0, time.UTC)
	return time.Date(paid.Year(), paid.Month()+1, min(paid.Day(), last.Day()), paid.Hour(), paid.Minute(), 0, 0, time.UTC)
}
