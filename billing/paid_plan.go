package billing

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/db3ai/framework-go/db"
)

// PlanStarted identifies an owner and plan activated by a verified first-month payment.
type PlanStarted struct {
	OwnerID string `json:"ownerId"`
	Plan    string `json:"plan"`
}

// WithPlanStarted installs an idempotent post-commit callback for paid plan activation.
func (service *Invoicing) WithPlanStarted(callback func(context.Context, PlanStarted) error) *Invoicing {
	configured := *service
	configured.planStarted = callback
	return &configured
}

// applyPaidPlan records the prepaid invoice and starts its plan under the receipt's account lock.
func (service *Invoicing) applyPaidPlan(ctx context.Context, tx *sql.Tx, account, owner string, event WebhookEvent, at time.Time) error {
	var savedAccount, savedCustomer, savedReference string
	err := tx.QueryRowContext(ctx, `SELECT account_id,routed_customer_id,provider_id FROM db3_billing_invoices
		WHERE checkout_id=? FOR UPDATE`, event.CheckoutID).Scan(&savedAccount, &savedCustomer, &savedReference)
	if err == nil {
		if savedAccount != account || savedCustomer != event.CustomerID || savedReference != event.ProviderID {
			return ErrWebhookPayload
		}
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	key := event.Purchase.Plan
	plan, exists := service.usage.pricing.plans[key]
	if !exists {
		return ErrWebhookPayload
	}
	id, err := db.NewID()
	if err != nil {
		return err
	}
	lines, err := json.Marshal([]InvoiceLine{{Price: plan.price, Label: plan.label + ": first month", Unit: "month", Quantity: 1, Amount: *event.Amount}})
	if err != nil {
		return err
	}
	millis := at.UnixMilli()
	if _, err := tx.ExecContext(ctx, `INSERT INTO db3_billing_invoices
		(id,account_id,checkout_id,period_start_ms,state,amount,currency,line_items,routed_customer_id,provider_id,complimentary,paid_ms,created_ms)
		VALUES (?,?,?,?,'paid',?,?,?,?,?,false,?,?)`, id, account, event.CheckoutID, millis, *event.Amount,
		service.usage.pricing.currency, lines, event.CustomerID, event.ProviderID, millis, millis); err != nil {
		return err
	}
	if err := updateInvoiceStanding(ctx, tx, account, InvoicePaid, at); err != nil {
		return err
	}
	if event.Card != nil {
		if err := storeWebhookCard(ctx, tx, account, event.Card); err != nil {
			return err
		}
	} else if _, err := tx.ExecContext(ctx, "UPDATE db3_billing_invoice_accounts SET standing='active' WHERE id=? AND standing='none'", account); err != nil {
		return err
	}
	billFrom := nextPlanMonth(at)
	if err := service.storePlan(ctx, tx, account, PlanSelection{OwnerID: owner, Plan: key, BillFrom: &billFrom}, at); err != nil {
		return err
	}
	if plan.bonusBucket != "" && event.BonusCredits != nil && *event.BonusCredits > 0 {
		wallet, err := lockCreditWallet(ctx, tx, Wallet{OwnerID: owner, Bucket: plan.bonusBucket}, true, millis)
		if err != nil {
			return err
		}
		if _, err := insertCreditGrant(ctx, tx, wallet, CreditGrant{Key: "coupon:" + id, Source: "coupon", Credits: *event.BonusCredits}); err != nil {
			return err
		}
	}
	kinds, err := earlyCheckoutReversals(ctx, tx, event, at)
	if err != nil {
		return err
	}
	for _, kind := range kinds {
		switch kind {
		case "charge.refunded":
			err = storeInvoiceAdjustment(ctx, tx, account, id, InvoiceRefunded, "")
		case "charge.disputed":
			err = storeInvoiceAdjustment(ctx, tx, account, id, InvoiceDisputed, "dispute")
		case "charge.fraud_warning":
			err = storeInvoiceAdjustment(ctx, tx, account, id, InvoiceDisputed, "fraud_warning")
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// notifyPaidPlan finishes the receipt after any post-commit callback acknowledges the checkout.
func (service *Invoicing) notifyPaidPlan(ctx context.Context, tx *sql.Tx, event WebhookEvent, at time.Time) error {
	var id, owner string
	var notified sql.NullInt64
	err := tx.QueryRowContext(ctx, `SELECT i.id,a.owner_id,i.plan_notified_ms
		FROM db3_billing_invoices i JOIN db3_billing_invoice_accounts a ON a.id=i.account_id
		WHERE i.checkout_id=? AND i.routed_customer_id=? FOR UPDATE`, event.CheckoutID, event.CustomerID).Scan(&id, &owner, &notified)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if id != "" && !notified.Valid && service.planStarted != nil {
		if err := tx.Commit(); err != nil {
			return err
		}
		if err := service.planStarted(ctx, PlanStarted{OwnerID: owner, Plan: event.Purchase.Plan}); err != nil {
			return err
		}
		// Acknowledging the listener and the delivery together prevents a partial notification record.
		tx, err = service.usage.pool.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		var ignored sql.NullInt64
		if err := tx.QueryRowContext(ctx, "SELECT processed_ms FROM db3_billing_events WHERE event_id=? FOR UPDATE", event.EventID).Scan(&ignored); err != nil {
			return err
		}
	}
	if id != "" && !notified.Valid {
		if _, err := tx.ExecContext(ctx, `UPDATE db3_billing_invoices SET plan_notified_ms=? WHERE id=? AND plan_notified_ms IS NULL`, at.UnixMilli(), id); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, "UPDATE db3_billing_events SET processed_ms=?,last_error=NULL WHERE event_id=? AND processed_ms IS NULL", at.UnixMilli(), event.EventID); err != nil {
		return err
	}
	return tx.Commit()
}
