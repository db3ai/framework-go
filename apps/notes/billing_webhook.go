package notes

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/db3ai/framework-go/billing"
)

const notesBillingWebhookPattern = "POST /api/notes/billing/webhook"

// ConfigureStripeInvoiceWebhook mounts the signed billing callback at Notes startup.
func (app *HTTP) ConfigureStripeInvoiceWebhook(pricing billing.Pricing, secret, apiKey, apiOrigin string) error {
	verifier, err := billing.NewStripeInvoiceWebhook(secret)
	if err != nil {
		return err
	}
	if apiKey != "" {
		api, err := billing.NewStripeAPI(apiKey, apiOrigin)
		if err != nil {
			return err
		}
		verifier = verifier.WithAPI(api)
	}
	usage, err := billing.NewUsage(app.pool, pricing)
	if err != nil {
		return err
	}
	invoices := WithPlanStartedFile(billing.NewInvoicing(usage, nil))
	app.paymentWebhook = http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		handleBillingWebhook(w, request, invoices, verifier)
	})
	return nil
}

// WithPlanStartedFile shares the demo's optional listener between webhook intake and console replay.
func WithPlanStartedFile(invoices *billing.Invoicing) *billing.Invoicing {
	path := os.Getenv("DB3_NOTES_PLAN_STARTED_FILE")
	if path == "" {
		return invoices
	}
	return invoices.WithPlanStarted(func(_ context.Context, event billing.PlanStarted) error {
		return writePlanStarted(path, event)
	})
}

// writePlanStarted makes the latest activation visible as a complete JSON file.
func writePlanStarted(path string, event billing.PlanStarted) error {
	body, err := json.Marshal(event)
	if err != nil {
		return err
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".plan-started-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	_, writeErr := file.Write(body)
	if err := errors.Join(writeErr, file.Close()); err != nil {
		return err
	}
	return os.Rename(file.Name(), path)
}

// handleBillingWebhook reads the bounded unmodified body and returns the provider acknowledgment.
func handleBillingWebhook(w http.ResponseWriter, request *http.Request, invoices *billing.Invoicing, verifier billing.WebhookVerifier) {
	raw, err := io.ReadAll(http.MaxBytesReader(w, request.Body, 1<<20))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, "Payload too large.")
		} else {
			writeError(w, http.StatusBadRequest, "Invalid billing webhook.")
		}
		return
	}
	err = invoices.HandleWebhook(request.Context(), verifier, raw, request.Header.Get("Stripe-Signature"), time.Now().UTC())
	switch {
	case err == nil:
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"received":true}`)
	case errors.Is(err, billing.ErrWebhookSignature), errors.Is(err, billing.ErrWebhookPayload):
		writeError(w, http.StatusBadRequest, "Invalid billing webhook.")
	case errors.Is(err, billing.ErrWebhookAwaitingInvoice):
		writeError(w, http.StatusServiceUnavailable, "Billing webhook is awaiting its invoice.")
	case errors.Is(err, billing.ErrStripeAPI):
		writeError(w, http.StatusServiceUnavailable, "Billing provider lookup is unavailable.")
	default:
		slog.ErrorContext(request.Context(), "Notes billing webhook application failed")
		writeError(w, http.StatusInternalServerError, "Billing webhook could not be applied.")
	}
}
