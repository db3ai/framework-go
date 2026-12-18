package ai

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"
)

// ProviderBudgetDeniedCode identifies an application refusal before provider dispatch.
const ProviderBudgetDeniedCode = "provider_budget_denied"

// ProviderBudgetDeniedMessage is a safe public message without policy or tenant details.
const ProviderBudgetDeniedMessage = "The AI provider budget does not allow this request."

// ProviderBudgetAttribution identifies the trusted actor and tracked AI request.
// IDs are empty for untracked calls. RequestID can identify a child provider attempt.
type ProviderBudgetAttribution struct {
	Operation     string
	RequestID     string
	RootRequestID string
	User          string
	Scope         string
}

// ProviderBudgetInput describes one JSON HTTP request as prepared for the selected account.
// Request can contain private model inputs. Keep it within the application's accounting boundary.
type ProviderBudgetInput struct {
	ProviderBudgetAttribution
	Endpoint string
	Provider string
	Model    string
	Request  json.RawMessage
}

// ProviderBudgetResult carries the HTTP status and observed JSON, including usage on failure.
// Status is nil when a response was unavailable. Uncertain means the hold may still cover paid work.
type ProviderBudgetResult struct {
	Status    *int
	Payload   json.RawMessage
	Uncertain bool
	// BeforeDispatch confirms the HTTP transport was never invoked, independent of its status.
	BeforeDispatch bool
}

// ProviderBudgetReservation is an app-owned hold returned before dispatch.
// A replacement request must be a JSON object. A deadline can shorten the existing request lifetime.
// Settle should be idempotent and honor its cleanup context, even after the original call is canceled.
type ProviderBudgetReservation struct {
	Request  json.RawMessage
	Deadline time.Time
	Settle   func(context.Context, ProviderBudgetResult) error
}

// ProviderBudgetHook reserves allowance for one outbound JSON request. An error
// prevents dispatch. A nil reservation allows a request without a hold.
type ProviderBudgetHook func(context.Context, ProviderBudgetInput) (*ProviderBudgetReservation, error)

// ProviderBudgetError identifies a policy refusal before dispatch. Its cause
// remains available to application code without entering public error messages.
type ProviderBudgetError struct{ cause error }

// Error returns a safe failure without exposing any application or provider data.
func (failure *ProviderBudgetError) Error() string { return ProviderBudgetDeniedMessage }

// Unwrap lets callers recognize the application's original refusal.
func (failure *ProviderBudgetError) Unwrap() error { return failure.cause }

type budgetAttributionKey struct{}

var errProviderResponseRead = errors.New("AI provider response could not be read within its limit")

// budgetDenied identifies policy refusals even when they wrap an otherwise retryable error.
func budgetDenied(err error) bool {
	var refusal *ProviderBudgetError
	return errors.As(err, &refusal)
}

// WithProviderBudgetAttribution supplies trusted identity for low-level provider calls.
// The framework's tracked generation and conversation services supply their own identities.
func WithProviderBudgetAttribution(ctx context.Context, attribution ProviderBudgetAttribution) context.Context {
	return context.WithValue(ctx, budgetAttributionKey{}, attribution)
}

// withBudgetOperation supplies a default operation for low-level generation calls.
func withBudgetOperation(ctx context.Context, operation string) context.Context {
	attribution, _ := ctx.Value(budgetAttributionKey{}).(ProviderBudgetAttribution)
	if attribution.Operation != "" {
		return ctx
	}
	attribution.Operation = operation
	return WithProviderBudgetAttribution(ctx, attribution)
}

// reserveBudget copies serialized input for policy evaluation and keeps the configured account fixed.
func (provider *ChatProvider) reserveBudget(ctx context.Context, endpoint, model string, request json.RawMessage) (*ProviderBudgetReservation, error) {
	budget := provider.budget
	if budget == nil {
		run, _ := ctx.Value(agentCreditBudgetKey{}).(*agentCreditBudget)
		if run == nil {
			return nil, nil
		}
		budget = run.reserve
	}
	attribution, _ := ctx.Value(budgetAttributionKey{}).(ProviderBudgetAttribution)
	if attribution.Operation == "" {
		attribution.Operation = "agents.run.stream"
	}
	var actual struct{ Model *string }
	if json.Unmarshal(request, &actual) == nil && actual.Model != nil {
		model = *actual.Model
	}
	reservation, err := budget(ctx, ProviderBudgetInput{
		ProviderBudgetAttribution: attribution, Endpoint: endpoint, Provider: provider.name,
		Model: model, Request: bytes.Clone(request),
	})
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var refusal agentCreditRefusal
		if provider.budget == nil && !errors.As(err, &refusal) {
			return nil, err
		}
		return nil, &ProviderBudgetError{cause: err}
	}
	return reservation, nil
}

// settleProviderBudget uses a fresh cleanup deadline so paid output survives both
// caller cancellation and a failure in the application's accounting callback.
func settleProviderBudget(ctx context.Context, reservation *ProviderBudgetReservation, result ProviderBudgetResult) {
	if reservation.Settle == nil {
		return
	}
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	defer func() {
		if recover() != nil {
			slog.WarnContext(cleanup, "AI provider budget settlement deferred")
		}
	}()
	if err := reservation.Settle(cleanup, result); err != nil {
		slog.WarnContext(cleanup, "AI provider budget settlement deferred")
	}
}

// unusedProviderHold releases a hold when local preparation ended before dispatch.
func unusedProviderHold(ctx context.Context, reservation *ProviderBudgetReservation) {
	status := 499
	settleProviderBudget(ctx, reservation, ProviderBudgetResult{
		Status: &status, Payload: json.RawMessage(`{"error":"Cancelled before provider dispatch."}`), BeforeDispatch: true,
	})
}

// isBudgetObject recognizes a non-null JSON object. Callers parsing wire data still
// validate the JSON syntax before retaining it or applying a replacement.
func isBudgetObject(raw []byte) bool {
	raw = bytes.TrimSpace(raw)
	return len(raw) != 0 && raw[0] == '{'
}

// readProviderJSON shares a single bounded read between the existing decoder and budget settlement.
func readProviderJSON(response *http.Response, limit int64) ([]byte, error) {
	raw, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
	var inactivity *ProviderInactivityError
	if errors.As(err, &inactivity) {
		return nil, inactivity
	}
	if err != nil || int64(len(raw)) > limit {
		return nil, errProviderResponseRead
	}
	if body, ok := response.Body.(*budgetedProviderBody); ok && isBudgetObject(raw) && json.Valid(raw) {
		body.record(raw, true)
	}
	return raw, nil
}

// budgetedProviderBody observes the same bounded JSON and SSE frames as the normal model parser.
type budgetedProviderBody struct {
	io.ReadCloser
	reservation *ProviderBudgetReservation
	ctx         context.Context
	cancel      context.CancelFunc
	status      int
	mu          sync.Mutex
	once        sync.Once
	payload     json.RawMessage
	terminal    bool
	closeErr    error
}

// record retains only the most useful observation, keeping a terminal outcome once seen.
func (body *budgetedProviderBody) record(payload json.RawMessage, terminal bool) {
	body.mu.Lock()
	defer body.mu.Unlock()
	if body.terminal {
		return
	}
	if payload != nil {
		body.payload = payload
	}
	body.terminal = terminal
}

// observeEvent records terminal Responses objects or the last observed Chat usage frame.
func (body *budgetedProviderBody) observeEvent(data string) {
	if strings.TrimSpace(data) == "[DONE]" {
		body.record(nil, true)
		return
	}
	var event struct {
		Type     string
		Response json.RawMessage
		Usage    json.RawMessage
	}
	raw := json.RawMessage(data)
	if json.Unmarshal(raw, &event) != nil {
		return
	}
	switch event.Type {
	case "response.completed", "response.failed", "response.incomplete":
		if isBudgetObject(event.Response) {
			body.record(event.Response, true)
		}
	default:
		if isBudgetObject(event.Usage) {
			body.record(raw, false)
		}
	}
}

// Close releases the HTTP reader and settles the app hold once with the evidence observed so far.
func (body *budgetedProviderBody) Close() error {
	body.once.Do(func() {
		body.closeErr = body.ReadCloser.Close()
		body.cancel()
		body.mu.Lock()
		status := body.status
		result := ProviderBudgetResult{Status: &status, Payload: body.payload, Uncertain: !body.terminal}
		body.mu.Unlock()
		settleProviderBudget(body.ctx, body.reservation, result)
	})
	return body.closeErr
}
