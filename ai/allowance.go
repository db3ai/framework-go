package ai

import (
	"context"
	"errors"
	"maps"
	"sync"
)

// AllowanceExceededCode identifies an app-owned spending refusal before provider dispatch.
const AllowanceExceededCode = "ai_allowance_exceeded"

// ErrAllowanceExceeded tells callers the application refused further AI spending.
var ErrAllowanceExceeded = errors.New("AI allowance has been reached for this period.")

// UsageCharge describes an optional app-priced operation, independent of provider cost.
// Applications use the logical request ID for deduplication when the key is empty.
type UsageCharge struct {
	Bucket         string
	Credits        uint32
	IdempotencyKey string
}

// AllowanceCheckInput describes the selected route and the trusted logical operation.
// RequestID is the saved request or run. It is empty if the caller did not track the operation.
// Metadata contains app-supplied values and selected operation details such as agent tool names.
type AllowanceCheckInput struct {
	Provider        string
	Endpoint        string
	Model           string
	Operation       string
	User            string
	Scope           string
	RequestID       string
	EstimatedTokens uint64
	Usage           *UsageCharge
	Metadata        map[string]any
}

// AllowanceChecker applies an application-owned rule before provider work or holds start.
// Return ErrAllowanceExceeded for a spending refusal. App-owned charges must be idempotent
// because failover and delivery recovery can evaluate the same logical operation again.
type AllowanceChecker func(context.Context, AllowanceCheckInput) error

type allowanceFailure struct{ cause error }

// Error keeps application policy errors private at the provider boundary.
func (failure *allowanceFailure) Error() string {
	if errors.Is(failure.cause, ErrAllowanceExceeded) {
		return ErrAllowanceExceeded.Error()
	}
	return "The AI allowance could not be checked."
}

// Unwrap preserves the original policy category for application code.
func (failure *allowanceFailure) Unwrap() error { return failure.cause }

// allowanceRefused identifies a policy failure before HTTP dispatch.
func allowanceRefused(err error) bool {
	var failure *allowanceFailure
	return errors.As(err, &failure)
}

type allowanceContextKey struct{}
type allowanceAgentKey struct{}

type allowanceDetails struct {
	requestID string
	usage     *UsageCharge
	metadata  map[string]any
	operation string
	tools     []ToolDefinition
	agentRun  *allowanceRun
}

type allowanceRoute struct {
	connection *ChatProvider
	model      string
}

type allowanceRun struct {
	mu      sync.Mutex
	allowed map[allowanceRoute]bool
}

// withAllowanceDetails keeps the logical operation identity independent of physical attempt IDs.
func withAllowanceDetails(ctx context.Context, details allowanceDetails) context.Context {
	return context.WithValue(ctx, allowanceContextKey{}, details)
}

// withAgentAllowance retains accepted approvals for additional turns on the same route.
func withAgentAllowance(ctx context.Context, usage *UsageCharge, tools []ToolDefinition, queued bool) context.Context {
	operation := "agents.run.stream"
	if queued {
		operation = "agents.run.queue"
	}
	execution := CurrentToolExecution(ctx)
	if execution.CallID != "" {
		usage = nil
		execution.RunID = ""
	}
	return withAllowanceDetails(ctx, allowanceDetails{
		requestID: execution.RunID, usage: usage, operation: operation,
		tools: tools, agentRun: &allowanceRun{},
	})
}

// checkAllowance evaluates the selected account and model before the transport owns resources.
func (provider *ChatProvider) checkAllowance(ctx context.Context, endpoint, model string, tokens uint64) error {
	if provider.allowance == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	attribution, _ := ctx.Value(budgetAttributionKey{}).(ProviderBudgetAttribution)
	details, _ := ctx.Value(allowanceContextKey{}).(allowanceDetails)
	operation := attribution.Operation
	if operation == "" {
		operation = "agents.run.stream"
	}
	requestID := details.requestID
	if requestID == "" {
		requestID = attribution.RootRequestID
	}
	metadata := maps.Clone(details.metadata)
	var route allowanceRoute
	if run := details.agentRun; run != nil {
		operation = details.operation
		route = allowanceRoute{connection: provider, model: model}
		run.mu.Lock()
		allowed := run.allowed[route]
		run.mu.Unlock()
		if allowed {
			return nil
		}
		names := make([]string, 0, len(details.tools))
		for _, tool := range details.tools {
			names = append(names, tool.Name)
		}
		name, _ := ctx.Value(allowanceAgentKey{}).(string)
		metadata = map[string]any{"agent": name, "toolNames": names}
	}
	var usage *UsageCharge
	if details.usage != nil {
		charge := *details.usage
		usage = &charge
	}
	if err := provider.allowance(ctx, AllowanceCheckInput{
		Provider: provider.name, Endpoint: endpoint, Model: model, Operation: operation,
		User: attribution.User, Scope: attribution.Scope, RequestID: requestID,
		EstimatedTokens: tokens, Usage: usage, Metadata: metadata,
	}); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return &allowanceFailure{cause: err}
	}
	if run := details.agentRun; run != nil {
		run.mu.Lock()
		if run.allowed == nil {
			run.allowed = make(map[allowanceRoute]bool)
		}
		run.allowed[route] = true
		run.mu.Unlock()
	}
	return nil
}
