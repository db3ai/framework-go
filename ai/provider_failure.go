package ai

import (
	"encoding/json"
	"errors"
	"strings"
)

// ContextLimitExceededCode lets a client offer intentional continuation from saved history.
const ContextLimitExceededCode = "context_length_exceeded"

// ProviderInactivityMessage summarizes a retained timeout without reconstructing the original timer.
const ProviderInactivityMessage = "The AI provider stopped sending data."

// ErrContextLimitExceeded identifies an input the provider cannot process at its current context limit.
var ErrContextLimitExceeded = errors.New("AI model context limit exceeded")

// RunFailure describes a terminal failure that is safe to give to the conversation owner.
type RunFailure struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// contextLimitFailure recognizes the provider's code and legacy coded-message spelling without retaining either body.
func contextLimitFailure(raw json.RawMessage) bool {
	var failure struct{ Code, Message string }
	if len(raw) == 0 || json.Unmarshal(raw, &failure) != nil {
		return false
	}
	if failure.Code != "" {
		return failure.Code == ContextLimitExceededCode
	}
	message := strings.ToLower(failure.Message)
	return strings.Contains(message, "exceeds the context window") || strings.Contains(message, ContextLimitExceededCode)
}

// runFailureCode records only the recovery signal needed by authorized clients.
func runFailureCode(failure error) string {
	if errors.Is(failure, ErrAgentOutputRejected) {
		return InvalidAgentOutputCode
	}
	var inactivity *ProviderInactivityError
	if errors.As(failure, &inactivity) {
		return ProviderInactivityCode
	}
	if errors.Is(failure, ErrAllowanceExceeded) {
		return AllowanceExceededCode
	}
	var credits agentCreditRefusal
	if errors.As(failure, &credits) {
		return string(credits)
	}
	if budgetDenied(failure) {
		return ProviderBudgetDeniedCode
	}
	if errors.Is(failure, ErrContextLimitExceeded) {
		return ContextLimitExceededCode
	}
	if errors.Is(failure, ErrHostedContinuationUnavailable) {
		return "provider_continuation_unavailable"
	}
	return ""
}
