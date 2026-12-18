package ai

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
)

// InvalidAgentOutputCode identifies a reply refused by the application's final output policy.
const InvalidAgentOutputCode = "invalid_agent_output"

// ErrAgentOutputRejected marks a terminal output refusal after provider usage was recorded.
var ErrAgentOutputRejected = errors.New("the application did not approve this AI result")

// RunIdentity identifies the trusted owner and root of a durable agent turn.
// An in-memory run leaves these fields empty.
type RunIdentity struct {
	Scope          ConversationScope
	ConversationID string
	RequestID      string
}

// QueuedAttempt identifies a claimed delivery and whether it can skip provider work.
type QueuedAttempt struct {
	RunIdentity
	JobID             string
	Attempt           int
	ProviderFinalized bool
}

// QueuedRunScope owns application resources and callbacks for one leased attempt.
type QueuedRunScope struct {
	// Observe receives ordered activity within the attempt. It must return promptly.
	Observe func(context.Context, AgentStreamEvent)
	// Complete runs app checks after provider work and usage are saved. Returning
	// an error retries the check against the saved result under the job's retry policy.
	Complete func(context.Context, QueuedSettlement) error
	// Release frees the attempt's resources after processing, including on failure.
	Release func()
}

// TakenSteering is a caller-authored message committed to the running agent's input.
type TakenSteering struct {
	IdempotencyKey string   `json:"idempotencyKey"`
	Message        string   `json:"message"`
	Files          []string `json:"files,omitempty"`
}

// observe keeps application display failures separate from provider execution and settlement.
func (scope QueuedRunScope) observe(ctx context.Context, event AgentStreamEvent) {
	if scope.Observe != nil {
		defer func() { _ = recover() }()
		scope.Observe(ctx, event)
	}
}

// close releases an opened scope without replacing the application's saved outcome.
func (scope QueuedRunScope) close() {
	if scope.Release != nil {
		defer func() { _ = recover() }()
		scope.Release()
	}
}

// approveFinalOutput records only a bounded JSON object from the trusted application callback.
func (agent Agent) approveFinalOutput(ctx context.Context, identity RunIdentity, result *Result) error {
	if agent.AfterFinalOutput == nil {
		return nil
	}
	metadata, err := agent.AfterFinalOutput(ctx, identity, *result)
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if err != nil {
		return fmt.Errorf("%w: %v", ErrAgentOutputRejected, err)
	}
	if metadata == nil {
		return nil
	}
	encoded, err := json.Marshal(metadata)
	if err != nil || len(encoded) > 32<<10 {
		return fmt.Errorf("%w: invalid output metadata", ErrAgentOutputRejected)
	}
	result.OutputMetadata = encoded
	return nil
}
