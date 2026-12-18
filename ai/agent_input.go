package ai

import "context"

// AgentInputContext supplies the admitted user message and the ordered history
// selected for this provider. Recovered tools and steering remain owned by the run.
type AgentInputContext struct {
	PreviousMessages []Message
	Message          Message
	// Compacted means the earlier provider context has an opaque prefix.
	Compacted bool
}

// AgentModelInput describes the application-built model messages for one attempt.
type AgentModelInput struct {
	Messages []Message
	// UseCompactedHistory keeps the selected provider's opaque history before Messages.
	UseCompactedHistory bool
}

// AgentInputBuilder assembles application-owned context after admission. It also
// runs for a request preview, so it should only read authorized application data.
type AgentInputBuilder func(context.Context, AgentInputContext) (AgentModelInput, error)

// buildModelInput serves both the transport-free preview and the live worker.
func (agent Agent) buildModelInput(ctx context.Context, previous []Message, prompt Message, compacted bool) (AgentModelInput, error) {
	if agent.BuildInput != nil {
		return agent.BuildInput(ctx, AgentInputContext{
			PreviousMessages: previous, Message: prompt, Compacted: compacted,
		})
	}
	return AgentModelInput{
		Messages:            append(append(make([]Message, 0, len(previous)+1), previous...), prompt),
		UseCompactedHistory: compacted,
	}, nil
}
