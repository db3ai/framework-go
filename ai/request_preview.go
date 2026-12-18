package ai

import (
	"context"
	"errors"
	"strings"
)

// PreviewRequest builds the first streaming OpenAI Responses JSON for a new turn.
// It uses registered tools and skills without starting a provider call or executing a tool.
func (agent Agent) PreviewRequest(ctx context.Context, prompt string) (map[string]any, error) {
	if agent.PastConversations.enabled() {
		return nil, errors.New("use the conversation store to preview an agent with earlier conversations")
	}
	return agent.previewRequest(ctx, prompt)
}

// PreviewRequest includes the scoped tools and saved family descriptions available to a new conversation.
// The scope must come from the application after it checks access. No conversation is opened or updated.
func (store *ConversationStore) PreviewRequest(ctx context.Context, agent Agent, scope ConversationScope, prompt string) (map[string]any, error) {
	if err := scope.validate(); err != nil {
		return nil, err
	}
	agent, err := store.withAttentionTool(agent, conversationTurn{}, nil)
	if err != nil {
		return nil, err
	}
	if history := store.newAgentHistory(agent, scope, conversationTurn{}); history != nil {
		history.family = history.current
		if scope.Metadata != nil {
			history.family.Metadata = *scope.Metadata
		}
		if err := history.attach(ctx, &agent); err != nil {
			return nil, err
		}
	}
	return agent.previewRequest(ctx, prompt)
}

// previewRequest uses the live request builder with text input and a transport-free Responses adapter.
func (agent Agent) previewRequest(ctx context.Context, prompt string) (map[string]any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(agent.Model) == "" || !validConversationPrompt(prompt) {
		return nil, errors.New("agent preview requires a model and bounded, nonempty input")
	}
	agent, _, err := agent.prepareRequest()
	if err != nil {
		return nil, err
	}
	byName, definitions, limit, err := agent.requestTools()
	if err != nil {
		return nil, err
	}
	if agent.Computer != nil {
		if _, duplicate := byName[computerToolName]; duplicate || len(byName) == 32 {
			return nil, errors.New("native computer use requires one reserved tool slot")
		}
	}
	var messages []Message
	if agent.Instructions != "" {
		messages = append(messages, Message{Role: "system", Text: agent.Instructions})
	}
	built, err := agent.buildModelInput(ctx, nil, Message{Role: "user", Text: prompt}, false)
	if err != nil {
		return nil, err
	}
	messages = append(messages, built.Messages...)
	request := agent.providerRequest(messages, definitions, byName, limit)
	if chain, ok := agent.Provider.(*ProviderChain); ok {
		if routes := chain.selectRoutes(nil, agent.Model, true, true); len(routes) != 0 {
			request = routes[0].agentRequest(request)
		}
	}
	return (&ChatProvider{name: "openai"}).responsesBody(ctx, request, true)
}
