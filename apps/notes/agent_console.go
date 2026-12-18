package notes

import (
	"context"
	"errors"

	"github.com/db3ai/framework-go/ai"
)

// StreamAgent executes the selected app or file agent using the same private history as web and workers.
func (app *HTTP) StreamAgent(ctx context.Context, files ai.FileAgentStore, scope ai.ConversationScope, conversationID, prompt string, values map[string]any, emit func(ai.AgentStreamEvent) error) error {
	agent, closeWorkspace, err := app.bindConsoleAgent(ctx, files, scope, values)
	if err != nil {
		return errors.Join(err, emit(ai.AgentRunError(ai.ConversationResult{}, "agent_unavailable", "The selected agent is unavailable.")))
	}
	if closeWorkspace != nil {
		defer closeWorkspace()
	}
	_, err = app.conversations.Stream(ctx, agent, scope, conversationID, prompt, emit)
	return err
}

// bindConsoleAgent gives code declarations precedence and authorizes the saved-note assistant.
func (app *HTTP) bindConsoleAgent(ctx context.Context, files ai.FileAgentStore, scope ai.ConversationScope, values map[string]any) (ai.Agent, func() error, error) {
	if app.agent == nil {
		return ai.Agent{}, nil, errors.New("AI is not configured")
	}
	if scope.Agent == noteFileEditor {
		return app.openNoteFileEditor()
	}
	if scope.Agent == noteAssistant {
		agent, err := app.resolveNoteAgent(ctx, scope)
		return agent, nil, err
	}
	tool := NoteWordCountTool()
	registered := map[string]ai.Tool{tool.Name: tool}
	agent, err := files.BindAgent(ctx, scope.Agent, []ai.AgentSpec{NoteReviewSpec()}, app.agent.Provider, app.agent.Model, values, registered)
	return agent, nil, err
}
