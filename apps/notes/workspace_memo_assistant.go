package notes

import (
	"context"
	"errors"

	"github.com/db3ai/framework-go/ai"
	"github.com/db3ai/framework-go/apps"
)

const workspaceMemoAssistant = "WorkspaceMemoAssistant"

// resolveWorkspaceMemoAssistant restores the admitted workspace and binds its normal app routes.
func (app *HTTP) resolveWorkspaceMemoAssistant(ctx context.Context, scope ai.ConversationScope) (ai.Agent, error) {
	if app.agent == nil || app.workspacePlugins == nil {
		return ai.Agent{}, errors.New("workspace memo agent is not configured")
	}
	owned, err := app.workspaceOwned(ctx, scope.Scope, scope.User)
	if err != nil {
		return ai.Agent{}, err
	}
	if !owned {
		return ai.Agent{}, ai.ErrConversationUnavailable
	}
	routes, err := selectWorkspaceMemoTools(workspaceMemoRoutes())
	if err != nil {
		return ai.Agent{}, err
	}
	tools, err := ai.AppAgentTools(routes, apps.RouteCaller{
		Actor:  apps.RouteActor{ID: scope.User, Attributes: map[string]any{"via": "agent"}},
		Params: map[string]string{"organization": scope.Scope},
	}, app.invokeWorkspaceTool, 0)
	if err != nil {
		return ai.Agent{}, err
	}
	provider := app.assistantProvider
	if provider == nil {
		provider = app.agent.Provider
	}
	return ai.Agent{
		Provider: provider, Model: app.agent.Model, MaxRequests: noteAssistantTurns,
		Instructions: "Help the person manage this Notes workspace memo. Read the memo using its tool. Replace it only when the person asks.",
		Tools:        tools,
	}, nil
}
