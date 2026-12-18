package notes

import (
	"context"
	"encoding/json"
	"os"
	"strconv"
	"strings"

	"github.com/db3ai/framework-go/ai"
)

// openWorkspaceActivity owns one optional private activity descriptor for the current workspace attempt.
func (app *HTTP) openWorkspaceActivity(ctx context.Context, attempt ai.QueuedAttempt, _ *ai.Agent) (ai.QueuedRunScope, error) {
	directory := strings.TrimSpace(os.Getenv("DB3_NOTES_AGENT_ACTIVITY_DIR"))
	if directory == "" {
		return ai.QueuedRunScope{}, nil
	}
	if err := app.checkWorkspaceActivity(ctx, attempt.Scope); err != nil {
		return ai.QueuedRunScope{}, err
	}
	file, err := os.CreateTemp(directory, attempt.RequestID+"-"+strconv.Itoa(attempt.Attempt)+"-*.jsonl")
	if err != nil {
		return ai.QueuedRunScope{}, err
	}
	writer := json.NewEncoder(file)
	scope := ai.QueuedRunScope{
		Observe: func(_ context.Context, event ai.AgentStreamEvent) { observeWorkspaceActivity(writer, event) },
		Complete: func(ctx context.Context, settlement ai.QueuedSettlement) error {
			if err := app.checkWorkspaceActivity(ctx, settlement.Scope); err != nil {
				return err
			}
			return writer.Encode(map[string]any{"event": "workspace.checked"})
		},
		Release: func() {
			defer file.Close()
			_ = writer.Encode(map[string]any{"event": "attempt.closed"})
		},
	}
	return scope, writer.Encode(map[string]any{
		"event": "attempt.opened", "requestId": attempt.RequestID, "workspaceId": attempt.Scope.Scope,
		"attempt": attempt.Attempt, "providerFinalized": attempt.ProviderFinalized,
	})
}

// checkWorkspaceActivity verifies current ownership and opens the normal workspace file library.
func (app *HTTP) checkWorkspaceActivity(ctx context.Context, scope ai.ConversationScope) error {
	owned, err := app.workspaceOwned(ctx, scope.Scope, scope.User)
	if err != nil {
		return err
	}
	if !owned {
		return ai.ErrConversationUnavailable
	}
	_, err = app.media.LibraryFor(ctx, workspaceFileScope, scope.Scope, workspaceFileKey)
	return err
}

// observeWorkspaceActivity records event identities and measured counts without storing content or tool arguments.
func observeWorkspaceActivity(writer *json.Encoder, event ai.AgentStreamEvent) {
	line := map[string]any{"event": event["type"]}
	switch event["type"] {
	case "tool.calling", "tool.success", "tool.error":
		line["tool"], line["itemId"] = event["toolName"], event["id"]
	case "steering.delivered":
		messages, _ := event["messages"].([]ai.TakenSteering)
		keys := make([]string, 0, len(messages))
		for _, message := range messages {
			keys = append(keys, message.IdempotencyKey)
		}
		line["keys"] = keys
	case "message.completed":
		line["itemId"] = event["id"]
	case "run.completed":
		usage, _ := event["usage"].(ai.RunUsage)
		line["providerRequests"] = usage.ProviderRequestCount
	case "run.error":
		failure, _ := event["error"].(map[string]string)
		line["code"] = failure["code"]
	default:
		return
	}
	_ = writer.Encode(line)
}
