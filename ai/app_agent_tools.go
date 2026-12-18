package ai

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/db3ai/framework-go/apps"
)

// toolText sends a plain-text acknowledgement without JSON-encoding it again.
type toolText string

// AppAgentTools binds selected app routes to a trusted caller for an agent run.
// The invoker supplies the same app admission, access checks and validation as HTTP.
// A zero text limit uses the framework's 40,000-unit bound.
func AppAgentTools(entries []apps.RouteTool, caller apps.RouteCaller, invoke apps.RouteInvoker, maxText int) ([]Tool, error) {
	if invoke == nil {
		return nil, errors.New("app agent tools require an app route invoker")
	}
	if maxText <= 0 {
		maxText = 40_000
	}
	// Any valid UTF-8 result needs at most three bytes per UTF-16 unit, plus the cut notice.
	if maxText > (maxToolResultBudget-96)/3 {
		return nil, errors.New("app agent tool text limit exceeds the result budget")
	}
	caller.Params = maps.Clone(caller.Params)
	caller.Actor.Attributes = maps.Clone(caller.Actor.Attributes)
	strict := false
	tools := make([]Tool, 0, len(entries))
	for _, entry := range entries {
		schema, err := json.Marshal(entry.InputSchema)
		if err != nil {
			return nil, fmt.Errorf("encode schema for app agent tool %q: %w", entry.Name, err)
		}
		entry.Params = slices.Clone(entry.Params)
		tools = append(tools, Tool{
			ToolDefinition: ToolDefinition{Name: entry.Name, Description: entry.Description, Parameters: schema, Strict: &strict},
			Title:          entry.Annotations.Title,
			MaxResultBytes: maxText*3 + 96,
			Call:           bindAppRouteTool(entry, caller, invoke, maxText),
		})
	}
	return tools, nil
}

// bindAppRouteTool forwards the same decoded arguments and textual answer as direct route calls.
func bindAppRouteTool(entry apps.RouteTool, caller apps.RouteCaller, invoke apps.RouteInvoker, maxText int) func(context.Context, json.RawMessage) (any, error) {
	return func(ctx context.Context, raw json.RawMessage) (any, error) {
		var arguments any
		if len(raw) != 0 {
			if err := json.Unmarshal(raw, &arguments); err != nil {
				return nil, err
			}
		}
		answer, err := apps.CallRouteTool(ctx, entry, caller, arguments, maxText, invoke)
		if err != nil {
			return nil, err
		}
		return toolText(answer.Text), nil
	}
}
