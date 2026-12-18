package ai

import (
	"context"
	"encoding/json"
	"errors"
	"unicode/utf16"
)

// NewCodingPlan registers the update_plan function shared by the coding agents.
// Its call arguments carry the visible plan and its result acknowledges it.
func NewCodingPlan() Tool {
	return Tool{
		Title: "Update plan", MaxArgumentBytes: 192 * 1024,
		ToolDefinition: ToolDefinition{
			Name: "update_plan", Description: "Show the steps of the current task.",
			Parameters: json.RawMessage(`{
				"type":"object",
				"properties":{
					"explanation":{"type":["string","null"],"maxLength":2000,"description":"Optional explanation for this plan update."},
					"plan":{"type":"array","maxItems":50,"description":"The list of steps.","items":{
						"type":"object",
						"properties":{
							"step":{"type":"string","minLength":1,"maxLength":500},
							"status":{"type":"string","enum":["pending","in_progress","completed"]}
						},
						"required":["step","status"],"additionalProperties":false
					}}
				},
				"required":["explanation","plan"],"additionalProperties":false
			}`),
		},
		Call: updateCodingPlan,
	}
}

// updateCodingPlan validates the plan before acknowledging it with provider text.
func updateCodingPlan(_ context.Context, payload json.RawMessage) (any, error) {
	var args struct {
		Explanation json.RawMessage
		Plan        []struct {
			Step, Status string
		}
	}
	var explanation string
	invalid := errors.New("invalid coding plan")
	if json.Unmarshal(payload, &args) != nil || args.Plan == nil || len(args.Plan) > 50 ||
		json.Unmarshal(args.Explanation, &explanation) != nil ||
		len(utf16.Encode([]rune(explanation))) > 2_000 {
		return nil, invalid
	}
	for _, item := range args.Plan {
		if item.Step == "" || len(utf16.Encode([]rune(item.Step))) > 500 {
			return nil, invalid
		}
		switch item.Status {
		case "pending", "in_progress", "completed":
		default:
			return nil, invalid
		}
	}
	return toolText("Plan updated"), nil
}
