package ai

import (
	"context"
	"errors"
)

// ErrInterruptedTool indicates that an admitted tool effect has no durable result
// and the application supplied no recovery callback.
var ErrInterruptedTool = errors.New("an interrupted tool requires application recovery")

type turnCheckpoint struct {
	items []Message
	save  func(Message) error
}

// restoreTools rebuilds this turn's canonical history and finishes only tool
// results that have an explicit application recovery handler.
func restoreTools(ctx context.Context, tools map[string]Tool, checkpoint *turnCheckpoint, messages []Message, result *Result, seen map[string]bool, limit int) ([]Message, error) {
	items := checkpoint.items
	for len(items) > 0 {
		assistant := items[0]
		if assistant.Role == "user" {
			messages = append(messages, assistant)
			items = items[1:]
			continue
		}
		if assistant.Role != "assistant" || len(assistant.Calls) == 0 {
			return nil, errors.New("saved AI tool checkpoint is invalid")
		}
		for _, call := range assistant.Calls {
			if call.Computer {
				return nil, ErrComputerInterrupted
			}
		}
		result.Requests++
		if err := checkToolBatch(assistant.Calls, tools, seen, *result, limit); err != nil {
			return nil, err
		}
		items = items[1:]
		messages = append(messages, assistant)
		for _, call := range assistant.Calls {
			var output Message
			if len(items) > 0 {
				output = items[0]
				items = items[1:]
				if output.Role != "tool" || output.ToolCallID != call.ID {
					return nil, errors.New("saved AI tool result is invalid")
				}
			} else {
				var err error
				output, err = runTool(ctx, tools[call.Name], call, true)
				if err != nil {
					return nil, err
				}
				if err := checkpoint.save(output); err != nil {
					return nil, err
				}
			}
			messages = append(messages, output)
			result.ToolCalls++
		}
	}
	return messages, nil
}
