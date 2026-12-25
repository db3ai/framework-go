package ai

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
	"unicode/utf16"
)

const shellToolName = "shell"

// CodingCommandResult reports one command's bounded streams and terminal status.
type CodingCommandResult struct {
	Stdout, Stderr string
	ExitCode       *int
	TimedOut       bool
}

// CodingCommandRunner executes one command in the application's authorized workspace.
// The runner owns containment, output capture, and cleanup when its context ends.
type CodingCommandRunner func(context.Context, string) (CodingCommandResult, error)

// CodingShellOptions sets a command's default and maximum time and its per-stream display budget.
type CodingShellOptions struct {
	DefaultTimeout, MaxTimeout time.Duration
	MaxOutputLength            int
}

type shellAction struct {
	Commands        []string `json:"commands"`
	TimeoutMS       *int64   `json:"timeoutMs,omitempty"`
	MaxOutputLength *int     `json:"maxOutputLength,omitempty"`
}

type shellOutcome struct {
	Type     string `json:"type"`
	ExitCode *int   `json:"exitCode,omitempty"`
}

type shellOutput struct {
	Stdout  string       `json:"stdout"`
	Stderr  string       `json:"stderr"`
	Outcome shellOutcome `json:"outcome"`
}

type shellResult struct {
	Output          []shellOutput `json:"output"`
	MaxOutputLength *int          `json:"maxOutputLength,omitempty"`
}

// NewCodingShell registers the native Responses shell with an application-owned executor.
func NewCodingShell(run CodingCommandRunner, options CodingShellOptions) (Tool, error) {
	if run == nil || options.DefaultTimeout < 0 || options.MaxTimeout < 0 || options.MaxOutputLength < 0 {
		return Tool{}, errors.New("native shell requires a workspace runner and valid command limits")
	}
	return Tool{
		Title: "Run command", MaxResultBytes: maxToolResultBudget, shell: true,
		ToolDefinition: ToolDefinition{
			Name: shellToolName, Description: "Run shell commands in the workspace.",
			Parameters: json.RawMessage("{\"type\":\"object\"}"),
		},
		Call: func(ctx context.Context, arguments json.RawMessage) (any, error) {
			return runShell(ctx, run, options, arguments)
		},
		// An incomplete command may already have produced side effects.
		Recover: func(context.Context, ToolCall) (any, error) {
			return shellFailure("The earlier command has no saved result. Inspect the workspace before retrying."), nil
		},
	}, nil
}

// runShell applies the per-command deadline and stops the sequence after a timeout.
func runShell(ctx context.Context, run CodingCommandRunner, options CodingShellOptions, arguments json.RawMessage) (shellResult, error) {
	var action shellAction
	if err := json.Unmarshal(arguments, &action); err != nil || !action.valid() {
		return shellFailure("Invalid workspace command arguments."), nil
	}
	timeout, limit := commandLimits(action, options)
	result := shellResult{Output: make([]shellOutput, 0, len(action.Commands)), MaxOutputLength: action.MaxOutputLength}
	for _, command := range action.Commands {
		if err := ctx.Err(); err != nil {
			return shellResult{}, err
		}
		commandContext, cancel := context.WithTimeout(ctx, timeout)
		completed, err := run(commandContext, command)
		timedOut := completed.TimedOut || errors.Is(commandContext.Err(), context.DeadlineExceeded)
		cancel()
		if err := ctx.Err(); err != nil {
			return shellResult{}, err
		}
		if err != nil && !timedOut {
			result.Output = append(result.Output, shellFailure("The workspace runner could not complete the command.").Output[0])
			break
		}
		outcome := shellOutcome{Type: "exit", ExitCode: completed.ExitCode}
		if timedOut {
			outcome = shellOutcome{Type: "timeout"}
		}
		result.Output = append(result.Output, shellOutput{
			Stdout: boundShellText(completed.Stdout, limit), Stderr: boundShellText(completed.Stderr, limit), Outcome: outcome,
		})
		if timedOut {
			break
		}
	}
	return result, nil
}

// valid requires a command array and the same nonnegative limit shape as the Responses action.
func (action shellAction) valid() bool {
	return action.Commands != nil && (action.TimeoutMS == nil || *action.TimeoutMS >= 0) &&
		(action.MaxOutputLength == nil || *action.MaxOutputLength >= 0)
}

// boundShellText retains the beginning and end of each stream using the coding tool's character budget.
func boundShellText(value string, limit int) string {
	if limit == 0 {
		return ""
	}
	text := utf16.Encode([]rune(value))
	if len(text) <= limit {
		return value
	}
	tail := limit / 2
	return fmt.Sprintf("%s\n… %d characters omitted …\n%s", string(utf16.Decode(text[:limit-tail])),
		len(text)-limit, string(utf16.Decode(text[len(text)-tail:])))
}

// shellFailure encodes a refusal or ambiguous earlier command as a failed process.
func shellFailure(message string) shellResult {
	exitCode := 1
	return shellResult{Output: []shellOutput{{Stderr: message, Outcome: shellOutcome{Type: "exit", ExitCode: &exitCode}}}}
}

// readShellCall normalizes native provider arguments before storing or dispatching a command.
func readShellCall(id, status string, raw json.RawMessage) (ToolCall, error) {
	var wire struct {
		Commands        []string `json:"commands"`
		TimeoutMS       *int64   `json:"timeout_ms"`
		MaxOutputLength *int     `json:"max_output_length"`
	}
	if id == "" || len(id) > 200 || status != "completed" || json.Unmarshal(raw, &wire) != nil {
		return ToolCall{}, errors.New("AI provider returned an incomplete shell action")
	}
	action := shellAction{Commands: wire.Commands, TimeoutMS: wire.TimeoutMS, MaxOutputLength: wire.MaxOutputLength}
	if !action.valid() {
		return ToolCall{}, errors.New("AI provider returned invalid shell arguments")
	}
	arguments, err := json.Marshal(action)
	return ToolCall{ID: id, Name: shellToolName, Argument: arguments, Shell: true}, err
}

// shellCallWire sends a recorded command with its original call identity and limits.
func shellCallWire(call ToolCall) any {
	var action shellAction
	_ = json.Unmarshal(call.Argument, &action)
	return map[string]any{"type": "shell_call", "call_id": call.ID, "status": "completed",
		"action": map[string]any{"commands": action.Commands, "timeout_ms": action.TimeoutMS, "max_output_length": action.MaxOutputLength}}
}

// shellOutputWire restores the native command result and its provider-facing output limit.
func shellOutputWire(id, text string) any {
	var result shellResult
	if json.Unmarshal([]byte(text), &result) != nil || result.Output == nil {
		result = shellFailure("The earlier command has no saved result. Inspect the workspace before retrying.")
	}
	output := make([]map[string]any, 0, len(result.Output))
	for _, item := range result.Output {
		outcome := map[string]any{"type": item.Outcome.Type}
		if item.Outcome.Type == "exit" {
			code := 0
			if item.Outcome.ExitCode != nil {
				code = *item.Outcome.ExitCode
			}
			outcome["exit_code"] = code
		}
		output = append(output, map[string]any{"stdout": item.Stdout, "stderr": item.Stderr, "outcome": outcome})
	}
	wire := map[string]any{"type": "shell_call_output", "call_id": id, "output": output}
	if result.MaxOutputLength != nil {
		wire["max_output_length"] = *result.MaxOutputLength
	}
	return wire
}

// commandLimits bounds actual work independently from the echoed provider limit.
func commandLimits(action shellAction, options CodingShellOptions) (time.Duration, int) {
	if options.DefaultTimeout == 0 {
		options.DefaultTimeout = 2 * time.Minute
	}
	if options.MaxTimeout == 0 {
		options.MaxTimeout = 10 * time.Minute
	}
	if options.MaxOutputLength == 0 {
		options.MaxOutputLength = 20_000
	}
	timeout := min(max(options.DefaultTimeout, time.Second), options.MaxTimeout)
	if action.TimeoutMS != nil {
		timeoutMS := min(max(*action.TimeoutMS, 1_000), options.MaxTimeout.Milliseconds())
		timeout = time.Duration(timeoutMS) * time.Millisecond
	}
	limit := options.MaxOutputLength
	if action.MaxOutputLength != nil {
		limit = min(limit, *action.MaxOutputLength)
	}
	return timeout, limit
}
