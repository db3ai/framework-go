package ai

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"
)

// StreamingCommandRunner executes in the application's authorized workspace. Report
// incremental text through emit and return bounded complete streams. Cancellation
// must stop the process and any of its children before the runner returns.
type StreamingCommandRunner func(ctx context.Context, command string, emit func(string)) (CodingCommandResult, error)

type commandScopeKey struct{}

// commandScope belongs to one invocation of Agent, never to a reusable tool definition.
type commandScope struct {
	next int
	jobs map[int]*pendingCommand
}

// pendingCommand has one writer for the terminal result. Closing done publishes it to the reader.
type pendingCommand struct {
	cancel  context.CancelFunc
	done    chan struct{}
	mu      sync.Mutex
	output  string
	limit   int
	emitted bool
	result  CodingCommandResult
	failed  bool
}

// newCommandScope installs an empty command namespace even when invoking a nested agent.
func newCommandScope(ctx context.Context) (context.Context, func()) {
	scope := &commandScope{jobs: make(map[int]*pendingCommand)}
	return context.WithValue(ctx, commandScopeKey{}, scope), func() {
		for _, job := range scope.jobs {
			job.cancel()
		}
		for _, job := range scope.jobs {
			<-job.done
		}
	}
}

// append retains only a bounded tail between check-ins, including for noisy builds.
func (job *pendingCommand) append(text string) {
	if job.limit == 0 || text == "" {
		return
	}
	job.mu.Lock()
	defer job.mu.Unlock()
	job.emitted = true
	job.output += text
	if len(job.output) > job.limit*4 {
		job.output = string([]byte(job.output[len(job.output)-job.limit*4:]))
	}
}

// take returns only text not seen at an earlier check-in.
func (job *pendingCommand) take() string {
	job.mu.Lock()
	defer job.mu.Unlock()
	text := job.output
	job.output = ""
	return boundShellText(text, job.limit)
}

// checkIn waits for completion or a bounded observation window without polling.
func (job *pendingCommand) checkIn(ctx context.Context, window time.Duration) bool {
	timer := time.NewTimer(window)
	defer timer.Stop()
	select {
	case <-job.done:
		return true
	case <-ctx.Done():
		job.cancel()
	case <-timer.C:
	}
	return false
}

// NewCodingCommands pairs shell and running_command for one workspace. Register
// both tools on the same agent. Direct calls outside an agent wait for completion.
func NewCodingCommands(run StreamingCommandRunner, options CodingShellOptions, window time.Duration) ([]Tool, error) {
	if run == nil || window < 0 || options.MaxOutputLength > maxToolResultBudget {
		return nil, errors.New("invalid streaming command configuration")
	}
	if window == 0 {
		window = 30 * time.Second
	}
	shell, err := NewCodingShell(func(ctx context.Context, command string) (CodingCommandResult, error) {
		return run(ctx, command, func(string) {})
	}, options)
	if err != nil {
		return nil, err
	}
	direct := shell.Call
	shell.Call = func(ctx context.Context, data json.RawMessage) (any, error) {
		scope, ok := ctx.Value(commandScopeKey{}).(*commandScope)
		if !ok {
			return direct(ctx, data)
		}
		var action shellAction
		if json.Unmarshal(data, &action) != nil || !action.valid() {
			return shellFailure("Invalid workspace command arguments."), nil
		}
		timeout, limit := commandLimits(action, options)
		response := shellResult{Output: []shellOutput{}, MaxOutputLength: action.MaxOutputLength}
		for _, cmd := range action.Commands {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if len(scope.jobs) >= 4 {
				response.Output = append(response.Output, shellFailure("Wait for or stop a running command first.").Output[0])
				break
			}
			scope.next++
			id := scope.next
			child, cancel := context.WithTimeout(ctx, timeout)
			task := &pendingCommand{done: make(chan struct{}), cancel: cancel, limit: limit}
			scope.jobs[id] = task
			go func() {
				defer close(task.done)
				defer cancel()
				result, err := run(child, cmd, task.append)
				result.TimedOut = result.TimedOut || errors.Is(child.Err(), context.DeadlineExceeded)
				task.failed = err != nil && !result.TimedOut
				result.Stdout = boundShellText(result.Stdout, limit)
				result.Stderr = boundShellText(result.Stderr, limit)
				task.result = result
			}()
			if !task.checkIn(ctx, window) {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				response.Output = append(response.Output, shellOutput{Stdout: task.take(), Stderr: fmt.Sprintf("Command %d is still running. Use running_command with id %d and action wait or stop. Remaining commands were skipped.", id, id), Outcome: shellOutcome{Type: "timeout"}})
				break
			}
			delete(scope.jobs, id)
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if task.failed {
				response.Output = append(response.Output, shellFailure("The workspace runner could not complete the command.").Output[0])
				break
			}
			result := task.result
			outcome := shellOutcome{Type: "exit", ExitCode: result.ExitCode}
			if result.TimedOut {
				outcome = shellOutcome{Type: "timeout"}
			}
			response.Output = append(response.Output, shellOutput{Stdout: result.Stdout, Stderr: result.Stderr, Outcome: outcome})
			if result.TimedOut {
				break
			}
		}
		return response, nil
	}
	control := Tool{Title: "Running command", MaxResultBytes: maxToolResultBudget, ToolDefinition: ToolDefinition{
		Name: "running_command", Description: "Wait for new command output or stop a command in this run.",
		Parameters: json.RawMessage(`{"type":"object","properties":{"id":{"type":"integer","minimum":1},"action":{"type":"string","enum":["wait","stop"]},"seconds":{"type":["integer","null"],"minimum":5,"maximum":300}},"required":["id","action"],"additionalProperties":false}`),
	}, Call: controlCommand}
	return []Tool{shell, control}, nil
}

// controlCommand accepts only this turn's local IDs. A restored turn cannot
// accidentally continue a shell from another request.
func controlCommand(ctx context.Context, data json.RawMessage) (any, error) {
	var input struct {
		ID      int
		Action  string
		Seconds *int
	}
	if json.Unmarshal(data, &input) != nil || input.ID < 1 || input.Action != "stop" && input.Action != "wait" || input.Seconds != nil && (*input.Seconds < 5 || *input.Seconds > 300) {
		return nil, errors.New("invalid running command action")
	}
	scope, _ := ctx.Value(commandScopeKey{}).(*commandScope)
	if scope == nil || scope.jobs[input.ID] == nil {
		return "No such command in this run.", nil
	}
	job := scope.jobs[input.ID]
	window := time.Minute
	if input.Seconds != nil {
		window = time.Duration(*input.Seconds) * time.Second
	}
	if input.Action == "stop" {
		job.cancel()
		window = 10 * time.Second
	}
	if !job.checkIn(ctx, window) {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return fmt.Sprintf("Command %d still running.\n%s", input.ID, job.take()), nil
	}
	delete(scope.jobs, input.ID)
	output := job.take()
	status := "finished"
	switch {
	case input.Action == "stop":
		status = "stopped"
	case job.failed:
		status = "failed"
	case job.result.TimedOut:
		status = "timed out"
	case job.result.ExitCode != nil:
		status = fmt.Sprintf("exited with code %d", *job.result.ExitCode)
	}
	if !job.emitted && !job.failed {
		output = job.result.Stdout + "\n" + job.result.Stderr
	}
	return fmt.Sprintf("Command %d %s.\n%s", input.ID, status, output), nil
}
