package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// ProducerCommand is a validated dispatch or retry invocation from a trusted operator console.
type ProducerCommand struct {
	action  string
	operand string
	payload json.RawMessage
	options RetryOptions
	help    bool
}

// ProducerReceipt describes a committed console submission without exposing its payload.
type ProducerReceipt struct {
	ID      string
	Job     JobType
	Queue   string
	RetryOf string
}

// ProducerBackend adapts console submission to an independently linked durable queue.
type ProducerBackend interface {
	// DispatchFromConsole submits the named payload to the requested queue and returns its delivery ID.
	DispatchFromConsole(context.Context, string, string, json.RawMessage, RetryOptions) (string, error)
	// RetryFromConsole publishes a new delivery from the backend's retained failure ID.
	RetryFromConsole(context.Context, string, RetryOptions) (string, error)
}

// String renders the command's acknowledgement for a terminal operator.
func (receipt ProducerReceipt) String() string {
	if receipt.RetryOf != "" {
		return fmt.Sprintf("[queue] Retried failed job %s as job %s.", receipt.RetryOf, receipt.ID)
	}
	return fmt.Sprintf("[queue] Dispatched %s as job %s.", receipt.Job.Name, receipt.ID)
}

// ProducerHelp documents the durable queue operator commands and their options.
const ProducerHelp = `Queue commands

  queue:make-job NAME
  queue:dispatch JOB [JSON_OBJECT] [--queue=NAME] [--delay=SECONDS] [--tries=COUNT]
  queue:failed [--limit=COUNT]
  queue:retry FAILED_JOB_ID [--queue=NAME] [--delay=SECONDS] [--tries=COUNT]`

// ParseProducerCommand validates command arguments before the caller opens a database.
func ParseProducerCommand(args []string) (ProducerCommand, error) {
	if len(args) == 0 {
		return ProducerCommand{}, errors.New("a queue command is required")
	}
	command := ProducerCommand{action: args[0]}
	if args[0] == "queue:help" && len(args) == 1 {
		command.help = true
		return command, nil
	}
	if command.action != "queue:dispatch" && command.action != "queue:retry" {
		return ProducerCommand{}, fmt.Errorf("unknown queue command %q", command.action)
	}
	var positionals []string
	seen := make(map[string]bool, 3)
	for index := 1; index < len(args); index++ {
		argument := args[index]
		if argument == "--" {
			positionals = append(positionals, args[index+1:]...)
			break
		}
		if argument == "--help" || argument == "-h" {
			command.help = true
			return command, nil
		}
		if !strings.HasPrefix(argument, "--") {
			positionals = append(positionals, argument)
			continue
		}
		name, value, attached := strings.Cut(strings.TrimPrefix(argument, "--"), "=")
		if seen[name] {
			return ProducerCommand{}, fmt.Errorf("option --%s must only be passed once", name)
		}
		seen[name] = true
		if !attached {
			index++
			if index >= len(args) || strings.HasPrefix(args[index], "--") {
				return ProducerCommand{}, fmt.Errorf("option --%s needs a value", name)
			}
			value = args[index]
		}
		if err := command.setOption(name, value); err != nil {
			return ProducerCommand{}, err
		}
	}
	if command.action == "queue:retry" {
		if len(positionals) != 1 {
			return ProducerCommand{}, errors.New("queue:retry requires one failed job ID")
		}
		if !identifier(positionals[0], 120) {
			return ProducerCommand{}, ErrFailedJobNotFound
		}
	} else {
		if len(positionals) < 1 || len(positionals) > 2 || !identifier(positionals[0], 120) {
			return ProducerCommand{}, errors.New("queue:dispatch requires a job name and an optional JSON object")
		}
		command.payload = json.RawMessage(`{}`)
		if len(positionals) == 2 {
			payload := strings.TrimSpace(positionals[1])
			if !strings.HasPrefix(payload, "{") || !json.Valid([]byte(payload)) || len(payload) > 256<<10 {
				return ProducerCommand{}, errors.New("job data must be a JSON object of at most 256 KiB")
			}
			command.payload = json.RawMessage(payload)
		}
	}
	command.operand = positionals[0]
	return command, nil
}

// setOption checks destination, delay and retry budget using the durable Go queue's bounds.
func (command *ProducerCommand) setOption(name, value string) error {
	switch name {
	case "queue":
		if !identifier(value, 80) {
			return errors.New("invalid named queue")
		}
		command.options.Queue = value
	case "delay":
		seconds, err := strconv.ParseFloat(value, 64)
		if err != nil || !(seconds >= 0 && seconds <= (7*24*time.Hour).Seconds()) {
			return errors.New("--delay must be a number of seconds between zero and seven days")
		}
		command.options.Delay = time.Duration(seconds * float64(time.Second))
	case "tries":
		tries, err := strconv.Atoi(value)
		if err != nil || tries < 1 || tries > 100 {
			return errors.New("--tries must be an integer from 1 through 100")
		}
		command.options.MaxAttempts = tries
	default:
		return fmt.Errorf("unknown queue option --%s", name)
	}
	return nil
}

// ShowsHelp reports whether the invocation needs documentation only.
func (command ProducerCommand) ShowsHelp() bool { return command.help }

// IsRetry reports whether the operator is replaying a persisted failure.
func (command ProducerCommand) IsRetry() bool { return command.action == "queue:retry" }

// DispatchName returns the named job to admit. Retry commands have no new job name.
func (command ProducerCommand) DispatchName() string {
	if command.action == "queue:dispatch" {
		return command.operand
	}
	return ""
}

// Execute commits one delivery using the currently admitted compiled job contracts.
// Dispatch selects the highest declared payload version. Replay retains the original registered version.
func (command ProducerCommand) Execute(ctx context.Context, work *Queue, jobs []JobType, defaultQueue string) (ProducerReceipt, error) {
	if work == nil || command.operand == "" {
		return ProducerReceipt{}, errors.New("a validated queue command and opened queue are required")
	}
	if command.IsRetry() {
		allowed := make(map[JobType]struct{}, len(jobs))
		for _, job := range jobs {
			if !job.Valid() {
				return ProducerReceipt{}, errors.New("invalid queue job declaration")
			}
			allowed[job] = struct{}{}
		}
		return work.retryFailed(ctx, "", command.operand, command.options, allowed)
	}
	var version uint32
	for _, job := range jobs {
		if !job.Valid() {
			return ProducerReceipt{}, errors.New("invalid queue job declaration")
		}
		if job.Name == command.operand {
			version = max(version, job.Version)
		}
	}
	if version == 0 {
		return ProducerReceipt{}, errors.New("job is not declared by an active app")
	}
	destination := command.destination(defaultQueue)
	id, err := work.Dispatch(ctx, destination, command.operand, version, command.payload, Options{
		Delay: command.options.Delay, MaxAttempts: command.options.MaxAttempts,
	})
	if err != nil {
		return ProducerReceipt{}, err
	}
	return ProducerReceipt{ID: id, Job: JobType{Name: command.operand, Version: version}, Queue: destination}, nil
}

// ExecuteWithBackend submits the same validated command to an app-provided adapter.
func (command ProducerCommand) ExecuteWithBackend(ctx context.Context, backend ProducerBackend, defaultQueue string) (ProducerReceipt, error) {
	if backend == nil || command.operand == "" {
		return ProducerReceipt{}, errors.New("a validated queue command and opened queue are required")
	}
	if command.IsRetry() {
		id, err := backend.RetryFromConsole(ctx, command.operand, command.options)
		if err != nil {
			return ProducerReceipt{}, err
		}
		return ProducerReceipt{ID: id, RetryOf: command.operand}, nil
	}
	destination := command.destination(defaultQueue)
	id, err := backend.DispatchFromConsole(ctx, destination, command.operand, command.payload, command.options)
	if err != nil {
		return ProducerReceipt{}, err
	}
	return ProducerReceipt{ID: id, Queue: destination, Job: JobType{Name: command.operand}}, nil
}

// destination resolves the queue for new dispatches while replays inherit their stored queue.
func (command ProducerCommand) destination(defaultQueue string) string {
	if command.options.Queue != "" {
		return command.options.Queue
	}
	if defaultQueue != "" {
		return defaultQueue
	}
	return "default"
}
