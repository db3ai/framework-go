package flows

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
)

const maxPayloadBytes = 1 << 20

// Handler executes an installed block with validated detached input and config.
// Return StepError for a reviewed public error that may reach an error branch.
type Handler func(ctx context.Context, input, config Values) (BlockResult, error)

// BlockResult carries one step's output and its optional named exit.
type BlockResult struct {
	Exit   string
	Output Values
}

// StepError carries a safe message for an application-authored recovery route.
type StepError struct{ Message string }

// Error returns the message the caller has approved for workflow history.
func (err *StepError) Error() string { return err.Message }

// StepResult provides public outcomes for each completed, failed or skipped step.
type StepResult struct {
	Status string `json:"status"`
	Exit   string `json:"exit,omitempty"`
	Output Values `json:"output"`
}

// RunResult is returned when an inline run reaches its validated public outputs.
type RunResult struct {
	Output Values                `json:"output"`
	Steps  map[string]StepResult `json:"steps"`
}

// RunInline executes v2 branch, join and recovery semantics within a caller's
// lifetime. It is intended for previews and local work that can be discarded.
// The caller owns cancellation and provides the settings and secrets this run
// may resolve. External trigger delivery and child-flow execution need a host.
func (graph *Graph) RunInline(ctx context.Context, input Values, env map[string]string) (*RunResult, error) {
	normalized, err := validateValues(input, graph.Definition.Inputs, "input")
	if err != nil {
		return nil, err
	}
	for _, step := range graph.Steps {
		if step.Block.Run == nil {
			return nil, fmt.Errorf("step %q requires an execution adapter", step.Name)
		}
	}
	result := &RunResult{Steps: make(map[string]StepResult, len(graph.Steps))}
	scope := referenceScope{input: normalized, steps: result.Steps, env: env}
	for _, step := range graph.Steps {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !slices.ContainsFunc(step.Incoming, scope.edgeTaken) {
			result.Steps[step.Name] = StepResult{Status: "skipped"}
			continue
		}
		current, err := step.execute(inStep(ctx, StepContext{StepName: step.Name}), scope)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if err != nil {
			if !slices.ContainsFunc(step.Outgoing, func(edge Edge) bool { return edge.Exit == ErrorExit }) {
				return nil, err
			}
			current = routedFailure(err)
		}
		result.Steps[step.Name] = current
	}
	result.Output, err = graph.resolveOutput(scope)
	if err != nil {
		return nil, err
	}
	return result, nil
}

// resolveOutput evaluates the same public contract for previews and SQL runs.
func (graph *Graph) resolveOutput(scope referenceScope) (Values, error) {
	outputs := make(Fields, len(graph.Definition.Outputs))
	values := make(Values, len(graph.Definition.Outputs))
	for name, output := range graph.Definition.Outputs {
		outputs[name] = output.Field
		resolved, err := scope.resolve(output.Value, true)
		if err != nil {
			return nil, err
		}
		values[name] = resolved
	}
	return validateValues(values, outputs, "outputs")
}

// routedFailure exposes only an app-approved message to an error exit.
func routedFailure(err error) StepResult {
	failure := workflowFailure(err)
	return StepResult{Status: "failed", Exit: ErrorExit, Output: Values{"error": Values{"name": failure.Name, "message": failure.Message}}}
}

// execute validates settings and output at the application block boundary.
func (step *CompiledStep) execute(ctx context.Context, scope referenceScope) (StepResult, error) {
	zero := StepResult{}
	input, err := scope.resolveFields(step.Config, step.Block.Inputs, "steps."+step.Name+".input")
	if err != nil {
		return zero, err
	}
	config, err := scope.resolveFields(step.Config, step.Block.Config, "steps."+step.Name+".config")
	if err != nil {
		return zero, err
	}
	result, err := step.Block.Run(ctx, input, config)
	if err != nil {
		return zero, err
	}
	if (len(step.Exits) == 0 && result.Exit != "") || (len(step.Exits) > 0 && !slices.Contains(step.Exits, result.Exit)) {
		return zero, fmt.Errorf("step %q returned an undeclared exit", step.Name)
	}
	output, err := validateValues(result.Output, step.Outputs, "steps."+step.Name+".output")
	if err != nil {
		return zero, err
	}
	return StepResult{Status: "completed", Exit: result.Exit, Output: output}, nil
}

// validateValues applies nullish defaults and detaches callback data before it
// is available to later steps. It rejects undeclared or non-JSON output.
func validateValues(input Values, fields Fields, path string) (Values, error) {
	for _, name := range slices.Sorted(maps.Keys(input)) {
		if _, allowed := fields[name]; !allowed {
			return nil, fmt.Errorf("%s.%s is not declared", path, name)
		}
	}
	values := make(Values, len(fields))
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		field := fields[name]
		value := input[name]
		if value == nil && field.Default != nil {
			if err := json.Unmarshal(field.Default, &value); err != nil {
				return nil, fmt.Errorf("%s.%s has an invalid default", path, name)
			}
		}
		if value == nil {
			if field.Required {
				return nil, fmt.Errorf("%s.%s is required", path, name)
			}
		} else if !matchesField(value, field) {
			return nil, fmt.Errorf("%s.%s must be %s", path, name, field.Type)
		}
		values[name] = value
	}
	data, err := json.Marshal(values)
	if err != nil || len(data) > maxPayloadBytes {
		return nil, fmt.Errorf("%s exceeds the flow payload limit or is not JSON", path)
	}
	var detached Values
	if err := json.Unmarshal(data, &detached); err != nil {
		return nil, fmt.Errorf("%s cannot be represented as JSON", path)
	}
	return detached, nil
}
