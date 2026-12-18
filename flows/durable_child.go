package flows

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/queue"
)

const maxFlowWaitDepth = 8

// runOutcome is a terminal decision. An absent outcome leaves the run open.
type runOutcome struct {
	output  Values
	failure error
}

// isFlowCall identifies the built-in steps that use the application's resolver.
func isFlowCall(step *CompiledStep) bool {
	return step != nil && (step.Type == "flow.run" || step.Type == "flow.start")
}

// CheckDefinition checks a graph and its direct child input contracts before
// the application saves it. Workers still resolve and validate child inputs
// against the definition available at execution time.
func (service *Durable) CheckDefinition(ctx context.Context, definition Definition) error {
	graph, err := service.compiler.Compile(definition)
	if err != nil {
		return err
	}
	failure := &DefinitionError{}
	for _, step := range graph.Steps {
		if !isFlowCall(step) {
			continue
		}
		path := "steps." + step.Name
		if step.Flow == definition.Name {
			if step.Type == "flow.run" {
				failure.add(path+".flow", "a flow cannot wait on itself")
			}
			continue
		}
		child, err := service.lookupChild(ctx, step.Flow)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			failure.add(path+".flow", fmt.Sprintf("cannot resolve flow %q", step.Flow))
			continue
		}
		for _, key := range slices.Sorted(maps.Keys(step.Config)) {
			if _, declared := child.Inputs[key]; !declared {
				failure.add(path+".config."+key, fmt.Sprintf("%s has no input %q", step.Flow, key))
			}
		}
		for _, key := range slices.Sorted(maps.Keys(child.Inputs)) {
			field := child.Inputs[key]
			if _, supplied := step.Config[key]; !supplied && field.Required && field.Default == nil {
				failure.add(path+".config."+key, fmt.Sprintf("%s needs %q", step.Flow, key))
			}
		}
	}
	if len(failure.Issues) > 0 {
		return failure
	}
	return nil
}

// lookupChild keeps both source checking and execution within the app's catalogue.
func (service *Durable) lookupChild(ctx context.Context, name string) (Definition, error) {
	if service.opts.ResolveFlow == nil {
		return Definition{}, errors.New("flow resolver is unavailable")
	}
	definition, err := service.opts.ResolveFlow(ctx, name)
	if err != nil {
		return Definition{}, err
	}
	if definition.Name != name {
		return Definition{}, fmt.Errorf("resolved definition does not match %q", name)
	}
	return definition, nil
}

// prepareChild resolves the current definition and its step settings outside
// the SQL transaction. The child sees the same input validation as a root run.
func (service *Durable) prepareChild(ctx context.Context, step *CompiledStep, scope referenceScope) (*preparedGraph, error) {
	resolved, err := scope.resolve(step.Config, false)
	if err != nil {
		return nil, err
	}
	input, _ := asObject(resolved)
	definition, err := service.lookupChild(ctx, step.Flow)
	if err != nil {
		return nil, err
	}
	return service.prepare(definition, input)
}

// startChild publishes the child and the parent's link together. An awaited
// child may finish during admission when its graph has no runnable steps.
func (service *Durable) startChild(ctx context.Context, tx *queue.Transaction, job stepJob, step *CompiledStep, child *preparedGraph, depth int, env map[string]string) (StepResult, error) {
	id, err := db.NewID()
	if err != nil {
		return StepResult{}, err
	}
	lineage := runLineage{}
	result := StepResult{Status: "completed", Output: Values{"runId": id}}
	if step.Type == "flow.run" {
		lineage = runLineage{parentRunID: job.RunID, parentStep: job.Step, waitDepth: depth + 1}
		if _, err := tx.SQL().ExecContext(ctx, `UPDATE db3_go_flow_steps SET state='waiting',nested_run_id=?,updated_at=UTC_TIMESTAMP(6)
			WHERE run_id=? AND name=?`, id, job.RunID, job.Step); err != nil {
			return StepResult{}, err
		}
		label := workflowStepName(step, job.Step)
		if err := appendRunEvent(ctx, tx.SQL(), job.RunID, job.Step, "step.waiting", label+" is waiting for "+step.Flow+".", nil); err != nil {
			return StepResult{}, err
		}
		if err := appendRunEvent(ctx, tx.SQL(), job.RunID, job.Step, "nested.started", label+" started "+step.Flow+".",
			Values{"childRunId": id}); err != nil {
			return StepResult{}, err
		}
		result = StepResult{Status: "waiting"}
	}
	outcome, err := service.insertRun(ctx, tx, id, child, lineage, env)
	if err != nil {
		return StepResult{}, err
	}
	return result, service.finishTree(ctx, tx, id, outcome, env)
}

// finishTree writes a terminal result and resolves each affected parent in the
// same commit. Completion locks travel from an existing child to its parent.
// Starting a child only writes a fresh run, so no worker takes an inverse lock.
func (service *Durable) finishTree(ctx context.Context, tx *queue.Transaction, id string, outcome *runOutcome, env map[string]string) error {
	for outcome != nil {
		if err := finishRun(ctx, tx.SQL(), id, outcome); err != nil {
			return err
		}
		var parentRunID, parentStep sql.NullString
		if err := tx.SQL().QueryRowContext(ctx, "SELECT parent_run_id,parent_step FROM db3_go_flow_runs WHERE id=?", id).
			Scan(&parentRunID, &parentStep); err != nil {
			return err
		}
		if !parentRunID.Valid {
			return nil
		}
		job := stepJob{RunID: parentRunID.String, Step: parentStep.String}
		parentStatus, source, input, states, err := loadLockedRun(ctx, tx.SQL(), job.RunID)
		if err != nil {
			return err
		}
		current := states[job.Step]
		if terminalRun(parentStatus) || current.Status != "waiting" || current.NestedRunID != id {
			return nil
		}
		graph, err := service.loadGraph(source)
		if err != nil {
			return err
		}
		step := graph.ByName[job.Step]
		result := parentResult(step, outcome)
		if err := writeStepResult(ctx, tx.SQL(), job, result, outcome.failure); err != nil {
			return err
		}
		label := workflowStepName(step, job.Step)
		kind, message := "nested.completed", label+" finished."
		if outcome.failure != nil {
			kind = "nested.failed"
			message = label + " failed: " + workflowFailure(outcome.failure).Message
		}
		if err := appendRunEvent(ctx, tx.SQL(), job.RunID, job.Step, kind, message, Values{"childRunId": id}); err != nil {
			return err
		}
		id = job.RunID
		if result.Status == "failed" && result.Exit == "" {
			continue
		}
		current.StepResult = result
		states[job.Step] = current
		outcome, err = service.advance(ctx, tx, id, graph, states, referenceScope{input: input, env: env})
		if err != nil {
			return err
		}
	}
	return nil
}

// parentResult converts a child outcome into the result of the waiting step.
func parentResult(step *CompiledStep, outcome *runOutcome) StepResult {
	if outcome.failure == nil {
		return StepResult{Status: "completed", Output: outcome.output}
	}
	if hasErrorEdge(step) {
		return routedFailure(outcome.failure)
	}
	return StepResult{Status: "failed"}
}
