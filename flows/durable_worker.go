package flows

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/queue"
)

type stepJob struct {
	RunID string `json:"runId"`
	Step  string `json:"step"`
}

var errUnexpectedWorkflowDelivery = errors.New("unexpected workflow delivery")

// ProcessOne handles at most one leased delivery or recovers one previously
// exhausted delivery. It launches no polling loop. The caller supplies the
// settings that this application worker is authorized to resolve.
func (service *Durable) ProcessOne(ctx context.Context, env map[string]string) (bool, error) {
	lease, err := service.queue.Claim(ctx, service.opts.Queue, service.opts.LeaseFor)
	if err != nil {
		return false, err
	}
	if lease == nil {
		return service.recoverExhausted(ctx, env)
	}
	processed, err := service.processClaimed(ctx, *lease, env)
	return processed && err != errUnexpectedWorkflowDelivery, err
}

// LeaseHandler runs a reserved workflow delivery through its application settlement.
func (service *Durable) LeaseHandler(env map[string]string) queue.LeaseHandler {
	return queue.LeaseHandler{LeaseFor: service.opts.LeaseFor, Handle: func(ctx context.Context, lease queue.Lease) (bool, error) {
		processed, err := service.processClaimed(ctx, lease, env)
		return processed && (err == nil || err == errUnexpectedWorkflowDelivery), err
	}}
}

// ExpiredRecovery reconciles a terminal lease with the durable workflow graph.
func (service *Durable) ExpiredRecovery(env map[string]string) queue.QueueRecovery {
	return func(ctx context.Context) (bool, error) { return service.recoverExhausted(ctx, env) }
}

// processClaimed shares execution between dedicated workers and selected pools.
func (service *Durable) processClaimed(ctx context.Context, lease queue.Lease, env map[string]string) (bool, error) {
	if lease.Name == scheduledStartJobName {
		return service.processScheduledStart(ctx, lease, lease.Deadline())
	}
	var job stepJob
	if lease.Name != durableJobName || lease.Version != durableJobVersion || json.Unmarshal(lease.Payload, &job) != nil ||
		!db.ValidID(job.RunID) || !graphName.MatchString(job.Step) {
		if err := service.queue.Finish(ctx, lease, false, service.opts.RetryAfter); err != nil {
			return false, errors.Join(errUnexpectedWorkflowDelivery, err)
		}
		return true, errUnexpectedWorkflowDelivery
	}
	graph, scope, err := service.beginAttempt(ctx, lease, job)
	if err != nil || graph == nil {
		return err == nil, err
	}
	scope.env = env
	execution, cancel := context.WithDeadline(ctx, lease.Deadline())
	execution = inStep(execution, StepContext{
		RunID: job.RunID, StepName: job.Step,
		log: func(ctx context.Context, level LogLevel, message string, data any) error {
			return service.logStep(ctx, job, lease, level, message, data)
		},
	})
	result, child, blockErr := service.executeDurable(execution, graph.ByName[job.Step], scope)
	if execution.Err() != nil {
		blockErr = execution.Err()
	}
	cancel()
	if err := service.settle(ctx, lease, job, graph, scope, result, child, blockErr); err != nil {
		return false, err
	}
	return true, nil
}

// beginAttempt marks a running step only under its actual lease. Provider
// work starts after the locking transaction has committed.
func (service *Durable) beginAttempt(ctx context.Context, lease queue.Lease, job stepJob) (*Graph, referenceScope, error) {
	var empty referenceScope
	// A reclaimed attempt must not replace the current step's attempt metadata.
	tx, err := service.queue.Begin(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, empty, err
	}
	defer tx.SQL().Rollback()
	status, source, input, states, err := loadLockedRun(ctx, tx.SQL(), job.RunID)
	if err != nil {
		return nil, empty, err
	}
	if terminalRun(status) {
		if err := tx.Finish(ctx, lease, true, 0); err != nil {
			return nil, empty, err
		}
		return nil, empty, tx.SQL().Commit()
	}
	state := states[job.Step]
	if state.jobID != lease.ID || (state.Status != "queued" && state.Status != "running") {
		return nil, empty, errors.New("job is not the current delivery for this workflow step")
	}
	if err := tx.CheckLease(ctx, lease); err != nil {
		return nil, empty, err
	}
	graph, err := service.loadGraph(source)
	if err != nil {
		return nil, empty, err
	}
	scope := referenceScope{input: input, steps: stepResults(states)}
	step := graph.ByName[job.Step]
	if step == nil {
		return nil, empty, errors.New("workflow step is missing from its accepted definition")
	}
	label := workflowStepName(step, job.Step)
	captured := recordedStepSettings(scope, step.Config)
	if _, err := tx.SQL().ExecContext(ctx, `UPDATE db3_go_flow_steps SET state='running',attempt=?,
		captured_input=?,failure=NULL,started_at=UTC_TIMESTAMP(6),completed_at=NULL,updated_at=UTC_TIMESTAMP(6)
		WHERE run_id=? AND name=?`, lease.Attempts, captured, job.RunID, job.Step); err != nil {
		return nil, empty, err
	}
	if status == "queued" {
		if _, err := tx.SQL().ExecContext(ctx, "UPDATE db3_go_flow_runs SET status='running',started_at=UTC_TIMESTAMP(6) WHERE id=?", job.RunID); err != nil {
			return nil, empty, err
		}
		if err := appendRunEvent(ctx, tx.SQL(), job.RunID, "", "run.started", "Run started with "+label+".", nil); err != nil {
			return nil, empty, err
		}
	}
	if err := appendRunEvent(ctx, tx.SQL(), job.RunID, job.Step, "step.started", label+" started.",
		Values{"attempt": lease.Attempts}); err != nil {
		return nil, empty, err
	}
	if err := tx.CheckLease(ctx, lease); err != nil {
		return nil, empty, err
	}
	if err := tx.SQL().Commit(); err != nil {
		return nil, empty, err
	}
	return graph, scope, nil
}

// settle publishes output, the actual lease outcome and newly ready jobs in
// the same transaction. A failed fence cannot leave visible step writes.
func (service *Durable) settle(ctx context.Context, lease queue.Lease, job stepJob, graph *Graph, scope referenceScope, result StepResult, child *preparedGraph, failure error) error {
	// A join can be queued once even when two predecessors finish at the same time.
	tx, err := service.queue.Begin(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.SQL().Rollback()
	var status string
	var depth int
	if err := tx.SQL().QueryRowContext(ctx, "SELECT status,wait_depth FROM db3_go_flow_runs WHERE id=? FOR UPDATE", job.RunID).Scan(&status, &depth); err != nil {
		return err
	}
	if terminalRun(status) {
		if err := tx.Finish(ctx, lease, true, 0); err != nil {
			return err
		}
		return tx.SQL().Commit()
	}
	step := graph.ByName[job.Step]
	if child != nil && step.Type == "flow.run" && depth+1 >= maxFlowWaitDepth {
		failure = &StepError{Message: "Flows may wait on other flows at most 8 deep."}
	}
	last, routed := false, false
	if failure != nil {
		retried, err := tx.Retry(ctx, lease, service.opts.RetryAfter)
		if err != nil {
			return err
		}
		last = !retried
		routed = last && hasErrorEdge(step)
	}
	switch {
	case failure == nil || routed:
		err = tx.Finish(ctx, lease, true, 0)
	case last:
		err = tx.Fail(ctx, lease)
	}
	if err != nil {
		return err
	}
	switch {
	case failure == nil && child != nil:
		result, err = service.startChild(ctx, tx, job, step, child, depth, scope.env)
		if err != nil {
			return err
		}
		if result.Status == "waiting" {
			return tx.SQL().Commit()
		}
	case failure == nil:
	case routed:
		result = routedFailure(failure)
	case last:
		result = StepResult{Status: "failed"}
	default:
		result = StepResult{Status: "queued"}
	}
	if err := writeStepResult(ctx, tx.SQL(), job, result, failure); err != nil {
		return err
	}
	if err := appendStepOutcome(ctx, tx.SQL(), job, workflowStepName(step, job.Step), result, failure, lease.Attempts); err != nil {
		return err
	}
	if failure != nil && last && !routed {
		if err := service.finishTree(ctx, tx, job.RunID, &runOutcome{failure: failure}, scope.env); err != nil {
			return err
		}
	} else if failure == nil || routed {
		states, err := readSteps(ctx, tx.SQL(), job.RunID)
		if err != nil {
			return err
		}
		if err := service.advanceRun(ctx, tx, job.RunID, graph, states, scope); err != nil {
			return err
		}
	}
	return tx.SQL().Commit()
}

// advance queues or skips a pending step after all incoming edges are decided.
// The caller serializes advancement by owning the run row.
func (service *Durable) advance(ctx context.Context, tx *queue.Transaction, id string, graph *Graph, states map[string]DurableStep, scope referenceScope) (*runOutcome, error) {
	scope.steps = stepResults(states)
	open := false
	for _, step := range graph.Steps {
		current := scope.steps[step.Name]
		if current.Status != "pending" {
			open = open || current.Status == "queued" || current.Status == "running" || current.Status == "waiting"
			continue
		}
		if slices.ContainsFunc(step.Incoming, scope.edgeOpen) {
			open = true
			continue
		}
		job := stepJob{RunID: id, Step: step.Name}
		if !slices.ContainsFunc(step.Incoming, scope.edgeTaken) {
			skipped := StepResult{Status: "skipped"}
			if err := writeStepResult(ctx, tx.SQL(), job, skipped, nil); err != nil {
				return nil, err
			}
			if err := appendStepOutcome(ctx, tx.SQL(), job, workflowStepName(step, job.Step), skipped, nil, 0); err != nil {
				return nil, err
			}
			scope.steps[step.Name] = skipped
			continue
		}
		payload, err := json.Marshal(job)
		if err != nil {
			return nil, err
		}
		jobID, err := tx.Dispatch(ctx, service.opts.Queue, durableJobName, durableJobVersion, payload, queue.Options{
			MaxAttempts: service.opts.MaxAttempts, IdempotencyKey: "flow:" + id + ":" + step.Name,
			FailOnExpiredFinalAttempt: service.opts.FailOnExpiredFinalAttempt,
		})
		if err != nil {
			return nil, err
		}
		if _, err := tx.SQL().ExecContext(ctx, "UPDATE db3_go_flow_steps SET state='queued',job_id=?,updated_at=UTC_TIMESTAMP(6) WHERE run_id=? AND name=?",
			jobID, id, step.Name); err != nil {
			return nil, err
		}
		if err := appendRunEvent(ctx, tx.SQL(), id, step.Name, "step.queued", workflowStepName(step, step.Name)+" queued.",
			Values{"queue": service.opts.Queue, "queueJobId": jobID}); err != nil {
			return nil, err
		}
		scope.steps[step.Name] = StepResult{Status: "queued"}
		open = true
	}
	if open {
		return nil, nil
	}
	output, err := graph.resolveOutput(scope)
	return &runOutcome{output: output, failure: err}, nil
}

// advanceRun publishes any terminal outcome to waiting ancestors before committing.
func (service *Durable) advanceRun(ctx context.Context, tx *queue.Transaction, id string, graph *Graph, states map[string]DurableStep, scope referenceScope) error {
	outcome, err := service.advance(ctx, tx, id, graph, states, scope)
	if err != nil {
		return err
	}
	return service.finishTree(ctx, tx, id, outcome, scope.env)
}

// recoverExhausted routes the final attempt if its worker disappeared before
// acknowledging. A queue claim first marks expired final leases as failed.
func (service *Durable) recoverExhausted(ctx context.Context, env map[string]string) (bool, error) {
	var job stepJob
	var attempt int
	err := service.pool.QueryRowContext(ctx, `SELECT s.run_id,s.name,j.attempts FROM db3_go_flow_steps s
		JOIN db3_go_jobs j ON j.id=s.job_id JOIN db3_go_flow_runs r ON r.id=s.run_id
		WHERE s.state IN ('queued','running') AND r.status IN ('queued','running')
		AND j.queue_name=? AND j.job_name=? AND j.version=1 AND j.state='failed'
		ORDER BY s.run_id,s.position LIMIT 1`, service.opts.Queue, durableJobName).
		Scan(&job.RunID, &job.Step, &attempt)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	// An expired delivery can settle once. Sibling workers recheck the step
	// under the run lock before routing its error exit.
	tx, err := service.queue.Begin(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, err
	}
	defer tx.SQL().Rollback()
	status, source, input, states, err := loadLockedRun(ctx, tx.SQL(), job.RunID)
	if err != nil {
		return false, err
	}
	current := states[job.Step]
	if terminalRun(status) || (current.Status != "queued" && current.Status != "running") {
		return true, tx.SQL().Commit()
	}
	expired := &StepError{Message: "The final attempt expired."}
	result := StepResult{Status: "failed"}
	graph, compileErr := service.loadGraph(source)
	var step *CompiledStep
	if compileErr == nil {
		step = graph.ByName[job.Step]
	}
	if hasErrorEdge(step) {
		result = routedFailure(expired)
	}
	if _, err := tx.SQL().ExecContext(ctx, "UPDATE db3_go_flow_steps SET attempt=? WHERE run_id=? AND name=?",
		attempt, job.RunID, job.Step); err != nil {
		return false, err
	}
	if err := writeStepResult(ctx, tx.SQL(), job, result, expired); err != nil {
		return false, err
	}
	if err := appendStepOutcome(ctx, tx.SQL(), job, workflowStepName(step, job.Step), result, expired, attempt); err != nil {
		return false, err
	}
	if result.Exit == "" {
		err = service.finishTree(ctx, tx, job.RunID, &runOutcome{failure: expired}, env)
	} else {
		current.StepResult = result
		current.Attempt = attempt
		states[job.Step] = current
		err = service.advanceRun(ctx, tx, job.RunID, graph, states, referenceScope{input: input, env: env})
	}
	if err != nil {
		return false, err
	}
	return true, tx.SQL().Commit()
}

// loadLockedRun reads source, input and step rows after locking the run.
func loadLockedRun(ctx context.Context, tx *sql.Tx, id string) (string, []byte, Values, map[string]DurableStep, error) {
	var status string
	var source, data []byte
	if err := tx.QueryRowContext(ctx, "SELECT status,source,input FROM db3_go_flow_runs WHERE id=? FOR UPDATE", id).
		Scan(&status, &source, &data); err != nil {
		return "", nil, nil, nil, err
	}
	var input Values
	if err := json.Unmarshal(data, &input); err != nil {
		return "", nil, nil, nil, err
	}
	steps, err := readSteps(ctx, tx, id)
	return status, source, input, steps, err
}

// loadGraph compiles the immutable stored definition against installed blocks.
func (service *Durable) loadGraph(source []byte) (*Graph, error) {
	var definition Definition
	if err := json.Unmarshal(source, &definition); err != nil {
		return nil, err
	}
	return service.compiler.Compile(definition)
}

// executeDurable resolves a child snapshot or runs a callback outside SQL
// locks. A panic follows the same retry policy as other callback failures.
func (service *Durable) executeDurable(ctx context.Context, step *CompiledStep, scope referenceScope) (result StepResult, child *preparedGraph, failure error) {
	defer func() {
		if recover() != nil {
			failure = errors.New("workflow callback panicked")
		}
	}()
	if isFlowCall(step) {
		child, failure = service.prepareChild(ctx, step, scope)
		return result, child, failure
	}
	if step == nil || step.Block.Run == nil {
		return result, nil, errors.New("workflow callback is unavailable")
	}
	result, failure = step.execute(ctx, scope)
	return result, nil, failure
}

// writeStepResult records the outcome linked to the caller's locked run.
func writeStepResult(ctx context.Context, tx *sql.Tx, job stepJob, result StepResult, failure error) error {
	var data []byte
	if result.Output != nil {
		var err error
		data, err = json.Marshal(result.Output)
		if err != nil {
			return err
		}
	}
	var diagnostic []byte
	if failure != nil {
		var err error
		diagnostic, err = encodeHistoryValue(workflowFailure(failure))
		if err != nil {
			return err
		}
	}
	_, err := tx.ExecContext(ctx, `UPDATE db3_go_flow_steps SET state=?,exit_name=NULLIF(?,''),output=?,failure=?,
		completed_at=IF(? IN ('completed','failed','skipped'),UTC_TIMESTAMP(6),NULL),updated_at=UTC_TIMESTAMP(6)
		WHERE run_id=? AND name=?`, result.Status, result.Exit, data, diagnostic, result.Status, job.RunID, job.Step)
	return err
}

// finishRun records a final outcome once, alongside the last step transition.
func finishRun(ctx context.Context, tx *sql.Tx, id string, outcome *runOutcome) error {
	var data []byte
	if outcome.output != nil {
		var err error
		data, err = json.Marshal(outcome.output)
		if err != nil {
			return err
		}
	}
	status, message := "completed", "Run completed."
	var failure, diagnostic any
	if outcome.failure != nil {
		status, message = "failed", "Run failed."
		failure = workflowFailure(outcome.failure)
		encoded, err := encodeHistoryValue(failure)
		if err != nil {
			return err
		}
		diagnostic = encoded
	}
	if _, err := tx.ExecContext(ctx, "UPDATE db3_go_flow_runs SET status=?,output=?,failure=?,completed_at=UTC_TIMESTAMP(6) WHERE id=?",
		status, data, diagnostic, id); err != nil {
		return err
	}
	return appendRunEvent(ctx, tx, id, "", "run."+status, message, failure)
}

// stepResults projects detached predecessor outputs for reference resolution.
func stepResults(states map[string]DurableStep) map[string]StepResult {
	results := make(map[string]StepResult, len(states))
	for name, state := range states {
		results[name] = state.StepResult
	}
	return results
}

// edgeOpen means an incoming dependency can still take an exit.
func (scope referenceScope) edgeOpen(edge Edge) bool {
	if edge.From == "input" {
		return false
	}
	switch scope.steps[edge.From].Status {
	case "completed", "failed", "skipped":
		return false
	default:
		return true
	}
}

// terminalRun prevents queued siblings from starting on a finished run.
func terminalRun(state string) bool { return state == "completed" || state == "failed" }

// hasErrorEdge reports whether a final failure can route to a recovery step.
func hasErrorEdge(step *CompiledStep) bool {
	return step != nil && slices.ContainsFunc(step.Outgoing, func(edge Edge) bool { return edge.Exit == ErrorExit })
}
