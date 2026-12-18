package flows

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/queue"
)

const durableJobName = "db3.flows.v2.step"
const durableJobVersion = 1

// DurableStepJob returns the queued step contract used by the durable flow worker.
func DurableStepJob() queue.JobType {
	return queue.JobType{Name: durableJobName, Version: durableJobVersion}
}

// FlowResolver looks up a stable definition by name or ULID for the application.
// Child steps use names. Webhook paths accept either form.
type FlowResolver func(ctx context.Context, name string) (Definition, error)

// DurableOptions configures the queue and attempt budget for named graph runs.
type DurableOptions struct {
	Queue       string
	MaxAttempts int
	// FailOnExpiredFinalAttempt routes an abandoned final step to its error branch.
	FailOnExpiredFinalAttempt bool
	LeaseFor                  time.Duration
	RetryAfter                time.Duration
	ResolveFlow               FlowResolver
	ScheduledFlows            []Definition
}

// Durable runs named graphs through the framework's MariaDB queue.
// An application can invoke ProcessOne from any bounded worker role.
type Durable struct {
	pool      *sql.DB
	queue     *queue.Queue
	compiler  *Compiler
	opts      DurableOptions
	wake      chan struct{}
	schedules map[string]ScheduleTrigger
	committed func(context.Context)
}

// BlockMetadata lists the registered declarations available to configure this worker's flows.
func (service *Durable) BlockMetadata() []BlockMetadata {
	return service.compiler.BlockMetadata()
}

// WithWorkSignal adds a post-commit wakeup for workers outside the producer's process.
func (service *Durable) WithWorkSignal(notify func(context.Context)) *Durable {
	configured := *service
	configured.committed = notify
	return &configured
}

// DurableRun is a detached SQL observation. The application authorizes reads
// before exposing it to an end user.
type DurableRun struct {
	ID               string                 `json:"id"`
	FlowID           string                 `json:"flowId"`
	Revision         string                 `json:"revision"`
	Status           string                 `json:"status"`
	ReplayOf         string                 `json:"replayOf,omitempty"`
	ReplayDefinition string                 `json:"replayDefinition,omitempty"`
	ParentRunID      string                 `json:"parentRunId,omitempty"`
	ParentStep       string                 `json:"parentStep,omitempty"`
	Output           Values                 `json:"output"`
	Steps            map[string]DurableStep `json:"steps"`
}

// DurableStep records a step's terminal data and most recent delivery attempt.
type DurableStep struct {
	StepResult
	Attempt     int    `json:"attempt"`
	NestedRunID string `json:"nestedRunId,omitempty"`
	jobID       string
}

// preparedGraph holds a validated snapshot and inputs before a transaction acquires locks.
type preparedGraph struct {
	graph     *Graph
	source    []byte
	revision  string
	input     Values
	inputJSON []byte
}

// runLineage identifies the separate replay and awaited-call relationships.
type runLineage struct {
	replayOf         string
	replayDefinition string
	parentRunID      string
	parentStep       string
	waitDepth        int
}

// NewDurable binds the queue and run store to the same application database.
func NewDurable(pool *sql.DB, compiler *Compiler, options DurableOptions) (*Durable, error) {
	if options.Queue == "" {
		options.Queue = "flows"
	}
	if options.MaxAttempts == 0 {
		options.MaxAttempts = 3
	}
	if options.LeaseFor == 0 {
		options.LeaseFor = 30 * time.Second
	}
	if compiler == nil || options.MaxAttempts < 1 || options.MaxAttempts > 100 ||
		options.LeaseFor < time.Second || options.LeaseFor > time.Hour ||
		options.RetryAfter < 0 || options.RetryAfter > 7*24*time.Hour {
		return nil, errors.New("invalid durable flow options")
	}
	jobs, err := queue.New(pool)
	if err != nil {
		return nil, err
	}
	schedules := map[string]ScheduleTrigger{}
	for _, definition := range options.ScheduledFlows {
		if _, err := compiler.Compile(definition); err != nil {
			return nil, err
		}
		triggers, err := ScheduleTriggers(definition)
		if err != nil {
			return nil, err
		}
		for _, trigger := range triggers {
			if _, exists := schedules[trigger.Name]; exists {
				return nil, fmt.Errorf("duplicate flow schedule %q", trigger.Name)
			}
			schedules[trigger.Name] = trigger
		}
	}
	if len(schedules) > 0 && options.ResolveFlow == nil {
		return nil, errors.New("scheduled flows require a definition resolver")
	}
	options.ScheduledFlows = nil
	return &Durable{pool: pool, queue: jobs, compiler: compiler, opts: options, wake: make(chan struct{}, 1), schedules: schedules}, nil
}

// Start snapshots the graph and acknowledges acceptance only once its steps
// and initial jobs are committed. Job execution has its own lifetime.
func (service *Durable) Start(ctx context.Context, definition Definition, input Values) (string, error) {
	prepared, err := service.prepare(definition, input)
	if err != nil {
		return "", err
	}
	return service.startPrepared(ctx, prepared, runLineage{})
}

// StartStored accepts the authored definition and exact revision selected by the host.
func (service *Durable) StartStored(ctx context.Context, stored StoredDefinition, input Values) (string, error) {
	prepared, err := service.prepareSource(stored.Definition, stored.Revision, input)
	if err != nil {
		return "", err
	}
	return service.startPrepared(ctx, prepared, runLineage{})
}

// startPrepared commits the same accepted state for first runs and linked replays.
func (service *Durable) startPrepared(ctx context.Context, prepared *preparedGraph, lineage runLineage) (string, error) {
	result, err := service.admit(ctx, prepared, lineage, nil)
	return result.RunID, err
}

// admit commits a run and its jobs together, including the optional webhook
// receipt. A concurrent delivery for that key can only observe the winner.
func (service *Durable) admit(ctx context.Context, prepared *preparedGraph, lineage runLineage, delivery *webhookDelivery) (WebhookResult, error) {
	// A failed admission must leave neither a webhook receipt nor runnable jobs.
	tx, err := service.queue.Begin(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return WebhookResult{}, err
	}
	defer tx.SQL().Rollback()
	id, err := db.NewID()
	if err != nil {
		return WebhookResult{}, err
	}
	result := WebhookResult{RunID: id}
	if delivery != nil {
		result, err = delivery.reserve(ctx, tx.SQL(), id)
		if err != nil {
			return WebhookResult{}, err
		}
	}
	if !result.Duplicate {
		err = service.admitRun(ctx, tx, id, prepared, lineage)
		if err != nil {
			return WebhookResult{}, err
		}
	}
	if err := tx.SQL().Commit(); err != nil {
		return WebhookResult{}, err
	}
	if !result.Duplicate {
		service.notifyWorker(ctx)
	}
	return result, nil
}

// notifyWorker wakes local and configured remote workers after work has committed.
func (service *Durable) notifyWorker(ctx context.Context) {
	select {
	case service.wake <- struct{}{}:
	default:
	}
	if service.committed != nil {
		service.committed(ctx)
	}
}

// admitRun inserts an accepted snapshot and advances any initial decisions.
func (service *Durable) admitRun(ctx context.Context, tx *queue.Transaction, id string, prepared *preparedGraph, lineage runLineage) error {
	outcome, err := service.insertRun(ctx, tx, id, prepared, lineage, nil)
	if err != nil {
		return err
	}
	return service.finishTree(ctx, tx, id, outcome, nil)
}

// prepare checks executability and normalizes the exact inputs that will be persisted.
func (service *Durable) prepare(definition Definition, input Values) (*preparedGraph, error) {
	graph, err := service.compileExecutable(definition)
	if err != nil {
		return nil, err
	}
	normalized, err := validateValues(input, definition.Inputs, "input")
	if err != nil {
		return nil, RunInputError{err}
	}
	return snapshotGraph(graph, normalized)
}

// RunInputError identifies rejected input before the run or its jobs are admitted.
type RunInputError struct{ cause error }

// Error returns the input validation message.
func (err RunInputError) Error() string { return err.cause.Error() }

// Unwrap retains the underlying validation cause.
func (err RunInputError) Unwrap() error { return err.cause }

// prepareSource keeps the authored bytes and storage revision supplied by a source provider.
func (service *Durable) prepareSource(source []byte, revision string, input Values) (*preparedGraph, error) {
	digest, err := hex.DecodeString(revision)
	if err != nil || len(digest) != sha256.Size || len(source) > maxPayloadBytes {
		return nil, errors.New("invalid stored workflow snapshot or revision")
	}
	definition, err := parseDefinition(source)
	if err != nil {
		return nil, err
	}
	prepared, err := service.prepare(definition, input)
	if err != nil {
		return nil, err
	}
	prepared.source, prepared.revision = bytes.Clone(source), revision
	return prepared, nil
}

// compileExecutable checks the source and the installed adapters before SQL admission.
func (service *Durable) compileExecutable(definition Definition) (*Graph, error) {
	graph, err := service.compiler.Compile(definition)
	if err != nil {
		return nil, err
	}
	for _, step := range graph.Steps {
		if step.Block.Run == nil && (!isFlowCall(step) || service.opts.ResolveFlow == nil) {
			return nil, fmt.Errorf("step %q requires an execution adapter", step.Name)
		}
		if step.Type == "flow.run" && step.Flow == definition.Name {
			return nil, fmt.Errorf("step %q: a flow cannot wait on itself", step.Name)
		}
		for _, exit := range step.Exits {
			if len(exit) > 255 {
				return nil, fmt.Errorf("step %q exit exceeds the workflow storage limit", step.Name)
			}
		}
	}
	return graph, nil
}

// snapshotGraph encodes the checked graph and its validated input for durable storage.
func snapshotGraph(graph *Graph, normalized Values) (*preparedGraph, error) {
	source, err := json.Marshal(graph.Definition)
	if err != nil || len(source) > maxPayloadBytes {
		return nil, errors.New("workflow snapshot exceeds the size limit or is not JSON")
	}
	inputJSON, err := json.Marshal(normalized)
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(source)
	return &preparedGraph{graph: graph, source: source, revision: hex.EncodeToString(digest[:]), input: normalized, inputJSON: inputJSON}, nil
}

// insertRun accepts a new run inside the caller's transaction. A child shares
// the commit that links its parent step and publishes its first deliveries.
func (service *Durable) insertRun(ctx context.Context, tx *queue.Transaction, id string, prepared *preparedGraph, lineage runLineage, env map[string]string) (*runOutcome, error) {
	graph := prepared.graph
	if _, err := tx.SQL().ExecContext(ctx, `INSERT INTO db3_go_flow_runs
		(id,flow_id,revision,source,input,status,created_at,replay_of,replay_definition,parent_run_id,parent_step,wait_depth)
		VALUES(?,?,?,?,?,'queued',UTC_TIMESTAMP(6),NULLIF(?,''),NULLIF(?,''),NULLIF(?,''),NULLIF(?,''),?)`,
		id, graph.Definition.ID, prepared.revision, prepared.source, prepared.inputJSON,
		lineage.replayOf, lineage.replayDefinition, lineage.parentRunID, lineage.parentStep, lineage.waitDepth); err != nil {
		return nil, err
	}
	steps := make(map[string]DurableStep, len(graph.Steps))
	for _, step := range graph.Steps {
		recordID, err := db.NewID()
		if err != nil {
			return nil, err
		}
		if _, err := tx.SQL().ExecContext(ctx, `INSERT INTO db3_go_flow_steps
			(run_id,name,position,state,record_id,block_name) VALUES(?,?,?,'pending',?,?)`,
			id, step.Name, step.Sequence, recordID, workflowStepName(step, step.Name)); err != nil {
			return nil, err
		}
		steps[step.Name] = DurableStep{StepResult: StepResult{Status: "pending"}}
	}
	label := graph.Definition.Title
	if label == "" {
		label = graph.Definition.Name
	}
	if err := appendRunEvent(ctx, tx.SQL(), id, "", "run.created", "Run created for "+label+".",
		Values{"flowId": graph.Definition.ID, "definitionRevision": prepared.revision}); err != nil {
		return nil, err
	}
	if lineage.replayOf != "" {
		if err := appendRunEvent(ctx, tx.SQL(), id, "", "run.replayed", "Replaying run "+lineage.replayOf+".",
			Values{"replayOfRunId": lineage.replayOf}); err != nil {
			return nil, err
		}
	}
	return service.advance(ctx, tx, id, graph, steps, referenceScope{input: prepared.input, env: env})
}

// Read observes durable run and step data from one read-only SQL snapshot.
func (service *Durable) Read(ctx context.Context, id string) (DurableRun, error) {
	run := DurableRun{ID: id}
	// The run status and its steps must describe the same committed snapshot.
	tx, err := service.pool.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return run, err
	}
	defer tx.Rollback()
	var output []byte
	var replayOf, replayDefinition, parentRunID, parentStep sql.NullString
	if err := tx.QueryRowContext(ctx, "SELECT flow_id,revision,status,output,replay_of,replay_definition,parent_run_id,parent_step FROM db3_go_flow_runs WHERE id=?", id).
		Scan(&run.FlowID, &run.Revision, &run.Status, &output, &replayOf, &replayDefinition, &parentRunID, &parentStep); err != nil {
		return run, err
	}
	run.ReplayOf, run.ReplayDefinition = replayOf.String, replayDefinition.String
	run.ParentRunID, run.ParentStep = parentRunID.String, parentStep.String
	if output != nil {
		if err := json.Unmarshal(output, &run.Output); err != nil {
			return run, err
		}
	}
	run.Steps, err = readSteps(ctx, tx, id)
	if err != nil {
		return run, err
	}
	return run, tx.Commit()
}

// readSteps loads all dependencies under the caller's existing transaction.
func readSteps(ctx context.Context, tx *sql.Tx, runID string) (map[string]DurableStep, error) {
	rows, err := tx.QueryContext(ctx, `SELECT name,state,exit_name,output,attempt,job_id,nested_run_id
		FROM db3_go_flow_steps WHERE run_id=? ORDER BY position`, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	results := map[string]DurableStep{}
	for rows.Next() {
		var name string
		var exit, job, nested sql.NullString
		var output []byte
		var step DurableStep
		if err := rows.Scan(&name, &step.Status, &exit, &output, &step.Attempt, &job, &nested); err != nil {
			return nil, err
		}
		step.Exit, step.jobID, step.NestedRunID = exit.String, job.String, nested.String
		if output != nil {
			if err := json.Unmarshal(output, &step.Output); err != nil {
				return nil, err
			}
		}
		results[name] = step
	}
	return results, rows.Err()
}
