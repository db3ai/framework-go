package flows

import (
	"context"
	"database/sql"
	"errors"

	"github.com/db3ai/framework-go/queue"
)

// LogLevel is the shared severity vocabulary of a block-authored timeline event.
type LogLevel string

const (
	LogDebug   LogLevel = "debug"
	LogInfo    LogLevel = "info"
	LogWarning LogLevel = "warning"
	LogError   LogLevel = "error"
)

// StepContext identifies the current block. Inline previews have no durable run ID.
type StepContext struct {
	RunID    string
	StepName string
	log      func(context.Context, LogLevel, string, any) error
}

type stepContextKey struct{}

// CurrentStep reads the execution context supplied to an installed block callback.
func CurrentStep(ctx context.Context) StepContext {
	step, _ := ctx.Value(stepContextKey{}).(StepContext)
	return step
}

// Log appends app-approved diagnostics to this attempt's durable timeline.
// Inline callbacks can use the same API and do not persist diagnostics.
func (step StepContext) Log(ctx context.Context, level LogLevel, message string, data any) error {
	switch level {
	case LogDebug, LogInfo, LogWarning, LogError:
	default:
		return errors.New("invalid workflow log level")
	}
	if step.log == nil {
		return nil
	}
	return step.log(ctx, level, message, data)
}

// inStep supplies one context to the callback without changing the Handler signature.
func inStep(ctx context.Context, step StepContext) context.Context {
	return context.WithValue(ctx, stepContextKey{}, step)
}

// logStep writes diagnostics only while the step still owns its queue lease.
func (service *Durable) logStep(ctx context.Context, job stepJob, lease queue.Lease, level LogLevel, message string, data any) error {
	// Lock the run before the queue row, matching settlement. A replaced attempt
	// must never append an event to the replacement's timeline.
	tx, err := service.queue.Begin(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.SQL().Rollback()
	var runStatus, stepStatus string
	var delivery sql.NullString
	var attempt int
	if err := tx.SQL().QueryRowContext(ctx, "SELECT status FROM db3_go_flow_runs WHERE id=? FOR UPDATE", job.RunID).Scan(&runStatus); err != nil {
		return err
	}
	if err := tx.SQL().QueryRowContext(ctx, "SELECT state,job_id,attempt FROM db3_go_flow_steps WHERE run_id=? AND name=?",
		job.RunID, job.Step).Scan(&stepStatus, &delivery, &attempt); err != nil {
		return err
	}
	if terminalRun(runStatus) || stepStatus != "running" || delivery.String != lease.ID || attempt != lease.Attempts {
		return queue.ErrLeaseLost
	}
	if err := tx.CheckLease(ctx, lease); err != nil {
		return err
	}
	if err := appendRunEventWithLevel(ctx, tx.SQL(), job.RunID, job.Step, "step.log", string(level), message, data); err != nil {
		return err
	}
	if err := tx.CheckLease(ctx, lease); err != nil {
		return err
	}
	return tx.SQL().Commit()
}
