package flows

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/db3ai/framework-go/db"
)

// appendRunEvent advances the run's event sequence in the caller's transition transaction.
func appendRunEvent(ctx context.Context, tx *sql.Tx, runID, step, kind, message string, data any) error {
	return appendRunEventWithLevel(ctx, tx, runID, step, kind, "", message, data)
}

// appendRunEventWithLevel writes lifecycle and block log events on one ordered timeline.
func appendRunEventWithLevel(ctx context.Context, tx *sql.Tx, runID, step, kind, level, message string, data any) error {
	id, err := db.NewID()
	if err != nil {
		return err
	}
	payload, err := encodeHistoryValue(data)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "UPDATE db3_go_flow_runs SET event_count=event_count+1,updated_at=UTC_TIMESTAMP(6) WHERE id=?", runID); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO db3_go_flow_events
		(run_id,sequence_no,id,step_name,event_type,level,message,data,created_at)
		SELECT id,event_count-1,?,NULLIF(?,''),?,NULLIF(?,''),LEFT(?,1024),?,UTC_TIMESTAMP(6) FROM db3_go_flow_runs WHERE id=?`,
		id, step, kind, level, message, payload, runID)
	return err
}

// encodeHistoryValue bounds the stored bytes for a single record or event.
func encodeHistoryValue(value any) ([]byte, error) {
	if value == nil {
		return nil, nil
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	if len(encoded) > maxPayloadBytes {
		return nil, errors.New("workflow history value exceeds the capture limit")
	}
	return encoded, nil
}

// workflowFailure keeps unchecked callback or provider messages out of durable history.
func workflowFailure(err error) *RunErrorSnapshot {
	if err == nil {
		return nil
	}
	message := "Step failed."
	var safe *StepError
	if errors.As(err, &safe) && len(safe.Message) <= 1024 {
		message = safe.Message
	}
	return &RunErrorSnapshot{Name: "Error", Message: message}
}

// recordedStepSettings masks settings references and omits values beyond the diagnostic size limit.
func recordedStepSettings(scope referenceScope, settings Values) []byte {
	scope.env, scope.setting = nil, nil
	recorded, err := scope.resolve(settings, true)
	if err != nil {
		return nil
	}
	encoded, _ := encodeHistoryValue(recorded)
	return encoded
}

// appendStepOutcome records the result of an admitted attempt or a graph skip.
func appendStepOutcome(ctx context.Context, tx *sql.Tx, job stepJob, label string, result StepResult, failure error, attempt int) error {
	kind := "step." + result.Status
	message := fmt.Sprintf("%s %s.", label, result.Status)
	var data any
	switch result.Status {
	case "queued":
		kind, message = "step.retrying", label+" will retry."
		data = Values{"attempt": attempt, "error": workflowFailure(failure)}
	case "failed":
		data = workflowFailure(failure)
		if result.Exit == ErrorExit {
			message = label + " failed; taking its error exit."
		}
	case "completed":
		if result.Exit != "" {
			message = label + " completed: " + result.Exit + "."
			data = Values{"exit": result.Exit}
		}
	}
	return appendRunEvent(ctx, tx, job.RunID, job.Step, kind, message, data)
}

// workflowStepName resolves the stable display name for a persisted occurrence.
func workflowStepName(step *CompiledStep, name string) string {
	if step != nil {
		if step.Title != "" {
			return step.Title
		}
		if step.Block.Name != "" {
			return step.Block.Name
		}
	}
	return name
}
