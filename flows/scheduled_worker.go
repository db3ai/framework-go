package flows

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/queue"
)

// processScheduledStart rolls the schedule forward at claim time and then
// starts the current definition from the occurrence's accepted input.
func (service *Durable) processScheduledStart(ctx context.Context, lease queue.Lease, deadline time.Time) (bool, error) {
	var job startJob
	if lease.Version != 1 || json.Unmarshal(lease.Payload, &job) != nil || !db.ValidID(job.Flow) ||
		job.Input == nil || !strings.HasPrefix(job.Schedule, "flows.") || job.ScheduledFor < 0 ||
		(job.ScheduledFor%60 != 0 && !db.ValidID(job.ReceiptID)) {
		return true, service.queue.FinishFailure(ctx, lease, service.opts.RetryAfter, errors.New("invalid graph start delivery"))
	}
	key := service.scheduleKey(job.Schedule)
	var runID sql.NullString
	err := service.pool.QueryRowContext(ctx, `SELECT run_id FROM db3_go_flow_schedules
		WHERE schedule_key=? AND due_at=? AND job_id=?`, key[:], job.ScheduledFor, lease.ID).Scan(&runID)
	if errors.Is(err, sql.ErrNoRows) {
		return true, service.queue.FinishFailure(ctx, lease, 0, &queue.TerminalError{Reason: "The scheduled flow occurrence does not match this delivery."})
	}
	if err != nil {
		return false, err
	}
	execution, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	if schedule, exists := service.schedules[job.Schedule]; exists {
		now, err := service.scheduleTime(execution)
		if err != nil {
			return false, err
		}
		// A late job opens the next future slot instead of replaying missed minutes.
		after := time.Unix(max(now.Unix(), job.ScheduledFor), 0)
		if _, err := service.keepSchedule(execution, schedule, after); err != nil {
			return true, service.queue.FinishFailure(ctx, lease, service.opts.RetryAfter, errors.New("the next workflow occurrence could not be queued"))
		}
	}
	if runID.Valid {
		return true, service.queue.Finish(ctx, lease, true, 0)
	}
	prepared, err := service.prepareScheduledStart(execution, job)
	if err != nil || execution.Err() != nil {
		return true, service.queue.FinishFailure(ctx, lease, service.opts.RetryAfter, errors.New("scheduled graph start failed"))
	}
	return true, service.acceptScheduledRun(ctx, lease, key[:], job.ScheduledFor, prepared)
}

// prepareScheduledStart loads source outside SQL locks, containing resolver failures.
func (service *Durable) prepareScheduledStart(ctx context.Context, job startJob) (_ *preparedGraph, failure error) {
	defer func() {
		if recover() != nil {
			failure = errors.New("workflow definition resolver panicked")
		}
	}()
	if service.opts.ResolveFlow == nil {
		return nil, errors.New("workflow definition resolver is unavailable")
	}
	definition, err := service.opts.ResolveFlow(ctx, job.Flow)
	if err != nil {
		return nil, err
	}
	if definition.ID != job.Flow {
		return nil, errors.New("the scheduled workflow definition could not be found")
	}
	return service.prepare(definition, job.Input)
}

// acceptScheduledRun publishes the run, its jobs, the occurrence link and the
// owning lease's acknowledgement in a single transaction.
func (service *Durable) acceptScheduledRun(ctx context.Context, lease queue.Lease, key []byte, due int64, prepared *preparedGraph) error {
	// A process failure cannot leave a run without its receipt or settle the same delivery twice.
	tx, err := service.queue.Begin(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.SQL().Rollback()
	var runID sql.NullString
	if err := tx.SQL().QueryRowContext(ctx, `SELECT run_id FROM db3_go_flow_schedules
		WHERE schedule_key=? AND due_at=? AND job_id=? FOR UPDATE`, key, due, lease.ID).Scan(&runID); err != nil {
		return err
	}
	if !runID.Valid {
		id, err := db.NewID()
		if err != nil {
			return err
		}
		if err := service.admitRun(ctx, tx, id, prepared, runLineage{}); err != nil {
			return err
		}
		if _, err := tx.SQL().ExecContext(ctx, "UPDATE db3_go_flow_schedules SET run_id=? WHERE schedule_key=? AND due_at=?", id, key, due); err != nil {
			return err
		}
	}
	if err := tx.Finish(ctx, lease, true, 0); err != nil {
		return err
	}
	if err := tx.SQL().Commit(); err != nil {
		return err
	}
	service.notifyWorker(ctx)
	return nil
}
