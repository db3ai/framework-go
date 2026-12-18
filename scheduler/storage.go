package scheduler

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/queue"
)

// databaseTime reads an absolute instant with the same queue precision under any connection timezone.
func databaseTime(ctx context.Context, source interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}) (time.Time, error) {
	var micros int64
	err := source.QueryRowContext(ctx, "SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6))*1000000 AS SIGNED)").Scan(&micros)
	return time.UnixMicro(micros).UTC(), err
}

// accept atomically commits the occurrence and queue job under one unique schedule slot.
// An existing slot is reused for recurrence but skipped when allocating a manual identity.
func (scheduler *Scheduler) accept(ctx context.Context, definition Definition, due time.Time, manual bool) (Occurrence, bool, error) {
	if due.Unix() < 0 {
		return Occurrence{}, false, errors.New("the scheduled instant must be at or after the Unix epoch")
	}
	id, err := db.NewID()
	if err != nil {
		return Occurrence{}, false, err
	}
	transaction, err := scheduler.work.Begin(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return Occurrence{}, false, err
	}
	tx := transaction.SQL()
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `INSERT INTO db3_go_scheduled_occurrences
		(id,schedule_name,scheduled_for,job_name,queue_name,timing) VALUES (?,?,?,?,?,?)
		ON DUPLICATE KEY UPDATE id=id`, id, definition.Name, due.Unix(), definition.Job.Name,
		definition.Queue, definition.Cadence.Timing()); err != nil {
		return Occurrence{}, false, err
	}
	var run Occurrence
	var linked sql.NullString
	if err := tx.QueryRowContext(ctx, `SELECT id,job_name,queue_name,timing,job_id FROM db3_go_scheduled_occurrences
		WHERE schedule_name=? AND scheduled_for=? FOR UPDATE`, definition.Name, due.Unix()).
		Scan(&run.ID, &run.JobName, &run.Queue, &run.Timing, &linked); err != nil {
		return Occurrence{}, false, err
	}
	if manual && run.ID != id {
		return Occurrence{}, false, nil
	}
	run.Name, run.ScheduledFor, run.JobID = definition.Name, due, linked.String
	if linked.Valid {
		err = tx.QueryRowContext(ctx, `SELECT `+queueStatus+`,j.attempts,COALESCE(j.last_error,'') FROM db3_go_jobs j WHERE j.id=? AND j.queue_name=?`, linked.String, run.Queue).
			Scan(&run.Status, &run.Attempts, &run.LastError)
		if err == nil {
			return run, false, tx.Commit()
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return Occurrence{}, false, err
		}
	}
	var delay time.Duration
	if !manual {
		now, err := databaseTime(ctx, tx)
		if err != nil {
			return Occurrence{}, false, err
		}
		delay = max(0, due.Sub(now))
	}
	run.JobID, err = transaction.Dispatch(ctx, definition.Queue, definition.Job.Name, definition.Job.Version, definition.Payload,
		queue.Options{Delay: delay, MaxAttempts: definition.MaxAttempts, IdempotencyKey: "schedule:" + run.ID})
	if err != nil {
		return Occurrence{}, false, err
	}
	run.Queue, run.JobName, run.Timing, run.Status = definition.Queue, definition.Job.Name, definition.Cadence.Timing(), "queued"
	if _, err := tx.ExecContext(ctx, `UPDATE db3_go_scheduled_occurrences SET job_id=?,queue_name=?,job_name=?,timing=? WHERE id=?`,
		run.JobID, run.Queue, run.JobName, run.Timing, run.ID); err != nil {
		return Occurrence{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return Occurrence{}, false, err
	}
	return run, true, nil
}

// queueStatus exposes current attempt state without duplicating queue transitions in the scheduler.
const queueStatus = `CASE WHEN j.id IS NULL THEN 'claimed'
	WHEN j.state='queued' AND j.deferred=1 THEN 'deferred'
	WHEN j.state='queued' AND j.attempts>0 THEN 'retrying' ELSE j.state END`

// CheckHistoryFilters validates the common console history bounds and queue states.
func CheckHistoryFilters(status string, limit int) error {
	if limit < 1 || limit > 200 {
		return errors.New("history limit must be between 1 and 200")
	}
	switch status {
	case "", "claimed", "queued", "running", "retrying", "deferred", "succeeded", "failed":
		return nil
	default:
		return errors.New("unknown scheduled occurrence status")
	}
}

// History returns the newest retained runs, optionally filtered by their current queue status.
func (scheduler *Scheduler) History(ctx context.Context, status string, limit int) ([]Occurrence, error) {
	if err := CheckHistoryFilters(status, limit); err != nil {
		return nil, err
	}
	rows, err := scheduler.pool.QueryContext(ctx, `SELECT o.id,o.schedule_name,o.scheduled_for,o.timing,
		o.queue_name,o.job_name,COALESCE(o.job_id,''),`+queueStatus+`,COALESCE(j.attempts,0),COALESCE(j.last_error,'')
		FROM db3_go_scheduled_occurrences o LEFT JOIN db3_go_jobs j ON j.id=o.job_id AND j.queue_name=o.queue_name
		WHERE (?='' OR `+queueStatus+`=?) ORDER BY o.scheduled_for DESC,o.id DESC LIMIT ?`, status, status, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	runs := make([]Occurrence, 0)
	for rows.Next() {
		var run Occurrence
		var second int64
		if err := rows.Scan(&run.ID, &run.Name, &second, &run.Timing, &run.Queue, &run.JobName,
			&run.JobID, &run.Status, &run.Attempts, &run.LastError); err != nil {
			return nil, err
		}
		run.ScheduledFor = time.Unix(second, 0).UTC()
		runs = append(runs, run)
	}
	return runs, rows.Err()
}
