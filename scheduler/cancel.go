package scheduler

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"

	"github.com/db3ai/framework-go/queue"
)

// CancelWaiting removes unstarted runs for the literal job prefix, allowing
// a host to retire the corresponding schedule before checking other work.
// Keep the producer quiescent until maintenance ends. Started jobs and
// explicitly excepted names remain eligible for their normal worker.
func (scheduler *Scheduler) CancelWaiting(ctx context.Context, jobPrefix string, except ...string) (int, error) {
	prefix := strings.TrimSpace(jobPrefix)
	if prefix == "" {
		return 0, errors.New("a nonempty job prefix is required")
	}
	// Hold both row locks until deletion so a worker cannot claim the job between
	// the waiting check and removal, and so a rollback retains both records.
	tx, err := scheduler.pool.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	pattern := strings.NewReplacer("=", "==", "%", "=%", "_", "=_").Replace(prefix) + "%"
	rows, err := tx.QueryContext(ctx, `SELECT o.id,o.job_name,o.queue_name,j.id
		FROM db3_go_scheduled_occurrences o
		LEFT JOIN db3_go_jobs j ON j.id=o.job_id AND j.queue_name=o.queue_name
		WHERE o.job_name LIKE ? ESCAPE '='
		AND (j.id IS NULL OR j.state='queued' AND j.attempts=0 AND j.deferred=0)
		ORDER BY o.id FOR UPDATE`, pattern)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	type waitingRun struct {
		id   string
		lane string
		job  sql.NullString
	}
	var waiting []waitingRun
	for rows.Next() {
		var run waitingRun
		var name string
		if err := rows.Scan(&run.id, &name, &run.lane, &run.job); err != nil {
			return 0, err
		}
		if !slices.Contains(except, name) {
			waiting = append(waiting, run)
		}
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if err := rows.Close(); err != nil {
		return 0, err
	}
	for _, run := range waiting {
		if run.job.Valid {
			removed, err := queue.CancelWaitingDelivery(ctx, tx, run.lane, run.job.String)
			if err != nil {
				return 0, err
			}
			if !removed {
				return 0, ErrOutstandingWork
			}
		}
		if _, err := tx.ExecContext(ctx, "DELETE FROM db3_go_scheduled_occurrences WHERE id=?", run.id); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return len(waiting), nil
}
