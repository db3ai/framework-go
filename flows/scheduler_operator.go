package flows

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/db3ai/framework-go/scheduler"
)

// Definitions returns authored workflow schedules for the application's operator console.
func (service *Durable) Definitions() []scheduler.Description {
	definitions := make([]scheduler.Description, 0, len(service.schedules))
	for _, name := range slices.Sorted(maps.Keys(service.schedules)) {
		trigger := service.schedules[name]
		definitions = append(definitions, scheduler.Description{Name: name, Timing: trigger.cadence.Timing(), Queue: service.opts.Queue})
	}
	return definitions
}

// RunNow queues a manual workflow start beside the regular calendar. When two
// callers submit in the same second, each claims its own available receipt.
func (service *Durable) RunNow(ctx context.Context, name string) (scheduler.Occurrence, error) {
	trigger, found := service.schedules[name]
	if !found {
		return scheduler.Occurrence{}, scheduler.ErrUnknownSchedule
	}
	now, err := service.scheduleTime(ctx)
	if err != nil {
		return scheduler.Occurrence{}, err
	}
	for offset := range 60 {
		occurrence, id, err := service.acceptSchedule(ctx, trigger, now.Add(time.Duration(offset)*time.Second), true)
		if err != nil {
			return scheduler.Occurrence{}, err
		}
		if id != "" {
			return scheduler.Occurrence{
				ID: id, Name: name, ScheduledFor: occurrence.ScheduledFor, Timing: trigger.cadence.Timing(),
				Queue: service.opts.Queue, JobName: scheduledStartJobName, JobID: occurrence.JobID, Status: "queued",
			}, nil
		}
	}
	return scheduler.Occurrence{}, fmt.Errorf("%q has a run queued for every second of the next minute", name)
}

// History reads the current queue state or the receipt saved at settlement.
// The recorded name survives catalogue changes and removal of terminal deliveries.
func (service *Durable) History(ctx context.Context, status string, limit int) ([]scheduler.Occurrence, error) {
	if err := scheduler.CheckHistoryFilters(status, limit); err != nil {
		return nil, err
	}
	var installed bool
	if err := service.pool.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM information_schema.tables
		WHERE table_schema=DATABASE() AND table_name='db3_go_flow_schedules')`).Scan(&installed); err != nil || !installed {
		return nil, err
	}
	const state = `CAST(COALESCE(r.status, CASE WHEN j.state='queued' AND j.deferred=1 THEN 'deferred'
		WHEN j.state='queued' AND j.attempts>0 THEN 'retrying' ELSE j.state END) AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_bin`
	const metadata = `COALESCE(r.metadata,CONVERT(j.payload USING utf8mb4))`
	rows, err := service.pool.QueryContext(ctx, `SELECT COALESCE(JSON_UNQUOTE(JSON_EXTRACT(`+metadata+`,'$.receiptId')),o.job_id) AS receipt_id,
		JSON_UNQUOTE(JSON_EXTRACT(`+metadata+`,'$.schedule')),o.due_at,o.job_id,`+state+`,
		COALESCE(r.attempts,j.attempts,0),COALESCE(IF(r.status IS NULL,j.last_error,r.last_error),'')
		FROM db3_go_flow_schedules o LEFT JOIN db3_go_queue_receipts r ON r.job_id=o.job_id
		LEFT JOIN db3_go_jobs j ON j.id=o.job_id
		WHERE COALESCE(r.queue_name,j.queue_name)=? AND COALESCE(r.job_name,j.job_name)=?
		AND COALESCE(r.version,j.version)=1 AND `+state+` IS NOT NULL AND (?='' OR `+state+`=?)
		ORDER BY o.due_at DESC,receipt_id DESC LIMIT ?`, service.opts.Queue, scheduledStartJobName, status, status, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var history []scheduler.Occurrence
	for rows.Next() {
		run := scheduler.Occurrence{Queue: service.opts.Queue, JobName: scheduledStartJobName}
		var due int64
		if err := rows.Scan(&run.ID, &run.Name, &due, &run.JobID, &run.Status, &run.Attempts, &run.LastError); err != nil {
			return nil, err
		}
		run.ScheduledFor = time.Unix(due, 0).UTC()
		history = append(history, run)
	}
	return history, rows.Err()
}
