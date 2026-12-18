package queue

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"github.com/db3ai/framework-go/db"
)

// JobRunAttempt is retained evidence of one execution boundary.
type JobRunAttempt struct {
	ID          string
	Attempt     int
	DeliveryID  string
	Status      string
	Error       string
	StartedAt   time.Time
	CompletedAt time.Time
}

// JobRunEvent is a bounded diagnostic emitted by a retained attempt.
type JobRunEvent struct {
	ID        string
	Attempt   int
	Level     JobRunLogLevel
	Message   string
	Data      map[string]any
	CreatedAt time.Time
}

// JobRunAttempts returns up to 100 attempt records after the supplied attempt number.
// Pass zero to start at the first attempt.
func (queue *Queue) JobRunAttempts(ctx context.Context, tenant, id string, after int) ([]JobRunAttempt, error) {
	if tenant == "" || !db.ValidID(id) {
		return nil, ErrJobRunNotFound
	}
	rows, err := queue.pool.QueryContext(ctx, `SELECT id,attempt,delivery_id,status,COALESCE(error,''),
		CAST(UNIX_TIMESTAMP(started_at)*1000 AS SIGNED),CAST(UNIX_TIMESTAMP(completed_at)*1000 AS SIGNED)
		FROM job_run_attempts WHERE run_id=? AND BINARY tenant_id=? AND attempt>?
		ORDER BY attempt,id LIMIT 100`, id, tenant, after)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	attempts := make([]JobRunAttempt, 0)
	for rows.Next() {
		var attempt JobRunAttempt
		var started, completed sql.NullInt64
		if err := rows.Scan(&attempt.ID, &attempt.Attempt, &attempt.DeliveryID, &attempt.Status, &attempt.Error, &started, &completed); err != nil {
			return nil, err
		}
		attempt.StartedAt, attempt.CompletedAt = jobRunTime(started), jobRunTime(completed)
		attempts = append(attempts, attempt)
	}
	return attempts, rows.Err()
}

// JobRunEvents returns up to 100 events in ID order after the supplied cursor.
// Pass an empty cursor to start at the first event.
func (queue *Queue) JobRunEvents(ctx context.Context, tenant, id, after string) ([]JobRunEvent, error) {
	if tenant == "" || !db.ValidID(id) || after != "" && !db.ValidID(after) {
		return nil, ErrJobRunNotFound
	}
	rows, err := queue.pool.QueryContext(ctx, `SELECT id,attempt,level,message,data,CAST(UNIX_TIMESTAMP(created_at)*1000 AS SIGNED)
		FROM job_run_events WHERE run_id=? AND BINARY tenant_id=? AND id>?
		ORDER BY id LIMIT 100`, id, tenant, after)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	events := make([]JobRunEvent, 0)
	for rows.Next() {
		var event JobRunEvent
		var data []byte
		var created sql.NullInt64
		if err := rows.Scan(&event.ID, &event.Attempt, &event.Level, &event.Message, &data, &created); err != nil {
			return nil, err
		}
		if data != nil {
			if err := json.Unmarshal(data, &event.Data); err != nil {
				return nil, err
			}
		}
		event.CreatedAt = jobRunTime(created)
		events = append(events, event)
	}
	return events, rows.Err()
}
