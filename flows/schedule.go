package flows

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/queue"
	"github.com/db3ai/framework-go/scheduler"
)

const scheduledStartJobName = "db3.flows.v2.start"

// ScheduledStartJob is the stored delivery version used for a scheduled flow start.
func ScheduledStartJob() queue.JobType { return queue.JobType{Name: scheduledStartJobName, Version: 1} }

// ScheduleTrigger is an authored flow start and its validated recurrence.
type ScheduleTrigger struct {
	Name    string
	FlowID  string
	Input   Values
	cadence scheduler.Cadence
}

// ScheduleOccurrence is the persisted admission for one due instant.
type ScheduleOccurrence struct {
	Name         string
	ScheduledFor time.Time
	JobID        string
	RunID        string
}

// startJob captures fixed input while leaving source lookup to the worker.
type startJob struct {
	Flow         string `json:"flow"`
	Input        Values `json:"input"`
	Schedule     string `json:"schedule"`
	ScheduledFor int64  `json:"scheduledFor"`
	ReceiptID    string `json:"receiptId,omitempty"`
}

// ScheduleTriggers reads the built-in schedule declarations from a v2 flow.
// The worker checks the inputs against the definition it loads when the job starts.
func ScheduleTriggers(definition Definition) ([]ScheduleTrigger, error) {
	var schedules []ScheduleTrigger
	for name, trigger := range definition.Triggers {
		if trigger.Type != "trigger.schedule" {
			continue
		}
		schedule, err := readScheduleTrigger(definition, name, trigger)
		if err != nil {
			return nil, fmt.Errorf("triggers.%s: %w", name, err)
		}
		schedules = append(schedules, schedule)
	}
	slices.SortFunc(schedules, func(a, b ScheduleTrigger) int { return strings.Compare(a.Name, b.Name) })
	return schedules, nil
}

// readScheduleTrigger applies the same defaults as the TypeScript trigger host.
func readScheduleTrigger(definition Definition, name string, trigger Trigger) (ScheduleTrigger, error) {
	value := trigger.Config["every"]
	if value == nil {
		value = "day"
	}
	if interval := javascriptText(value); interval != "minute" && interval != "hour" && interval != "day" {
		return ScheduleTrigger{}, fmt.Errorf("every is minute, hour or day")
	}
	every, _ := value.(string)
	at := "00:00"
	if value, supplied := trigger.Config["at"]; supplied {
		configured, ok := value.(string)
		if every != "day" || !ok || !scheduleTime.MatchString(configured) {
			return ScheduleTrigger{}, fmt.Errorf("at requires a daily schedule and a valid HH:MM")
		}
		at = configured
	}
	if every != "minute" && every != "hour" {
		every = "day"
	}
	timezone := "UTC"
	if configured, ok := trigger.Config["timezone"].(string); ok {
		timezone = strings.TrimSpace(configured)
	}
	_, err := time.LoadLocation(timezone)
	if err != nil || timezone == "" || timezone == "Local" {
		return ScheduleTrigger{}, fmt.Errorf("timezone must be an IANA timezone")
	}
	var cadence scheduler.Cadence
	switch every {
	case "minute":
		cadence, err = scheduler.EveryMinutes(1)
	case "hour":
		cadence = scheduler.Hourly()
	default:
		cadence, err = scheduler.DailyAt(at, timezone)
	}
	if err != nil {
		return ScheduleTrigger{}, err
	}
	input := Values{}
	if value, supplied := trigger.Config["input"]; supplied {
		configured, ok := asObject(value)
		if !ok {
			return ScheduleTrigger{}, fmt.Errorf("input must be an object")
		}
		data, err := json.Marshal(configured)
		if err != nil {
			return ScheduleTrigger{}, fmt.Errorf("input must be JSON: %w", err)
		}
		if err := json.Unmarshal(data, &input); err != nil {
			return ScheduleTrigger{}, err
		}
	}
	return ScheduleTrigger{
		Name: "flows." + definition.Name + "." + name, FlowID: definition.ID, Input: input,
		cadence: cadence,
	}, nil
}

// NextAfter returns the first due UTC minute strictly after the given instant.
// Hourly and minute runs align to UTC. Daily runs use the declared local time.
func (schedule ScheduleTrigger) NextAfter(after time.Time) (time.Time, error) {
	return schedule.cadence.NextAfter(after)
}

// KeepSchedules seeds the next occurrence for every configured flow using database time.
func (service *Durable) KeepSchedules(ctx context.Context) ([]ScheduleOccurrence, error) {
	if len(service.schedules) == 0 {
		return nil, nil
	}
	now, err := service.scheduleTime(ctx)
	if err != nil {
		return nil, err
	}
	return service.KeepSchedulesAt(ctx, now)
}

// KeepSchedulesAt seeds the next due minute after an explicit evaluation time.
// The queue uses its own clock for eligibility, including past-due test data.
func (service *Durable) KeepSchedulesAt(ctx context.Context, after time.Time) ([]ScheduleOccurrence, error) {
	occurrences := make([]ScheduleOccurrence, 0, len(service.schedules))
	for _, name := range slices.Sorted(maps.Keys(service.schedules)) {
		occurrence, err := service.keepSchedule(ctx, service.schedules[name], after)
		if err != nil {
			return nil, err
		}
		occurrences = append(occurrences, occurrence)
	}
	return occurrences, nil
}

// ScheduleOccurrences reads retained receipt metadata for an authorized caller.
func (service *Durable) ScheduleOccurrences(ctx context.Context, name string, limit int) ([]ScheduleOccurrence, error) {
	if limit < 1 || limit > 1000 {
		return nil, fmt.Errorf("schedule occurrence limit must be between 1 and 1000")
	}
	key := service.scheduleKey(name)
	rows, err := service.pool.QueryContext(ctx, `SELECT due_at,job_id,run_id FROM db3_go_flow_schedules
		WHERE schedule_key=? ORDER BY due_at DESC LIMIT ?`, key[:], limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var occurrences []ScheduleOccurrence
	for rows.Next() {
		var seconds int64
		var jobID, runID sql.NullString
		if err := rows.Scan(&seconds, &jobID, &runID); err != nil {
			return nil, err
		}
		occurrences = append(occurrences, ScheduleOccurrence{name, time.Unix(seconds, 0).UTC(), jobID.String, runID.String})
	}
	return occurrences, rows.Err()
}

// scheduleTime keeps occurrence selection consistent across producer and worker clocks.
func (service *Durable) scheduleTime(ctx context.Context) (time.Time, error) {
	var now int64
	err := service.pool.QueryRowContext(ctx, "SELECT CAST(UNIX_TIMESTAMP() AS SIGNED)").Scan(&now)
	return time.Unix(now, 0).UTC(), err
}

// keepSchedule claims or reuses the next regular occurrence without changing its cadence.
func (service *Durable) keepSchedule(ctx context.Context, schedule ScheduleTrigger, after time.Time) (ScheduleOccurrence, error) {
	due, err := schedule.NextAfter(after)
	if err != nil {
		return ScheduleOccurrence{}, err
	}
	occurrence, _, err := service.acceptSchedule(ctx, schedule, due, false)
	return occurrence, err
}

// acceptSchedule commits the occurrence and its delivery together. A manual
// submission skips occupied slots and can be taken immediately.
func (service *Durable) acceptSchedule(ctx context.Context, schedule ScheduleTrigger, due time.Time, manual bool) (ScheduleOccurrence, string, error) {
	if due.Unix() < 0 {
		return ScheduleOccurrence{}, "", fmt.Errorf("the due instant must be at or after the Unix epoch")
	}
	key := service.scheduleKey(schedule.Name)
	occurrence := ScheduleOccurrence{Name: schedule.Name, ScheduledFor: due}
	// A failed dispatch must not leave a receipt that suppresses another attempt.
	tx, err := service.queue.Begin(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return ScheduleOccurrence{}, "", err
	}
	defer tx.SQL().Rollback()
	if _, err := tx.SQL().ExecContext(ctx, `INSERT INTO db3_go_flow_schedules (schedule_key,due_at)
		VALUES (?,?) ON DUPLICATE KEY UPDATE schedule_key=schedule_key`, key[:], due.Unix()); err != nil {
		return ScheduleOccurrence{}, "", err
	}
	var jobID, runID sql.NullString
	if err := tx.SQL().QueryRowContext(ctx, `SELECT job_id,run_id FROM db3_go_flow_schedules
		WHERE schedule_key=? AND due_at=? FOR UPDATE`, key[:], due.Unix()).Scan(&jobID, &runID); err != nil {
		return ScheduleOccurrence{}, "", err
	}
	occurrence.JobID, occurrence.RunID = jobID.String, runID.String
	if manual && (jobID.Valid || runID.Valid) {
		return ScheduleOccurrence{}, "", nil
	}
	var receiptID string
	if !jobID.Valid {
		var delay int64
		if manual {
			receiptID, err = db.NewID()
			if err != nil {
				return ScheduleOccurrence{}, "", err
			}
		} else {
			var now int64
			if err := tx.SQL().QueryRowContext(ctx, "SELECT CAST(UNIX_TIMESTAMP() AS SIGNED)").Scan(&now); err != nil {
				return ScheduleOccurrence{}, "", err
			}
			delay = max(0, due.Unix()-now)
			if delay > int64((7*24*time.Hour)/time.Second) {
				return ScheduleOccurrence{}, "", fmt.Errorf("the due instant exceeds the queue delay limit")
			}
		}
		payload, err := json.Marshal(startJob{
			Flow: schedule.FlowID, Input: schedule.Input, Schedule: schedule.Name, ScheduledFor: due.Unix(), ReceiptID: receiptID,
		})
		if err != nil {
			return ScheduleOccurrence{}, "", err
		}
		occurrence.JobID, err = tx.Dispatch(ctx, service.opts.Queue, scheduledStartJobName, 1, payload, queue.Options{
			Delay: time.Duration(delay) * time.Second, MaxAttempts: service.opts.MaxAttempts,
			FailOnExpiredFinalAttempt: service.opts.FailOnExpiredFinalAttempt,
			IdempotencyKey:            "schedule:" + hex.EncodeToString(key[:]) + ":" + strconv.FormatInt(due.Unix(), 10),
		})
		if err != nil {
			return ScheduleOccurrence{}, "", err
		}
		historyID := receiptID
		if historyID == "" {
			historyID = occurrence.JobID
		}
		metadata, err := json.Marshal(struct {
			Schedule  string `json:"schedule"`
			ReceiptID string `json:"receiptId"`
		}{schedule.Name, historyID})
		if err != nil {
			return ScheduleOccurrence{}, "", err
		}
		if err := tx.RetainReceipt(ctx, occurrence.JobID, metadata); err != nil {
			return ScheduleOccurrence{}, "", err
		}
		if _, err := tx.SQL().ExecContext(ctx, "UPDATE db3_go_flow_schedules SET job_id=? WHERE schedule_key=? AND due_at=?",
			occurrence.JobID, key[:], due.Unix()); err != nil {
			return ScheduleOccurrence{}, "", err
		}
	}
	if err := tx.SQL().Commit(); err != nil {
		return ScheduleOccurrence{}, "", err
	}
	if !jobID.Valid {
		service.notifyWorker(ctx)
	}
	return occurrence, receiptID, nil
}

// scheduleKey isolates occurrences from other workflow queues in one database.
func (service *Durable) scheduleKey(name string) [sha256.Size]byte {
	return sha256.Sum256([]byte(service.opts.Queue + "\x00" + name))
}
