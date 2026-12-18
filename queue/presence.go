package queue

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/db3ai/framework-go/db"
)

const (
	workerHeartbeat     = 30 * time.Second
	workerRetention     = 24 * time.Hour
	workerReportTimeout = 2 * time.Second
	workerClockMS       = `CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))*1000 AS SIGNED)`
)

// WorkerJobReference identifies one observed delivery without exposing its payload or lease token.
type WorkerJobReference struct {
	ID    string `json:"id"`
	Queue string `json:"queue"`
}

// WorkerRecord is a read-only observation of a continuous MariaDB worker invocation.
type WorkerRecord struct {
	ID, Name, Hostname string
	PID                int
	// Queues is the explicit selection, or ["*"] for a discovery pool.
	Queues, ExcludeQueues []string
	Concurrency           int
	ActiveJobs            []WorkerJobReference
	// Status is idle, busy, stopping, stopped, or offline at the requested staleness threshold.
	Status            string
	Processed, Failed uint64
	LastJobAtMS       *int64
	StartedAtMS       int64
	HeartbeatAtMS     int64
}

// WorkerRecords reads up to 500 workers observed in the last day. A heartbeat
// older than staleAfter is offline unless the worker stopped gracefully. This
// administrative data includes host and process details, so callers must authorize access.
func (queue *Queue) WorkerRecords(ctx context.Context, staleAfter time.Duration) ([]WorkerRecord, error) {
	rows, err := queue.pool.QueryContext(ctx, `SELECT id,name,hostname,pid,queues,exclude_queues,concurrency,active_jobs,
		CASE WHEN status <> 'stopped' AND `+workerClockMS+` - heartbeat_at_ms > ? THEN 'offline' ELSE status END,
		processed,failed,last_job_at_ms,started_at_ms,heartbeat_at_ms
		FROM db3_go_queue_workers WHERE heartbeat_at_ms >= `+workerClockMS+` - ?
		ORDER BY started_at_ms DESC,id DESC LIMIT 500`, max(staleAfter.Milliseconds(), 0), workerRetention.Milliseconds())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	records := []WorkerRecord{}
	for rows.Next() {
		var record WorkerRecord
		var queues, exclusions, active []byte
		if err := rows.Scan(&record.ID, &record.Name, &record.Hostname, &record.PID, &queues, &exclusions, &record.Concurrency,
			&active, &record.Status, &record.Processed, &record.Failed, &record.LastJobAtMS, &record.StartedAtMS, &record.HeartbeatAtMS); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(queues, &record.Queues); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(exclusions, &record.ExcludeQueues); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(active, &record.ActiveJobs); err != nil {
			return nil, err
		}
		records = append(records, record)
	}
	return records, rows.Err()
}

// workerAttempt references one claim generation so an older lease cannot clear a newer slot.
type workerAttempt struct {
	WorkerJobReference
	attempts   int
	settlement *workerSettlement
}

type workerSettlement struct{ outcome atomic.Uint32 }

const (
	workerUnsettled uint32 = iota
	workerSucceeded
	workerFailed
)

// observeSettlement records a candidate result only after this lease's fenced update.
// The worker only counts it once the handler confirms the surrounding commit.
func (lease Lease) observeSettlement(outcome uint32) {
	if lease.observation != nil {
		lease.observation.outcome.Store(outcome)
	}
}

// outcome identifies a terminal transition attributed to the exact lease, even
// when a release allows another worker to reuse the same attempt number.
func (attempt workerAttempt) outcome() string {
	switch attempt.settlement.outcome.Load() {
	case workerSucceeded:
		return "succeeded"
	case workerFailed:
		return "failed"
	default:
		return ""
	}
}

// workerPresence keeps one latest snapshot and serializes its best-effort writes.
type workerPresence struct {
	queue       *Queue
	mu          sync.Mutex
	record      WorkerRecord
	active      []workerAttempt
	changed     chan struct{}
	closeWriter chan struct{}
	writerDone  chan struct{}
}

// startWorkerPresence owns the reporter for the lifetime of one continuous pool.
func (queue *Queue) startWorkerPresence(pool WorkerPool, name string) *workerPresence {
	name = strings.TrimSpace(name)
	if name == "" {
		name = strings.TrimSpace(os.Getenv("QUEUE_WORKER_NAME"))
	}
	if name == "" {
		name = "queue-worker"
	}
	hostname, err := os.Hostname()
	if err != nil || hostname == "" {
		hostname = "unknown"
	}
	id, err := db.NewID()
	if err != nil {
		slog.Warn("Unable to allocate queue worker presence identity")
	}
	queues := append([]string{}, pool.Queues...)
	if pool.All {
		queues = []string{"*"}
	}
	presence := &workerPresence{
		queue: queue,
		record: WorkerRecord{
			ID: id, Name: workerLabel(name), Hostname: workerLabel(hostname), PID: os.Getpid(),
			Queues: queues, ExcludeQueues: append([]string{}, pool.Exclude...),
			Concurrency: pool.Concurrency, Status: "idle",
		},
		active: make([]workerAttempt, 0, pool.Concurrency), changed: make(chan struct{}, 1),
		closeWriter: make(chan struct{}), writerDone: make(chan struct{}),
	}
	if id == "" {
		close(presence.writerDone)
	} else {
		go presence.writeReports()
	}
	return presence
}

// workerLabel bounds a host or operator name to the schema's Unicode character limit.
func workerLabel(value string) string {
	characters := []rune(value)
	return string(characters[:min(len(characters), 255)])
}

// track publishes a committed claim until its handler and settlement finish.
func (presence *workerPresence) track(lease *Lease) workerAttempt {
	lease.observation = &workerSettlement{}
	attempt := workerAttempt{WorkerJobReference: WorkerJobReference{ID: lease.ID, Queue: lease.Queue}, attempts: lease.Attempts, settlement: lease.observation}
	presence.mu.Lock()
	defer presence.mu.Unlock()
	presence.active = append(presence.active, attempt)
	if presence.record.Status == "idle" {
		presence.setStatus("busy")
	}
	return attempt
}

// finish drops an active claim and increments only its confirmed terminal outcome.
func (presence *workerPresence) finish(attempt workerAttempt, outcome string) {
	presence.mu.Lock()
	defer presence.mu.Unlock()
	presence.active = slices.DeleteFunc(presence.active, func(active workerAttempt) bool { return active == attempt })
	completed := time.Now().UnixMilli()
	presence.record.LastJobAtMS = &completed
	switch outcome {
	case "succeeded":
		presence.record.Processed++
	case "failed":
		presence.record.Failed++
	}
	if len(presence.active) == 0 && presence.record.Status == "busy" {
		presence.setStatus("idle")
	}
}

// stopping withdraws admission while keeping the references of handlers that are still draining.
func (presence *workerPresence) stopping() {
	presence.mu.Lock()
	defer presence.mu.Unlock()
	if presence.record.Status != "stopped" {
		presence.setStatus("stopping")
	}
}

// setStatus queues the latest phase without delaying a claim or building an event backlog.
// The caller holds the snapshot lock. Slot and counter changes ride the heartbeat.
func (presence *workerPresence) setStatus(status string) {
	if presence.record.Status == status {
		return
	}
	presence.record.Status = status
	select {
	case presence.changed <- struct{}{}:
	default:
	}
}

// close flushes the last observation and joins the reporter after the handlers drain.
func (presence *workerPresence) close() {
	presence.mu.Lock()
	presence.record.Status = "stopped"
	presence.active = nil
	presence.mu.Unlock()
	close(presence.closeWriter)
	<-presence.writerDone
}

// writeReports keeps one heartbeat per pool and serializes it with lifecycle updates.
func (presence *workerPresence) writeReports() {
	defer close(presence.writerDone)
	heartbeat := time.NewTicker(workerHeartbeat)
	defer heartbeat.Stop()
	var pruned time.Time
	var unavailable bool
	for {
		if err := presence.write(); err != nil {
			if !unavailable {
				slog.Warn("Unable to publish queue worker presence", "worker", presence.record.Name)
			}
			unavailable = true
		} else {
			unavailable = false
			if now := time.Now(); now.Sub(pruned) >= time.Hour {
				pruned = now
				presence.queue.pruneWorkerRecords()
			}
		}
		select {
		case <-presence.closeWriter:
			_ = presence.write()
			return
		case <-presence.changed:
		case <-heartbeat.C:
		}
	}
}

// write upserts an immutable snapshot with database-clock liveness timestamps.
func (presence *workerPresence) write() error {
	presence.mu.Lock()
	record := presence.record
	record.ActiveJobs = make([]WorkerJobReference, len(presence.active))
	for index, attempt := range presence.active {
		record.ActiveJobs[index] = attempt.WorkerJobReference
	}
	presence.mu.Unlock()
	queues, _ := json.Marshal(record.Queues)
	exclusions, _ := json.Marshal(record.ExcludeQueues)
	active, _ := json.Marshal(record.ActiveJobs)
	ctx, cancel := context.WithTimeout(context.Background(), workerReportTimeout)
	defer cancel()
	_, err := presence.queue.pool.ExecContext(ctx, `INSERT INTO db3_go_queue_workers
		(id,name,hostname,pid,queues,exclude_queues,concurrency,active_jobs,status,processed,failed,last_job_at_ms,started_at_ms,heartbeat_at_ms)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,`+workerClockMS+`,`+workerClockMS+`)
		ON DUPLICATE KEY UPDATE active_jobs=VALUES(active_jobs),status=VALUES(status),processed=VALUES(processed),
		failed=VALUES(failed),last_job_at_ms=VALUES(last_job_at_ms),heartbeat_at_ms=VALUES(heartbeat_at_ms)`,
		record.ID, record.Name, record.Hostname, record.PID, queues, exclusions, record.Concurrency, active,
		record.Status, record.Processed, record.Failed, record.LastJobAtMS)
	return err
}

// pruneWorkerRecords removes expired observations without touching jobs or idempotency keys.
func (queue *Queue) pruneWorkerRecords() {
	ctx, cancel := context.WithTimeout(context.Background(), workerReportTimeout)
	defer cancel()
	_, _ = queue.pool.ExecContext(ctx, `DELETE FROM db3_go_queue_workers WHERE heartbeat_at_ms < `+workerClockMS+` - ?`, workerRetention.Milliseconds())
}

// committedWorkerOutcome confirms the legacy callback committed its fenced update even when
// the callback's return value only says it handled a job. It never reads payloads.
func (queue *Queue) committedWorkerOutcome(ctx context.Context, attempt workerAttempt) string {
	outcome := attempt.outcome()
	if outcome == "" {
		return ""
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), workerReportTimeout)
	defer cancel()
	var confirmed bool
	if err := queue.pool.QueryRowContext(ctx, `SELECT TRUE FROM db3_go_jobs WHERE id=? AND queue_name=? AND attempts=? AND state=?`,
		attempt.ID, attempt.Queue, attempt.attempts, outcome).Scan(&confirmed); err != nil || !confirmed {
		return ""
	}
	return outcome
}
