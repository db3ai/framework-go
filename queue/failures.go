package queue

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/db3ai/framework-go/db"
)

const (
	defaultFailureLimit = 100
	maxFailureLimit     = 500
	failureTimestamp    = "TIMESTAMPDIFF(MICROSECOND,'1970-01-01',failed_at)"
	recentFailureOrder  = " FROM db3_go_jobs WHERE state='failed' ORDER BY failed_at DESC, id DESC LIMIT ?"
)

// FailedJob contains the original delivery and its stored terminal diagnostic.
type FailedJob struct {
	Job
	Exception string
	// FailedAt is nil for deliveries settled by versions that did not record a terminal time.
	FailedAt *time.Time
}

// FailureSummary is a payload-free, transport-independent view for an operator console.
type FailureSummary struct {
	ID         string  `json:"id"`
	Connection string  `json:"connection"`
	Queue      string  `json:"queue"`
	Job        string  `json:"job"`
	MaxTries   int     `json:"maxTries"`
	Exception  string  `json:"exception"`
	FailedAt   *string `json:"failedAt"`
}

// FailedJobs returns the configured queue store's recent failures in terminal-time order.
// This exposes stored payloads and is intended for already authorized operators.
func (queue *Queue) FailedJobs(ctx context.Context, limit int) ([]FailedJob, error) {
	ctx = db.WithQueryMonitorCategory(ctx, "queue")
	rows, err := queue.pool.QueryContext(ctx, "SELECT "+jobColumns+",COALESCE(last_error,''),"+failureTimestamp+
		recentFailureOrder, boundedFailureLimit(limit))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	failures := make([]FailedJob, 0)
	for rows.Next() {
		failure, err := readFailedJob(rows)
		if err != nil {
			return nil, err
		}
		failures = append(failures, failure)
	}
	return failures, rows.Err()
}

// FailedJob returns an exact terminal delivery from the caller-authorized queue.
// A missing, active or unrelated delivery returns nil.
func (queue *Queue) FailedJob(ctx context.Context, name, id string) (*FailedJob, error) {
	if !identifier(name, 80) || !db.ValidID(id) {
		return nil, nil
	}
	ctx = db.WithQueryMonitorCategory(ctx, "queue")
	failure, err := readFailedJob(queue.pool.QueryRowContext(ctx, "SELECT "+jobColumns+",COALESCE(last_error,''),"+failureTimestamp+
		" FROM db3_go_jobs WHERE queue_name=? AND id=? AND state='failed'", name, id))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &failure, nil
}

// FailureSummaries lists operational metadata without loading payloads from SQL.
func (queue *Queue) FailureSummaries(ctx context.Context, limit int) ([]FailureSummary, error) {
	ctx = db.WithQueryMonitorCategory(ctx, "queue")
	rows, err := queue.pool.QueryContext(ctx, "SELECT id,queue_name,job_name,max_attempts,COALESCE(last_error,''),"+
		failureTimestamp+recentFailureOrder, boundedFailureLimit(limit))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	summaries := make([]FailureSummary, 0)
	for rows.Next() {
		var id, name, job, diagnostic string
		var tries int
		var failed sql.NullInt64
		if err := rows.Scan(&id, &name, &job, &tries, &diagnostic, &failed); err != nil {
			return nil, err
		}
		summaries = append(summaries, SummarizeFailure(id, "database", name, job, diagnostic, tries, failureTime(failed)))
	}
	return summaries, rows.Err()
}

// SummarizeFailure projects a retained failure into the shared console format.
func SummarizeFailure(id, connection, name, job, diagnostic string, tries int, failedAt *time.Time) FailureSummary {
	line, _, _ := strings.Cut(diagnostic, "\n")
	line = strings.TrimSpace(line)
	characters := 0
	for index := range line {
		if characters == 300 {
			line = line[:index]
			break
		}
		characters++
	}
	summary := FailureSummary{ID: id, Connection: connection, Queue: name, Job: job, MaxTries: tries, Exception: line}
	if failedAt != nil {
		iso := failedAt.UTC().Format("2006-01-02T15:04:05.000Z")
		summary.FailedAt = &iso
	}
	return summary
}

// boundedFailureLimit matches the reference queue's default and maximum list sizes.
func boundedFailureLimit(limit int) int {
	if limit <= 0 {
		return defaultFailureLimit
	}
	return min(limit, maxFailureLimit)
}

// failureTime converts a database UTC timestamp independently of the client session timezone.
func failureTime(value sql.NullInt64) *time.Time {
	if !value.Valid {
		return nil
	}
	stamp := time.UnixMicro(value.Int64).UTC()
	return &stamp
}

// readFailedJob decodes the exact same job fields used by replay and app inspection.
func readFailedJob(row interface{ Scan(...any) error }) (FailedJob, error) {
	var receipt FailedJob
	var stamp sql.NullInt64
	job, err := readJob(row, &receipt.Exception, &stamp)
	receipt.Job = job
	receipt.FailedAt = failureTime(stamp)
	return receipt, err
}
