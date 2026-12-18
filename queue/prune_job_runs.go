package queue

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/db3ai/framework-go/internal/ulid"
)

// JobRunRetention sets the age at which finished run records expire.
// JobTypes overrides the completed and cancelled window for named job types.
type JobRunRetention struct {
	CompletedDays float64            `json:"completedDays"`
	FailedDays    float64            `json:"failedDays"`
	JobTypes      map[string]float64 `json:"jobTypes,omitempty"`
}

const jobRunPruneBatch = 500

// DefaultJobRunRetention gives completed and cancelled runs 30 days and failures 90 days.
func DefaultJobRunRetention() JobRunRetention {
	return JobRunRetention{CompletedDays: 30, FailedDays: 90}
}

type jobRunPruneScope struct {
	predicate string
	values    []any
}

// PruneJobRuns removes expired runs and their attempts and events from the MariaDB history.
// A zero clock uses the current time. The application supplies the policy and schedules maintenance.
func PruneJobRuns(ctx context.Context, pool *sql.DB, retention JobRunRetention, now time.Time) (int64, error) {
	if pool == nil {
		return 0, errors.New("job run retention requires a MariaDB connection pool")
	}
	if now.IsZero() {
		now = time.Now()
	}
	names := make([]string, 0, len(retention.JobTypes))
	for name := range retention.JobTypes {
		names = append(names, name)
	}
	sort.Strings(names)
	completed := "status IN ('completed','cancelled')"
	general, err := newJobRunPruneScope(completed, retention.CompletedDays, now)
	if err != nil {
		return 0, err
	}
	if len(names) > 0 {
		general.predicate += " AND job_type NOT IN (" + jobRunPlaceholders(len(names)) + ")"
		for _, name := range names {
			general.values = append(general.values, name)
		}
	}
	scopes := []jobRunPruneScope{general}
	for _, name := range names {
		scope, err := newJobRunPruneScope(completed+" AND job_type = ?", retention.JobTypes[name], now, name)
		if err != nil {
			return 0, err
		}
		scopes = append(scopes, scope)
	}
	failed, err := newJobRunPruneScope("status = 'failed'", retention.FailedDays, now)
	if err != nil {
		return 0, err
	}
	scopes = append(scopes, failed)
	var deleted int64
	for _, scope := range scopes {
		for {
			batch, err := pruneJobRunBatch(ctx, pool, scope)
			if err != nil {
				return 0, err
			}
			deleted += batch
			if batch < jobRunPruneBatch {
				break
			}
		}
	}
	return deleted, nil
}

// newJobRunPruneScope validates the policy and computes an exclusive ULID cutoff before any rows are changed.
func newJobRunPruneScope(predicate string, days float64, now time.Time, arguments ...any) (jobRunPruneScope, error) {
	if math.IsNaN(days) || math.IsInf(days, 0) || days < 1 {
		return jobRunPruneScope{}, errors.New("job run retention must be at least one day")
	}
	cutoff, err := ulid.LowerBound(int64(float64(now.UnixMilli()) - days*86400000))
	if err != nil {
		return jobRunPruneScope{}, err
	}
	return jobRunPruneScope{"id < ? AND " + predicate, append([]any{cutoff}, arguments...)}, nil
}

// pruneJobRunBatch locks and deletes a bounded selection so competing cleaners cannot count the same run.
func pruneJobRunBatch(ctx context.Context, pool *sql.DB, scope jobRunPruneScope) (int64, error) {
	// A run must keep its diagnostics if deletion of any of its history fails.
	tx, err := pool.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, "SELECT id FROM job_runs WHERE "+scope.predicate+" ORDER BY id LIMIT ? FOR UPDATE", append(scope.values, jobRunPruneBatch)...)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	ids := make([]any, 0, jobRunPruneBatch)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return 0, err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if len(ids) == 0 {
		return 0, tx.Commit()
	}
	in := "(" + jobRunPlaceholders(len(ids)) + ")"
	for _, table := range []string{"job_run_events", "job_run_attempts"} {
		if _, err := tx.ExecContext(ctx, "DELETE FROM "+table+" WHERE run_id IN "+in, ids...); err != nil {
			return 0, err
		}
	}
	result, err := tx.ExecContext(ctx, "DELETE FROM job_runs WHERE id IN "+in, ids...)
	if err != nil {
		return 0, err
	}
	deleted, err := result.RowsAffected()
	if err != nil {
		return 0, err
	}
	return deleted, tx.Commit()
}

// jobRunPlaceholders reserves one bound parameter for each selected identifier.
func jobRunPlaceholders(count int) string {
	return strings.Repeat("?,", count-1) + "?"
}
