package scheduler

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/db3ai/framework-go/queue"
	"github.com/go-sql-driver/mysql"
)

// ErrOutstandingWork identifies work that would lose its current handler.
var ErrOutstandingWork = errors.New("outstanding jobs or schedule dispatch")

// MaintenanceQueries is the connection or transaction reserved by an installation change.
type MaintenanceQueries interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// CheckAppWork verifies exact pending job contracts while the host holds producers and workers offline.
// Unstarted jobs linked to ordinary scheduled receipts can be retired in the final transaction.
func CheckAppWork(ctx context.Context, conn MaintenanceQueries, owned []string, retained []queue.JobType) error {
	return checkAppWork(ctx, conn, owned, retained, true, nil)
}

// CheckExpansionWork verifies pending work against the shared job versions and schedule bindings.
// Online expansion keeps every pending delivery, including unstarted scheduled jobs.
func CheckExpansionWork(ctx context.Context, conn MaintenanceQueries, owned []string, retained []queue.JobType, bindings []Contract) error {
	return checkAppWork(ctx, conn, owned, retained, false, bindings)
}

// CheckNoAppWork requires every owned queue job and schedule receipt to have a terminal outcome.
func CheckNoAppWork(ctx context.Context, conn MaintenanceQueries, owned []string) error {
	return checkAppWork(ctx, conn, owned, nil, false, nil)
}

// checkAppWork detects unresolved receipts and checks the durable jobs selected by the release policy.
func checkAppWork(ctx context.Context, conn MaintenanceQueries, owned []string, retained []queue.JobType, retireWaiting bool, bindings []Contract) error {
	if len(owned) == 0 {
		return nil
	}
	schedules, err := tablePresent(ctx, conn, "SELECT job_name FROM db3_go_scheduled_occurrences LIMIT 0")
	if err != nil {
		return err
	}
	jobs, err := tablePresent(ctx, conn, "SELECT job_name FROM db3_go_jobs LIMIT 0")
	if err != nil {
		return err
	}
	args := make([]any, 0, len(owned)+1)
	for _, name := range owned {
		args = append(args, name)
	}
	filter := placeholders(len(owned))
	if schedules {
		join := ""
		unresolved := "TRUE"
		if jobs {
			join = " LEFT JOIN db3_go_jobs j ON " + sameScheduledJob
			unresolved = "j.id IS NULL"
		}
		var pending bool
		if err := conn.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM db3_go_scheduled_occurrences o`+
			join+` WHERE o.job_name IN (`+filter+`) AND `+unresolved+")", args...).Scan(&pending); err != nil {
			return err
		}
		if pending {
			return ErrOutstandingWork
		}
	}
	if !jobs {
		return nil
	}
	statement := `SELECT DISTINCT j.job_name,j.version FROM db3_go_jobs j
		WHERE j.job_name IN (` + filter + `) AND j.state IN ('queued','running')`
	if schedules && retireWaiting {
		statement += " AND NOT ((" + unstartedScheduledJob + ") AND EXISTS (" +
			"SELECT 1 FROM db3_go_scheduled_occurrences o WHERE " + sameScheduledJob + "))"
	}
	if err := checkJobTypes(ctx, conn, statement+" LIMIT ?", append(args, len(retained)+1), retained); err != nil {
		return err
	}
	if err := checkChainedJobs(ctx, conn, owned, retained); err != nil {
		return err
	}
	if schedules && !retireWaiting && len(retained) > 0 {
		return checkScheduledBindings(ctx, conn, filter, args, bindings)
	}
	return nil
}

// checkChainedJobs prevents a release from stranding a versioned continuation behind another app.
func checkChainedJobs(ctx context.Context, conn MaintenanceQueries, owned []string, retained []queue.JobType) error {
	present, err := queueHasColumn(ctx, conn, "chained")
	if err != nil || !present {
		return err
	}
	rows, err := conn.QueryContext(ctx, "SELECT chained FROM db3_go_jobs WHERE state IN ('queued','running') AND chained IS NOT NULL")
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var encoded []byte
		if err := rows.Scan(&encoded); err != nil {
			return err
		}
		var identities []struct {
			Job            string `json:"job"`
			PayloadVersion uint32 `json:"payloadVersion"`
		}
		if err := json.Unmarshal(encoded, &identities); err != nil {
			return fmt.Errorf("invalid active queue chain: %w", err)
		}
		for _, identity := range identities {
			job := queue.JobType{Name: identity.Job, Version: identity.PayloadVersion}
			if slices.Contains(owned, job.Name) && !slices.Contains(retained, job) {
				return fmt.Errorf("%w: chained %s version %d", ErrOutstandingWork, job.Name, job.Version)
			}
		}
	}
	return rows.Err()
}

// checkJobTypes checks distinct selected job declarations without loading job bodies.
func checkJobTypes(ctx context.Context, conn MaintenanceQueries, statement string, args []any, retained []queue.JobType) error {
	rows, err := conn.QueryContext(ctx, statement, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	allowed := make(map[queue.JobType]bool, len(retained))
	for _, job := range retained {
		allowed[job] = true
	}
	for rows.Next() {
		var job queue.JobType
		if err := rows.Scan(&job.Name, &job.Version); err != nil {
			return err
		}
		if !allowed[job] {
			return fmt.Errorf("%w: %s version %d", ErrOutstandingWork, job.Name, job.Version)
		}
	}
	return rows.Err()
}

// checkScheduledBindings matches active linked deliveries to normalized schedule contracts.
func checkScheduledBindings(ctx context.Context, conn MaintenanceQueries, filter string, names []any, bindings []Contract) error {
	present, err := queueHasColumn(ctx, conn, "named_payload_sha256")
	if err != nil {
		return err
	}
	payloadDigest := "SHA2(j.payload,256)"
	if present {
		payloadDigest = "COALESCE(LOWER(HEX(j.named_payload_sha256)),SHA2(j.payload,256))"
	}
	rows, err := conn.QueryContext(ctx, `SELECT DISTINCT o.schedule_name,o.queue_name,j.job_name,j.version,
		CAST(o.timing AS BINARY),`+payloadDigest+`,j.max_attempts
		FROM db3_go_scheduled_occurrences o JOIN db3_go_jobs j ON `+sameScheduledJob+
		` WHERE j.job_name IN (`+filter+`) AND j.state IN ('queued','running') LIMIT ?`, append(names, len(bindings)+1)...)
	if err != nil {
		return err
	}
	defer rows.Close()
	expected := make(map[string]Contract, len(bindings))
	for _, binding := range bindings {
		expected[binding.Name] = binding
	}
	for rows.Next() {
		var stored Contract
		if err := rows.Scan(&stored.Name, &stored.Queue, &stored.Job.Name, &stored.Job.Version,
			&stored.Timing, &stored.PayloadDigest, &stored.MaxAttempts); err != nil {
			return err
		}
		if binding, exists := expected[stored.Name]; !exists || binding != stored {
			return fmt.Errorf("%w: recorded schedule %q differs from the release binding", ErrOutstandingWork, stored.Name)
		}
	}
	return rows.Err()
}

const sameScheduledJob = "j.id=o.job_id AND j.queue_name=o.queue_name AND j.job_name=o.job_name"
const unstartedScheduledJob = "j.state='queued' AND j.attempts=0 AND j.deferred=0 AND j.last_error IS NULL"

// RetireAppSchedules removes only unstarted linked jobs whose exact contracts are being retired.
// The caller commits the change to the installation state in this same transaction.
func RetireAppSchedules(ctx context.Context, tx *sql.Tx, owned []string, retained []queue.JobType) error {
	if len(owned) == 0 {
		return nil
	}
	for _, lookup := range []string{
		"SELECT job_name FROM db3_go_scheduled_occurrences LIMIT 0",
		"SELECT job_name FROM db3_go_jobs LIMIT 0",
	} {
		exists, err := tablePresent(ctx, tx, lookup)
		if err != nil || !exists {
			return err
		}
	}
	args := make([]any, 0, len(owned)+len(retained)*2)
	for _, name := range owned {
		args = append(args, name)
	}
	selection := " FROM db3_go_scheduled_occurrences o JOIN db3_go_jobs j ON " +
		sameScheduledJob + " WHERE j.job_name IN (" + placeholders(len(owned)) + ") AND " + unstartedScheduledJob
	if len(retained) > 0 {
		selection += " AND (j.job_name,j.version) NOT IN (" + strings.TrimSuffix(strings.Repeat("(?,?),", len(retained)), ",") + ")"
		for _, job := range retained {
			args = append(args, job.Name, job.Version)
		}
	}
	present, err := queueHasColumn(ctx, tx, "recorded_run_id")
	if err != nil {
		return err
	}
	if present {
		if err := retireRecordedSchedules(ctx, tx, selection, args); err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, "DELETE o,j"+selection, args...)
	return err
}

// retireRecordedSchedules preserves saved history before retiring its linked occurrence.
func retireRecordedSchedules(ctx context.Context, tx *sql.Tx, selection string, args []any) error {
	rows, err := tx.QueryContext(ctx, "SELECT o.id,j.id,j.queue_name"+selection+" AND j.recorded_run_id IS NOT NULL FOR UPDATE", args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	type occurrence struct{ id, job, lane string }
	var recorded []occurrence
	for rows.Next() {
		var item occurrence
		if err := rows.Scan(&item.id, &item.job, &item.lane); err != nil {
			return err
		}
		recorded = append(recorded, item)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for _, item := range recorded {
		removed, err := queue.CancelWaitingDelivery(ctx, tx, item.lane, item.job)
		if err != nil {
			return err
		}
		if !removed {
			return ErrOutstandingWork
		}
		if _, err := tx.ExecContext(ctx, "DELETE FROM db3_go_scheduled_occurrences WHERE id=?", item.id); err != nil {
			return err
		}
	}
	return nil
}

// queueHasColumn detects optional metadata without requiring legacy schemas to expand during maintenance.
func queueHasColumn(ctx context.Context, conn MaintenanceQueries, name string) (bool, error) {
	var present bool
	err := conn.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='db3_go_jobs' AND COLUMN_NAME=?)`, name).Scan(&present)
	return present, err
}

// tablePresent distinguishes absent metadata from failures such as permissions or drift.
func tablePresent(ctx context.Context, conn MaintenanceQueries, query string) (bool, error) {
	rows, err := conn.QueryContext(ctx, query)
	if err != nil {
		var server *mysql.MySQLError
		if errors.As(err, &server) && server.Number == 1146 {
			return false, nil
		}
		return false, err
	}
	return true, rows.Close()
}

// placeholders renders only parameter markers for a nonempty SQL list.
func placeholders(count int) string { return strings.TrimSuffix(strings.Repeat("?,", count), ",") }
