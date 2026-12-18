package queue_test

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/internal/ulid"
	"github.com/db3ai/framework-go/queue"
	"github.com/go-sql-driver/mysql"
)

type retentionFixture struct {
	Now       time.Time
	Retention queue.JobRunRetention
	BulkCount int
	Cases     []struct {
		Name, JobType, Status, Parent string
		AgeDays                       float64
		ExtraMillis                   int64
		Pruned                        bool
	}
}

// TestSharedJobRunRetention verifies the shared windows, evidence, batching and rollback in MariaDB.
func TestSharedJobRunRetention(t *testing.T) {
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" || os.Getenv("DB3_TEST_DSN") == "" {
		t.Skip("set DB3_CONTRACTS_DIR and DB3_TEST_DSN for the retained run contract")
	}
	payload, err := os.ReadFile(filepath.Join(root, "fixtures", "job-run-retention-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture retentionFixture
	if err := json.Unmarshal(payload, &fixture); err != nil {
		t.Fatal(err)
	}
	pool := openJobRunFixture(t)
	ctx := t.Context()
	if _, err := migrations.Apply(ctx, pool, migrations.Policy{}, queue.JobRunHistoryMigrations()); err != nil {
		t.Fatal(err)
	}
	ids := make(map[string]string)
	expected := int64(0)
	for index, example := range fixture.Cases {
		millis := fixture.Now.UnixMilli() - int64(example.AgeDays*86400000) - example.ExtraMillis
		boundary, err := ulid.LowerBound(millis)
		if err != nil {
			t.Fatal(err)
		}
		id := boundary[:10] + fmt.Sprintf("%016d", index)
		ids[example.Name] = id
		retentionExec(t, pool, "INSERT INTO job_runs (id, job_type, tenant_id, status, input, state, parent_run_id, created_at) VALUES (?,?,'fixture',?,'{}','{}',NULLIF(?,''),UTC_TIMESTAMP())",
			id, example.JobType, example.Status, ids[example.Parent])
		retentionExec(t, pool, "INSERT INTO job_run_attempts (id,run_id,tenant_id,attempt,delivery_id,status,started_at) VALUES (?,?,'fixture',1,'delivery',?,UTC_TIMESTAMP())", id, id, example.Status)
		retentionExec(t, pool, "INSERT INTO job_run_events (id,run_id,tenant_id,message) VALUES (?,?,'fixture','recorded')", id, id)
		if example.Pruned {
			expected++
		}
	}
	invalid := queue.JobRunRetention{CompletedDays: fixture.Retention.CompletedDays, FailedDays: 0}
	if _, err := queue.PruneJobRuns(ctx, pool, invalid, fixture.Now); err == nil {
		t.Fatal("invalid policy was accepted")
	}
	retentionExec(t, pool, "CREATE TRIGGER deny_run_delete BEFORE DELETE ON job_runs FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'test retention rollback'")
	if _, err := queue.PruneJobRuns(ctx, pool, fixture.Retention, fixture.Now); err == nil || !strings.Contains(err.Error(), "test retention rollback") {
		t.Fatalf("expected the database to reject pruning: %v", err)
	}
	for _, id := range ids {
		assertRunEvidence(t, pool, id, 1)
	}
	retentionExec(t, pool, "DROP TRIGGER deny_run_delete")
	if deleted, err := queue.PruneJobRuns(ctx, pool, fixture.Retention, fixture.Now); err != nil || deleted != expected {
		t.Fatalf("deleted %d runs, want %d: %v", deleted, expected, err)
	}
	for _, example := range fixture.Cases {
		total := 1
		if example.Pruned {
			total = 0
		}
		assertRunEvidence(t, pool, ids[example.Name], total)
	}
	old, err := ulid.LowerBound(fixture.Now.AddDate(0, 0, -50).UnixMilli())
	if err != nil {
		t.Fatal(err)
	}
	for index := range fixture.BulkCount {
		id := old[:10] + fmt.Sprintf("%016d", index)
		retentionExec(t, pool, "INSERT INTO job_runs (id, job_type, tenant_id, status, input, state) VALUES (?,'Batch','fixture','completed','{}','{}')", id)
	}
	type result struct {
		count int64
		err   error
	}
	results := make(chan result, 2)
	for range 2 {
		go func() {
			count, err := queue.PruneJobRuns(ctx, pool, fixture.Retention, fixture.Now)
			results <- result{count, err}
		}()
	}
	first, second := <-results, <-results
	if first.err != nil || second.err != nil || first.count+second.count != int64(fixture.BulkCount) {
		t.Fatalf("concurrent batches returned %+v and %+v", first, second)
	}
	if deleted, err := queue.PruneJobRuns(ctx, pool, fixture.Retention, fixture.Now); err != nil || deleted != 0 {
		t.Fatalf("retry deleted %d more runs: %v", deleted, err)
	}
}

// openJobRunFixture isolates histories from other queue tests and drops only its own schema.
func openJobRunFixture(t *testing.T) *sql.DB {
	t.Helper()
	config, err := mysql.ParseDSN(os.Getenv("DB3_TEST_DSN"))
	if err != nil || !strings.HasPrefix(config.DBName, "db3_go_test_") {
		t.Fatal("a disposable db3_go_test_ database is required")
	}
	admin := openRetentionPool(t, config)
	id, err := ulid.New()
	if err != nil {
		t.Fatal(err)
	}
	name := "db3_go_test_history_" + strings.ToLower(id)
	retentionExec(t, admin, "CREATE DATABASE `"+name+"`")
	t.Cleanup(func() {
		if _, err := admin.Exec("DROP DATABASE `" + name + "`"); err != nil {
			t.Error(err)
		}
	})
	config.DBName = name
	return openRetentionPool(t, config)
}

// openRetentionPool registers cleanup for one disposable fixture connection pool.
func openRetentionPool(t *testing.T, config *mysql.Config) *sql.DB {
	t.Helper()
	pool, err := sql.Open("mysql", config.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pool.Close() })
	return pool
}

// retentionExec reports failed fixture setup at the caller.
func retentionExec(t *testing.T, pool *sql.DB, query string, arguments ...any) {
	t.Helper()
	if _, err := pool.ExecContext(t.Context(), query, arguments...); err != nil {
		t.Fatal(err)
	}
}

// assertRunEvidence checks the complete set of one run and its diagnostic records.
func assertRunEvidence(t *testing.T, pool *sql.DB, id string, want int) {
	t.Helper()
	for _, query := range []string{
		"SELECT COUNT(*) FROM job_runs WHERE id=?",
		"SELECT COUNT(*) FROM job_run_attempts WHERE run_id=?",
		"SELECT COUNT(*) FROM job_run_events WHERE run_id=?",
	} {
		var count int
		if err := pool.QueryRowContext(t.Context(), query, id).Scan(&count); err != nil || count != want {
			t.Fatalf("run %s evidence has %d rows, want %d: %v", id, count, want, err)
		}
	}
}
