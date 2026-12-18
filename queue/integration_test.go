package queue_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/queue"
	"github.com/go-sql-driver/mysql"
)

// TestMariaDBDispatchAndLease verifies dispatch, retry and stale worker fencing.
func TestMariaDBDispatchAndLease(t *testing.T) {
	dsn := os.Getenv("DB3_TEST_DSN")
	if dsn == "" {
		t.Skip("set DB3_TEST_DSN to run durable queue tests")
	}
	config, err := mysql.ParseDSN(dsn)
	if err != nil || !strings.HasPrefix(config.DBName, "db3_go_test_") {
		t.Fatal("a disposable db3_go_test_ database is required")
	}
	pool, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pool.Close() })
	work, err := queue.New(pool)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if err := work.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	identity, err := db.NewID()
	if err != nil {
		t.Fatal(err)
	}
	queueName := "notes-" + identity
	options := queue.Options{MaxAttempts: 3, IdempotencyKey: "notes-summary-123"}
	id, err := work.Dispatch(ctx, queueName, "summarize", 1, []byte(`{"note":"123"}`), options)
	if err != nil {
		t.Fatal(err)
	}
	same, err := work.Dispatch(ctx, queueName, "summarize", 1, []byte(`{"note":"123"}`), options)
	if err != nil || same != id {
		t.Fatalf("retry lost the original dispatch ID: %v", err)
	}
	if _, err := work.Dispatch(ctx, queueName, "summarize", 1, []byte(`{"note":"456"}`), options); !errors.Is(err, queue.ErrIdempotencyConflict) {
		t.Fatalf("unexpected conflicting dispatch result: %v", err)
	}
	changedPolicy := options
	changedPolicy.FailOnExpiredFinalAttempt = true
	if _, err := work.Dispatch(ctx, queueName, "summarize", 1, []byte(`{"note":"123"}`), changedPolicy); !errors.Is(err, queue.ErrIdempotencyConflict) {
		t.Fatalf("changing the expiry policy reused an accepted key: %v", err)
	}
	stored, err := work.Find(ctx, queueName, id)
	if err != nil || stored.State != "queued" || stored.Attempts != 0 {
		t.Fatalf("dispatch acknowledgement did not persist a queued job: %v", err)
	}
	if other, err := work.Claim(ctx, "mail", time.Minute); err != nil || other != nil {
		t.Fatalf("unexpected job for another queue: %v", err)
	}
	first, err := work.Claim(ctx, queueName, time.Minute)
	if err != nil || first == nil || first.Attempts != 1 {
		t.Fatalf("could not claim first attempt: %v", err)
	}
	if err := work.Renew(ctx, *first, time.Second); err != nil {
		t.Fatalf("could not renew a current lease: %v", err)
	}
	if second, err := work.Claim(ctx, queueName, time.Minute); err != nil || second != nil {
		t.Fatalf("claimed a live lease twice: %v", err)
	}
	if _, err := pool.ExecContext(ctx, "UPDATE db3_go_jobs SET lease_until = UTC_TIMESTAMP(6) WHERE id = ?", id); err != nil {
		t.Fatal(err)
	}
	second, err := work.Claim(ctx, queueName, time.Minute)
	if err != nil || second == nil || second.Attempts != 2 {
		t.Fatalf("could not recover an expired lease: %v", err)
	}
	if err := work.Finish(ctx, *first, true, 0); !errors.Is(err, queue.ErrLeaseLost) {
		t.Fatalf("stale attempt was allowed to finish: %v", err)
	}
	if err := work.Finish(ctx, *second, false, 0); err != nil {
		t.Fatal(err)
	}
	worker := queue.Worker{Queue: work, LeaseFor: time.Minute, Handlers: map[queue.JobType]queue.Handler{
		{Name: "summarize", Version: 1}: func(_ context.Context, job queue.Job) error {
			if job.ID != id || job.Attempts != 3 {
				return errors.New("unexpected job attempt")
			}
			return nil
		},
	}}
	if processed, err := worker.ProcessOne(ctx, queueName); err != nil || !processed {
		t.Fatalf("final attempt did not run: %v", err)
	}
	stored, err = work.Find(ctx, queueName, id)
	if err != nil || stored.State != "succeeded" || stored.Attempts != 3 {
		t.Fatalf("success was not persisted: %v", err)
	}
	t.Run("one-connection transaction acceptance and settlement", func(t *testing.T) {
		pool.SetMaxOpenConns(1)
		verifyTransaction(t, pool, work, identity)
	})
	t.Run("shared final lease recovery", func(t *testing.T) {
		verifySharedExpiry(t, pool, work, identity)
	})
	t.Run("legacy final lease policy keeps the original receipt", func(t *testing.T) {
		verifyLegacyExpiry(t, pool, work, identity)
	})
	t.Run("row change during a claim retries the transaction", func(t *testing.T) {
		verifyClaimRetry(t, pool, work, identity)
	})
	t.Run("worker observations describe active and drained slots", func(t *testing.T) {
		pool.SetMaxOpenConns(4)
		verifyWorkerPresence(t, pool, work, identity)
	})
	t.Run("local worker shutdown bars a callback that has not started its claim", func(t *testing.T) {
		verifyLocalAdmissionStops(t, work, identity)
	})
	t.Run("shared durable retry policy", func(t *testing.T) {
		verifySharedRetryPolicy(t, pool, work, identity)
	})
}

// verifyLocalAdmissionStops cancels the host after a callback starts and before it asks for a lease.
func verifyLocalAdmissionStops(t *testing.T, work *queue.Queue, identity string) {
	t.Helper()
	ctx := t.Context()
	name := "local-drain-" + identity
	id, err := work.Dispatch(ctx, name, "report", 1, []byte(`{}`), queue.Options{})
	if err != nil {
		t.Fatal(err)
	}
	lifecycle, stop := context.WithCancel(ctx)
	defer stop()
	var claim *queue.Lease
	var claimErr error
	err = work.WorkLocal(lifecycle, name, nil, func(attempt context.Context) (bool, error) {
		stop()
		claim, claimErr = work.Claim(attempt, name, time.Minute)
		return claim != nil, claimErr
	})
	if err != nil || claim != nil || !errors.Is(claimErr, context.Canceled) {
		t.Fatalf("local shutdown did not stop admission: claim=%v, claim error=%v, worker error=%v", claim, claimErr, err)
	}
	job, err := work.Find(ctx, name, id)
	if err != nil || job.State != "queued" || job.Attempts != 0 {
		t.Fatalf("shutdown touched the waiting delivery: %+v, %v", job, err)
	}
}

// verifyClaimRetry returns the same MariaDB diagnostic as a rejected locking read during reservation.
func verifyClaimRetry(t *testing.T, pool *sql.DB, work *queue.Queue, identity string) {
	t.Helper()
	ctx := t.Context()
	name := "claim-retry-" + identity
	// Use one connection so the session-local count persists across the reverted transactions.
	pool.SetMaxOpenConns(1)
	trigger := fmt.Sprintf(`CREATE TRIGGER db3_go_queue_claim_test BEFORE UPDATE ON db3_go_jobs FOR EACH ROW
		BEGIN
			IF NEW.queue_name = '%s' AND NEW.state = 'running' AND COALESCE(@db3_queue_claim_test_remaining,0) > 0 THEN
				SET @db3_queue_claim_test_remaining = @db3_queue_claim_test_remaining - 1;
				SIGNAL SQLSTATE 'HY000' SET MYSQL_ERRNO = 1020, MESSAGE_TEXT = 'fixture row changed after the read view';
			END IF;
		END`, name)
	if _, err := pool.ExecContext(ctx, trigger); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := pool.ExecContext(context.Background(), "DROP TRIGGER db3_go_queue_claim_test"); err != nil {
			t.Error(err)
		}
	})
	id, err := work.Dispatch(ctx, name, "report", 1, []byte(`{}`), queue.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.ExecContext(ctx, "SET @db3_queue_claim_test_remaining=1"); err != nil {
		t.Fatal(err)
	}
	lease, err := work.Claim(ctx, name, time.Minute)
	if err != nil || lease == nil || lease.ID != id || lease.Attempts != 1 {
		t.Fatalf("claim after rejected reservation: %+v, %v", lease, err)
	}
	if err := work.Finish(ctx, *lease, true, 0); err != nil {
		t.Fatal(err)
	}
	next, err := work.Dispatch(ctx, name, "report", 1, []byte(`{}`), queue.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.ExecContext(ctx, "SET @db3_queue_claim_test_remaining=4"); err != nil {
		t.Fatal(err)
	}
	lease, err = work.Claim(ctx, name, time.Minute)
	var diagnostic *mysql.MySQLError
	if lease != nil || !errors.As(err, &diagnostic) || diagnostic.Number != 1020 {
		t.Fatalf("repeated snapshot conflicts should return the database diagnostic: %+v, %v", lease, err)
	}
	var remaining int
	if err := pool.QueryRowContext(ctx, "SELECT @db3_queue_claim_test_remaining").Scan(&remaining); err != nil || remaining != 1 {
		t.Fatalf("claim did not bound the retry count: %d, %v", remaining, err)
	}
	job, err := work.Find(ctx, name, next)
	if err != nil || job.State != "queued" || job.Attempts != 0 {
		t.Fatalf("rejected claims changed the queued job: %+v, %v", job, err)
	}
}

// verifySharedExpiry exercises reclaim, terminal results and deferral against the portable cases.
func verifySharedExpiry(t *testing.T, pool *sql.DB, work *queue.Queue, identity string) {
	t.Helper()
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		t.Skip("set DB3_CONTRACTS_DIR to run the shared lease cases")
	}
	data, err := os.ReadFile(filepath.Join(root, "fixtures", "queue-expiry.json"))
	if err != nil {
		t.Fatal(err)
	}
	var contract struct {
		MaxAttempts          int
		AttemptsBeforeExpiry int
		Cases                []struct {
			Handler             string
			ReplacementAttempts []int
			FinalStatus         string
		}
	}
	if err := json.Unmarshal(data, &contract); err != nil {
		t.Fatal(err)
	}
	for _, example := range contract.Cases {
		t.Run(example.Handler, func(t *testing.T) {
			ctx := t.Context()
			name := "expiry-" + example.Handler + "-" + identity
			id, err := work.Dispatch(ctx, name, "summary", 1, []byte(`{}`), queue.Options{MaxAttempts: contract.MaxAttempts})
			if err != nil {
				t.Fatal(err)
			}
			first, err := work.Claim(ctx, name, time.Minute)
			if err != nil || first == nil || first.ID != id || first.Attempts != contract.AttemptsBeforeExpiry {
				t.Fatalf("initial job: %+v, %v", first, err)
			}
			if _, err := pool.ExecContext(ctx, "UPDATE db3_go_jobs SET lease_until=UTC_TIMESTAMP(6) WHERE id=?", id); err != nil {
				t.Fatal(err)
			}
			for index, attempt := range example.ReplacementAttempts {
				replacement, err := work.Claim(ctx, name, time.Minute)
				if err != nil || replacement == nil || replacement.ID != id || replacement.Attempts != attempt {
					t.Fatalf("replacement attempt %d: %+v, %v", attempt, replacement, err)
				}
				if err := work.Finish(ctx, *first, true, 0); !errors.Is(err, queue.ErrLeaseLost) {
					t.Fatalf("expired owner settled live work: %v", err)
				}
				if example.Handler == "defer" && index == 0 {
					deferred, err := work.Begin(ctx, nil)
					if err != nil {
						t.Fatal(err)
					}
					defer deferred.SQL().Rollback()
					if err := deferred.Defer(ctx, *replacement, 0); err != nil {
						t.Fatal(err)
					}
					if err := deferred.SQL().Commit(); err != nil {
						t.Fatal(err)
					}
				} else if err := work.Finish(ctx, *replacement, example.Handler != "failure", 0); err != nil {
					t.Fatal(err)
				}
			}
			saved, err := work.Find(ctx, name, id)
			if err != nil || saved.State != example.FinalStatus {
				t.Fatalf("terminal job = %+v, %v", saved, err)
			}
			if unexpected, err := work.Claim(ctx, name, time.Minute); unexpected != nil || err != nil {
				t.Fatalf("terminal work was reclaimable: %+v, %v", unexpected, err)
			}
		})
	}
}

// verifyLegacyExpiry treats a missing policy as a pre-upgrade row with a stable acceptance key.
func verifyLegacyExpiry(t *testing.T, pool *sql.DB, work *queue.Queue, identity string) {
	t.Helper()
	ctx := t.Context()
	name := "legacy-expiry-" + identity
	options := queue.Options{MaxAttempts: 1, IdempotencyKey: "legacy-key"}
	id, err := work.Dispatch(ctx, name, "summary", 1, []byte(`{}`), options)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.ExecContext(ctx, "UPDATE db3_go_jobs SET fail_on_expired_final_attempt=NULL WHERE id=?", id); err != nil {
		t.Fatal(err)
	}
	if repeated, err := work.Dispatch(ctx, name, "summary", 1, []byte(`{}`), options); repeated != id || err != nil {
		t.Fatalf("the upgraded producer did not recover the old receipt: %s, %v", repeated, err)
	}
	archive, err := work.Begin(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer archive.SQL().Rollback()
	if err := archive.RetainReceipt(ctx, id, []byte(`{"source":"legacy"}`)); err != nil {
		t.Fatal(err)
	}
	if err := archive.SQL().Commit(); err != nil {
		t.Fatal(err)
	}
	if lease, err := work.Claim(ctx, name, time.Minute); lease == nil || err != nil || !lease.FailOnExpiredFinalAttempt {
		t.Fatalf("old lease policy was not retained: %+v, %v", lease, err)
	}
	if _, err := pool.ExecContext(ctx, "UPDATE db3_go_jobs SET lease_until=UTC_TIMESTAMP(6) WHERE id=?", id); err != nil {
		t.Fatal(err)
	}
	ready, err := work.Dispatch(ctx, name, "summary", 1, []byte(`{}`), queue.Options{})
	if err != nil {
		t.Fatal(err)
	}
	pool.SetMaxOpenConns(4)
	// Model an operator holding the expired delivery while another worker claims the queue.
	locked, err := pool.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer locked.Rollback()
	var held string
	if err := locked.QueryRowContext(ctx, "SELECT id FROM db3_go_jobs WHERE id=? FOR UPDATE", id).Scan(&held); err != nil || held != id {
		t.Fatalf("lock the expired attempt: %s, %v", held, err)
	}
	claim, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	next, err := work.Claim(claim, name, time.Minute)
	if err != nil || next == nil || next.ID != ready || next.Attempts != 1 {
		t.Fatalf("a locked expired attempt blocked independent work: %+v, %v", next, err)
	}
	if err := locked.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := work.Finish(ctx, *next, true, 0); err != nil {
		t.Fatal(err)
	}
	if replacement, err := work.Claim(ctx, name, time.Minute); replacement != nil || err != nil {
		t.Fatalf("old policy let the handler run again: %+v, %v", replacement, err)
	}
	if saved, err := work.Find(ctx, name, id); err != nil || saved.State != "failed" {
		t.Fatalf("old policy did not settle the expired job: %+v, %v", saved, err)
	}
	var outcome, diagnostic string
	var attempts int
	err = pool.QueryRowContext(ctx, "SELECT status,attempts,last_error FROM db3_go_queue_receipts WHERE job_id=?", id).Scan(&outcome, &attempts, &diagnostic)
	if err != nil || outcome != "failed" || attempts != 1 || diagnostic != "retry budget exhausted after an expired attempt" {
		t.Fatalf("the expired job lost its receipt: %s after %d attempts, %q, %v", outcome, attempts, diagnostic, err)
	}
}

// verifyTransaction proves domain writes and job acceptance or settlement
// commit together. One SQL connection detects an accidental pool checkout.
func verifyTransaction(t *testing.T, pool *sql.DB, work *queue.Queue, identity string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := pool.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS db3_go_queue_test_effects (
		id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY, recorded INT NOT NULL
	) ENGINE=InnoDB`); err != nil {
		t.Fatal(err)
	}
	queueName := "workflows-" + identity
	options := queue.Options{IdempotencyKey: "workflow-run:step-1"}
	// The job and its parent effect must disappear together on rollback.
	dropped, err := work.Begin(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer dropped.SQL().Rollback()
	if _, err := dropped.SQL().ExecContext(ctx, "INSERT INTO db3_go_queue_test_effects VALUES(?,0)", identity); err != nil {
		t.Fatal(err)
	}
	discardedID, err := dropped.Dispatch(ctx, queueName, "step", 1, []byte(`{"step":"normalise"}`), options)
	if err != nil {
		t.Fatal(err)
	}
	if err := dropped.SQL().Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, err := work.Find(ctx, queueName, discardedID); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("aborted domain write left a runnable job: %v", err)
	}
	// A committed effect and its job become visible together.
	accepted, err := work.Begin(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer accepted.SQL().Rollback()
	if _, err := accepted.SQL().ExecContext(ctx, "INSERT INTO db3_go_queue_test_effects VALUES(?,0)", identity); err != nil {
		t.Fatal(err)
	}
	jobID, err := accepted.Dispatch(ctx, queueName, "step", 1, []byte(`{"step":"normalise"}`), options)
	if err != nil || jobID == discardedID {
		t.Fatalf("could not accept a new job after rollback: %v", err)
	}
	if err := accepted.SQL().Commit(); err != nil {
		t.Fatal(err)
	}
	lease, err := work.Claim(ctx, queueName, time.Minute)
	if err != nil || lease == nil || lease.ID != jobID {
		t.Fatalf("could not claim committed job: %v", err)
	}
	// The effect and successful acknowledgement must not survive independently.
	complete, err := work.Begin(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer complete.SQL().Rollback()
	if _, err := complete.SQL().ExecContext(ctx, "UPDATE db3_go_queue_test_effects SET recorded=1 WHERE id=?", identity); err != nil {
		t.Fatal(err)
	}
	if err := complete.Finish(ctx, *lease, true, 0); err != nil {
		t.Fatal(err)
	}
	if err := complete.SQL().Rollback(); err != nil {
		t.Fatal(err)
	}
	job, err := work.Find(ctx, queueName, jobID)
	if err != nil || job.State != "running" {
		t.Fatalf("rolled-back effect left a settled job: %v", err)
	}
	var applied int
	if err := pool.QueryRowContext(ctx, "SELECT recorded FROM db3_go_queue_test_effects WHERE id=?", identity).Scan(&applied); err != nil || applied != 0 {
		t.Fatalf("rolled-back effect visible: %d, %v", applied, err)
	}
}
