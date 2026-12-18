package queue

import (
	"context"

	"github.com/db3ai/framework-go/db/migrations"
)

// schema records the initial MariaDB tables and the additive upgrades needed by older installs.
var schema = migrations.MustDefine("framework/queue", []migrations.Migration{
	{
		ID: "20261211000000_initial", Phase: migrations.Expand, Up: []string{
			`CREATE TABLE IF NOT EXISTS db3_go_jobs (
		id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
		queue_name VARCHAR(80) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
		job_name VARCHAR(120) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
		version INT UNSIGNED NOT NULL,
		payload MEDIUMBLOB NOT NULL,
		state ENUM('queued','running','succeeded','failed') NOT NULL DEFAULT 'queued',
		attempts INT NOT NULL DEFAULT 0,
		max_attempts INT NOT NULL,
		fail_on_expired_final_attempt BOOLEAN NULL,
		available_at DATETIME(6) NOT NULL,
		lease_token BINARY(16) NULL,
		lease_until DATETIME(6) NULL,
		idempotency_key VARCHAR(120) CHARACTER SET ascii COLLATE ascii_bin NULL,
		predecessor_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
		INDEX due_jobs (queue_name, state, available_at, id),
		INDEX expired_jobs (queue_name, state, lease_until),
		UNIQUE KEY (queue_name, idempotency_key)
	) ENGINE=InnoDB`,
			`ALTER TABLE db3_go_jobs
		ADD COLUMN IF NOT EXISTS predecessor_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
		ADD COLUMN IF NOT EXISTS fail_on_expired_final_attempt BOOLEAN NULL`,
		},
	},
	{
		ID: "20261212132800_attempt_diagnostics", Phase: migrations.Expand, Up: []string{
			`ALTER TABLE db3_go_jobs
			ADD COLUMN IF NOT EXISTS deferred BOOLEAN NOT NULL DEFAULT 0,
			ADD COLUMN IF NOT EXISTS last_error TEXT NULL`,
		},
	},
	{
		ID: "20261212141000_retry_lineage", Phase: migrations.Expand, Up: []string{
			`ALTER TABLE db3_go_jobs
			ADD COLUMN IF NOT EXISTS retry_of CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL`,
		},
	},
	{
		ID: "20261212183500_worker_presence", Phase: migrations.Expand, Up: []string{
			`CREATE TABLE IF NOT EXISTS db3_go_queue_workers (
			id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
			name VARCHAR(255) NOT NULL, hostname VARCHAR(255) NOT NULL, pid INT UNSIGNED NOT NULL,
			queues LONGTEXT NOT NULL, exclude_queues LONGTEXT NOT NULL, concurrency INT UNSIGNED NOT NULL,
			active_jobs LONGTEXT NOT NULL, status VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			processed BIGINT UNSIGNED NOT NULL, failed BIGINT UNSIGNED NOT NULL, last_job_at_ms BIGINT NULL,
			started_at_ms BIGINT NOT NULL, heartbeat_at_ms BIGINT NOT NULL,
			KEY worker_heartbeat (heartbeat_at_ms)
		) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4`,
		},
	},
	{
		ID: "20261212191200_retry_policy", Phase: migrations.Expand, Up: []string{
			`ALTER TABLE db3_go_jobs
			ADD COLUMN IF NOT EXISTS retry_backoff LONGTEXT NULL,
			ADD COLUMN IF NOT EXISTS retry_window_seconds BIGINT UNSIGNED NOT NULL DEFAULT 0,
			ADD COLUMN IF NOT EXISTS retry_until_seconds BIGINT UNSIGNED NULL`,
		},
	},
	{
		ID: "20261213184500_recorded_run", Phase: migrations.Expand, Up: []string{
			`ALTER TABLE db3_go_jobs
		ADD COLUMN IF NOT EXISTS recorded_run_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL`,
		},
	},
	{
		ID: "20261213191500_named_recorded_run", Phase: migrations.Expand, Up: []string{
			`ALTER TABLE db3_go_jobs ADD COLUMN IF NOT EXISTS named_payload_sha256 BINARY(32) NULL`,
		},
	},
	{
		ID: "20261213193500_job_chain", Phase: migrations.Expand, Up: []string{
			`ALTER TABLE db3_go_jobs ADD COLUMN IF NOT EXISTS chained LONGTEXT NULL`,
		},
	},
	{
		ID: "20261214073000_failure_history", Phase: migrations.Expand, Up: []string{
			`ALTER TABLE db3_go_jobs
			ADD COLUMN IF NOT EXISTS failed_at DATETIME(6) NULL,
			ADD INDEX IF NOT EXISTS recent_failures (state, failed_at, id)`,
		},
	},
	{
		ID: "20261214074300_attempt_start", Phase: migrations.Expand, Up: []string{
			`ALTER TABLE db3_go_jobs
			ADD COLUMN IF NOT EXISTS reserved_at DATETIME(6) NULL,
			ADD COLUMN IF NOT EXISTS reserved_token BINARY(16) NULL`,
		},
	},
	{
		ID: "20261215031500_retained_delivery_receipts", Phase: migrations.Expand, Up: []string{
			`CREATE TABLE IF NOT EXISTS db3_go_queue_receipts (
			job_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
			queue_name VARCHAR(80) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			job_name VARCHAR(120) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			version INT UNSIGNED NOT NULL,
			metadata LONGTEXT NOT NULL,
			status ENUM('succeeded','failed') NULL,
			attempts INT NULL,
			last_error TEXT NULL
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		},
	},
},
	migrations.RequireTable("db3_go_jobs", "id queue_name job_name version payload state attempts max_attempts fail_on_expired_final_attempt available_at lease_token lease_until idempotency_key predecessor_id deferred last_error retry_of retry_backoff retry_window_seconds retry_until_seconds recorded_run_id named_payload_sha256 chained failed_at reserved_at reserved_token"),
	migrations.RequireTable("db3_go_queue_workers", "id name hostname pid queues exclude_queues concurrency active_jobs status processed failed last_job_at_ms started_at_ms heartbeat_at_ms"),
	migrations.RequireTable("db3_go_queue_receipts", "job_id queue_name job_name version metadata status attempts last_error"),
)

// Migrations returns the immutable queue schema for application-owned setup.
func Migrations() migrations.Set { return schema }

// Migrate installs the service through the database migration ledger.
func (queue *Queue) Migrate(ctx context.Context) error {
	_, err := migrations.Apply(ctx, queue.pool, migrations.Policy{}, Migrations())
	return err
}
