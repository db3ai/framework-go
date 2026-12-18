package flows

import (
	"context"

	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/queue"
)

// schema records the initial MariaDB tables and the additive upgrades needed by older installs.
var schema = migrations.MustDefine("framework/flows", []migrations.Migration{
	{
		ID: "20261211000000_initial", Phase: migrations.Expand, Up: []string{
			`CREATE TABLE IF NOT EXISTS db3_go_flow_runs (
			id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
			flow_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			revision CHAR(64) CHARACTER SET ascii NOT NULL,
			source MEDIUMBLOB NOT NULL,
			input MEDIUMBLOB NOT NULL,
			status ENUM('queued','running','completed','failed') NOT NULL,
			output MEDIUMBLOB NULL,
			created_at DATETIME(6) NOT NULL,
			completed_at DATETIME(6) NULL,
			INDEX (flow_id, created_at)
		) ENGINE=InnoDB`,
			`CREATE TABLE IF NOT EXISTS db3_go_flow_steps (
			run_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			name VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			position INT UNSIGNED NOT NULL,
			state ENUM('pending','queued','running','completed','skipped','failed') NOT NULL,
			job_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
			attempt INT NOT NULL DEFAULT 0,
			exit_name VARCHAR(255) NULL,
			output MEDIUMBLOB NULL,
			PRIMARY KEY(run_id,name),
			INDEX (job_id,state),
			FOREIGN KEY(run_id) REFERENCES db3_go_flow_runs(id) ON DELETE CASCADE
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
			`ALTER TABLE db3_go_flow_runs
			ADD COLUMN IF NOT EXISTS replay_of CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
			ADD COLUMN IF NOT EXISTS replay_definition VARCHAR(16) NULL,
			ADD COLUMN IF NOT EXISTS parent_run_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
			ADD COLUMN IF NOT EXISTS parent_step VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL,
			ADD COLUMN IF NOT EXISTS wait_depth TINYINT UNSIGNED NOT NULL DEFAULT 0`,
			`ALTER TABLE db3_go_flow_steps
			ADD COLUMN IF NOT EXISTS nested_run_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
			MODIFY COLUMN state ENUM('pending','queued','running','completed','skipped','failed','waiting') NOT NULL`,
			`CREATE TABLE IF NOT EXISTS db3_go_flow_webhook_deliveries (
			delivery_key BINARY(32) NOT NULL PRIMARY KEY,
			payload_hash BINARY(32) NOT NULL,
			run_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL
		) ENGINE=InnoDB`,
			`CREATE TABLE IF NOT EXISTS db3_go_flow_schedules (
			schedule_key BINARY(32) NOT NULL,
			due_at BIGINT NOT NULL,
			job_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
			run_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
			PRIMARY KEY (schedule_key,due_at)
		) ENGINE=InnoDB`,
		},
	},
	{
		ID: "20261215031600_backfill_schedule_receipts", Phase: migrations.Expand, Up: []string{
			`INSERT INTO db3_go_queue_receipts (job_id,queue_name,job_name,version,metadata,status,attempts,last_error)
			SELECT j.id,j.queue_name,j.job_name,j.version,
				JSON_OBJECT('schedule',JSON_UNQUOTE(JSON_EXTRACT(j.payload,'$.schedule')),
					'receiptId',COALESCE(JSON_UNQUOTE(JSON_EXTRACT(j.payload,'$.receiptId')),j.id)),
				IF(j.state IN ('succeeded','failed'),j.state,NULL),
				IF(j.state IN ('succeeded','failed'),j.attempts,NULL),
				IF(j.state IN ('succeeded','failed'),j.last_error,NULL)
			FROM db3_go_flow_schedules s JOIN db3_go_jobs j ON j.id=s.job_id
			WHERE j.job_name='db3.flows.v2.start' AND j.version=1
			ON DUPLICATE KEY UPDATE job_id=db3_go_queue_receipts.job_id`,
		},
	},
	{
		ID: "20261216032000_workflow_run_history", Phase: migrations.Expand, Up: []string{
			`ALTER TABLE db3_go_flow_runs
			ADD COLUMN IF NOT EXISTS started_at DATETIME(6) NULL,
			ADD COLUMN IF NOT EXISTS updated_at DATETIME(6) NULL,
			ADD COLUMN IF NOT EXISTS failure MEDIUMBLOB NULL,
			ADD COLUMN IF NOT EXISTS event_count INT UNSIGNED NOT NULL DEFAULT 0`,
			`ALTER TABLE db3_go_flow_steps
			ADD COLUMN IF NOT EXISTS record_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
			ADD COLUMN IF NOT EXISTS block_name TEXT NULL,
			ADD COLUMN IF NOT EXISTS captured_input MEDIUMBLOB NULL,
			ADD COLUMN IF NOT EXISTS failure MEDIUMBLOB NULL,
			ADD COLUMN IF NOT EXISTS started_at DATETIME(6) NULL,
			ADD COLUMN IF NOT EXISTS completed_at DATETIME(6) NULL,
			ADD COLUMN IF NOT EXISTS updated_at DATETIME(6) NULL`,
			`CREATE TABLE IF NOT EXISTS db3_go_flow_events (
			run_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			sequence_no INT UNSIGNED NOT NULL,
			id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			step_name VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL,
			event_type VARCHAR(32) NOT NULL,
			level VARCHAR(16) NULL,
			message TEXT NOT NULL,
			data MEDIUMBLOB NULL,
			created_at DATETIME(6) NOT NULL,
			PRIMARY KEY (run_id,sequence_no),
			FOREIGN KEY (run_id) REFERENCES db3_go_flow_runs(id) ON DELETE CASCADE
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		},
	},
},
	migrations.RequireTable("db3_go_flow_runs", "id flow_id revision source input status output created_at completed_at replay_of replay_definition parent_run_id parent_step wait_depth started_at updated_at failure event_count"),
	migrations.RequireTable("db3_go_flow_steps", "run_id name position state job_id attempt exit_name output nested_run_id record_id block_name captured_input failure started_at completed_at updated_at"),
	migrations.RequireTable("db3_go_flow_events", "run_id sequence_no id step_name event_type level message data created_at"),
	migrations.RequireTable("db3_go_flow_webhook_deliveries", "delivery_key payload_hash run_id"),
	migrations.RequireTable("db3_go_flow_schedules", "schedule_key due_at job_id run_id"),
)

// Migrations returns the immutable flows schema for application-owned setup.
func Migrations() migrations.Set { return schema }

// Migrate installs the service through the database migration ledger.
func (service *Durable) Migrate(ctx context.Context) error {
	_, err := migrations.Apply(ctx, service.pool, migrations.Policy{}, queue.Migrations(), Migrations())
	return err
}
