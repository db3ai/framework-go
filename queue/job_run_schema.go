package queue

import "github.com/db3ai/framework-go/db/migrations"

// jobRunHistorySchema owns retained records independently of queue deliveries.
var jobRunHistorySchema = migrations.MustDefine("framework/job-run-history", []migrations.Migration{
	{
		ID: "20261213182000_initial", Phase: migrations.Expand, Up: []string{
			`CREATE TABLE IF NOT EXISTS job_runs (
	id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
	job_type VARCHAR(200) NOT NULL,
	tenant_id VARCHAR(100) NOT NULL,
	subject_id VARCHAR(100) NULL,
	actor_id VARCHAR(100) NULL,
	parent_run_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
	` + "`" + `trigger` + "`" + ` VARCHAR(40) NOT NULL DEFAULT 'manual',
	status VARCHAR(30) NOT NULL DEFAULT 'waiting',
	input JSON NOT NULL,
	state JSON NOT NULL,
	result JSON NULL,
	error TEXT NULL,
	stage VARCHAR(200) NULL,
	completed INT NOT NULL DEFAULT 0,
	total INT NULL,
	failures INT NOT NULL DEFAULT 0,
	attempt_count INT NOT NULL DEFAULT 0,
	delivery_key VARCHAR(36) NULL,
	lease_token VARCHAR(36) NULL,
	cancel_requested_at TIMESTAMP(3) NULL,
	queued_at TIMESTAMP(3) NULL,
	started_at TIMESTAMP(3) NULL,
	heartbeat_at TIMESTAMP(3) NULL,
	completed_at TIMESTAMP(3) NULL,
	created_at TIMESTAMP(3) NULL,
	updated_at TIMESTAMP(3) NULL,
	KEY job_runs_type (job_type),
	KEY job_runs_status (status, id),
	KEY job_runs_tenant_history (tenant_id, id),
	KEY job_runs_subject_history (subject_id, id),
	KEY job_runs_parent (parent_run_id)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4`,
			`CREATE TABLE IF NOT EXISTS job_run_attempts (
	id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
	run_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
	tenant_id VARCHAR(100) NOT NULL,
	attempt INT NOT NULL,
	delivery_id VARCHAR(100) NOT NULL,
	status VARCHAR(30) NOT NULL,
	error TEXT NULL,
	started_at TIMESTAMP(3) NOT NULL,
	completed_at TIMESTAMP(3) NULL,
	KEY job_run_attempts_run (run_id),
	KEY job_run_attempts_tenant (tenant_id)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4`,
			`CREATE TABLE IF NOT EXISTS job_run_events (
	id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
	run_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
	tenant_id VARCHAR(100) NOT NULL,
	attempt INT NOT NULL DEFAULT 0,
	level VARCHAR(12) NOT NULL DEFAULT 'info',
	message VARCHAR(1024) NOT NULL,
	data JSON NULL,
	created_at TIMESTAMP(3) NULL,
	KEY job_run_events_run (run_id),
	KEY job_run_events_tenant (tenant_id)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4`,
		},
	},
},
	migrations.RequireTable("job_runs", "id job_type tenant_id subject_id actor_id parent_run_id trigger status input state result error stage completed total failures attempt_count delivery_key lease_token cancel_requested_at queued_at started_at heartbeat_at completed_at created_at updated_at"),
	migrations.RequireTable("job_run_attempts", "id run_id tenant_id attempt delivery_id status error started_at completed_at"),
	migrations.RequireTable("job_run_events", "id run_id tenant_id attempt level message data created_at"),
)

// JobRunHistoryMigrations returns the optional retained job-run schema for the application's migration ledger.
func JobRunHistoryMigrations() migrations.Set { return jobRunHistorySchema }
