package scheduler

import "github.com/db3ai/framework-go/db/migrations"

// scheduleSchema makes a schedule and UTC second the cross-worker admission key.
var scheduleSchema = migrations.MustDefine("framework/scheduler", []migrations.Migration{{
	ID: "20261212020000_scheduled_occurrences", Phase: migrations.Expand, Up: []string{
		`CREATE TABLE IF NOT EXISTS db3_go_scheduled_occurrences (
			id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
			schedule_name VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
			scheduled_for BIGINT UNSIGNED NOT NULL,
			job_name VARCHAR(120) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			queue_name VARCHAR(80) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			timing VARCHAR(255) NOT NULL,
			job_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
			UNIQUE KEY (schedule_name,scheduled_for),
			UNIQUE KEY (job_id),
			INDEX recent_occurrences (scheduled_for,id)
		) ENGINE=InnoDB`,
	},
}, {
	ID: "20261212143700_scheduled_job_lookup", Phase: migrations.Expand, Up: []string{
		`ALTER TABLE db3_go_scheduled_occurrences
			ADD INDEX IF NOT EXISTS scheduled_job_lookup (job_name,job_id), ALGORITHM=INPLACE, LOCK=NONE`,
	},
}}, migrations.Table{
	Name:    "db3_go_scheduled_occurrences",
	Columns: []string{"id", "schedule_name", "scheduled_for", "job_name", "queue_name", "timing", "job_id"},
	Indexes: []migrations.SchemaIndex{{Name: "scheduled_job_lookup", Columns: []string{"job_name", "job_id"}}},
})

// Migrations returns the scheduler schema for explicit host migration after the queue schema.
func Migrations() migrations.Set { return scheduleSchema }
