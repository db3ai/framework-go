package ai

import (
	"context"

	"github.com/db3ai/framework-go/db/migrations"
)

// schema records the initial MariaDB tables and the additive upgrades needed by older installs.
var schema = migrations.MustDefine("framework/ai", []migrations.Migration{
	{
		ID: "20261211000000_initial", Phase: migrations.Expand, Up: []string{
			`CREATE TABLE IF NOT EXISTS db3_go_ai_conversations (
			id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
			user_id VARBINARY(255) NOT NULL,
			scope_id VARBINARY(255) NOT NULL,
			agent VARBINARY(255) NOT NULL,
			active_request CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
			lease_until DATETIME(6) NULL,
			last_sequence BIGINT UNSIGNED NOT NULL DEFAULT 0,
			created_at DATETIME(6) NOT NULL,
			updated_at DATETIME(6) NOT NULL
		) ENGINE=InnoDB`,
			`CREATE TABLE IF NOT EXISTS db3_go_ai_requests (
			id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
			conversation_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			status VARCHAR(12) CHARACTER SET ascii NOT NULL,
			input_sequence BIGINT UNSIGNED NULL,
			created_at DATETIME(6) NOT NULL,
			finished_at DATETIME(6) NULL,
			INDEX (conversation_id,created_at,id),
			FOREIGN KEY (conversation_id) REFERENCES db3_go_ai_conversations(id) ON DELETE CASCADE
		) ENGINE=InnoDB`,
			`ALTER TABLE db3_go_ai_requests ADD COLUMN IF NOT EXISTS input_sequence BIGINT UNSIGNED NULL`,
			`CREATE TABLE IF NOT EXISTS db3_go_ai_provider_attempts (
			id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
			request_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			model VARBINARY(255) NOT NULL,
			status VARCHAR(10) CHARACTER SET ascii NOT NULL,
			input_tokens BIGINT UNSIGNED NULL,
			output_tokens BIGINT UNSIGNED NULL,
			total_tokens BIGINT UNSIGNED NULL,
			cached_tokens BIGINT UNSIGNED NULL,
			reasoning_tokens BIGINT UNSIGNED NULL,
			cache_write_tokens BIGINT UNSIGNED NULL,
			cost_usd DECIMAL(20,8) NULL,
			started_at DATETIME(6) NOT NULL,
			finished_at DATETIME(6) NULL,
			INDEX (request_id),
			FOREIGN KEY (request_id) REFERENCES db3_go_ai_requests(id) ON DELETE CASCADE
		) ENGINE=InnoDB`,
			`CREATE TABLE IF NOT EXISTS db3_go_ai_messages (
			conversation_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			sequence_number BIGINT UNSIGNED NOT NULL,
			request_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			item MEDIUMBLOB NOT NULL,
			PRIMARY KEY (conversation_id,sequence_number),
			FOREIGN KEY (conversation_id) REFERENCES db3_go_ai_conversations(id) ON DELETE CASCADE
		) ENGINE=InnoDB`,
			`CREATE INDEX IF NOT EXISTS ai_message_request ON db3_go_ai_messages(request_id,sequence_number)`,
			`CREATE TABLE IF NOT EXISTS db3_go_ai_queued_runs (
			request_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
			conversation_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			input_sequence BIGINT UNSIGNED NOT NULL,
			queue_name VARCHAR(80) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			job_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			result_text LONGTEXT CHARACTER SET utf8mb4 NULL,
			finalized_result MEDIUMBLOB NULL,
			UNIQUE KEY (queue_name,job_id),
			INDEX (conversation_id,input_sequence),
			FOREIGN KEY (request_id) REFERENCES db3_go_ai_requests(id) ON DELETE CASCADE
		) ENGINE=InnoDB`,
			`ALTER TABLE db3_go_ai_queued_runs ADD COLUMN IF NOT EXISTS finalized_result MEDIUMBLOB NULL`,
			`CREATE TABLE IF NOT EXISTS db3_go_ai_submissions (
			admission_key BINARY(32) NOT NULL PRIMARY KEY,
			fingerprint BINARY(32) NOT NULL,
			request_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
			FOREIGN KEY (request_id) REFERENCES db3_go_ai_requests(id) ON DELETE CASCADE
		) ENGINE=InnoDB`,
			`CREATE TABLE IF NOT EXISTS db3_go_ai_steering (
			id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
			request_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			submission_key VARBINARY(128) NOT NULL,
			message MEDIUMTEXT CHARACTER SET utf8mb4 NOT NULL,
			queue_name VARCHAR(80) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			max_attempts INT NOT NULL,
			message_sequence BIGINT UNSIGNED NULL,
			followup_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
			UNIQUE KEY (request_id,submission_key),
			INDEX (request_id,id),
			FOREIGN KEY (request_id) REFERENCES db3_go_ai_requests(id) ON DELETE CASCADE
		) ENGINE=InnoDB`,
		},
	},
	{
		ID: "20261212023900_provider_console_prompt", Phase: migrations.Expand, Up: []string{
			`ALTER TABLE db3_go_ai_provider_attempts ADD COLUMN IF NOT EXISTS instructions MEDIUMTEXT CHARACTER SET utf8mb4 NULL`,
			`ALTER TABLE db3_go_ai_provider_attempts ADD COLUMN IF NOT EXISTS tool_names MEDIUMBLOB NULL`,
		},
	},
	{
		ID: "20261212072100_steering_files", Phase: migrations.Expand, Up: []string{
			`ALTER TABLE db3_go_ai_steering ADD COLUMN IF NOT EXISTS files MEDIUMBLOB NULL`,
		},
	},
	{
		ID: "20261212085000_model_context", Phase: migrations.Expand, Up: []string{
			`CREATE TABLE IF NOT EXISTS db3_go_ai_model_context (
				conversation_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
				through_turn BIGINT UNSIGNED NOT NULL,
				input MEDIUMBLOB NOT NULL,
				FOREIGN KEY (conversation_id) REFERENCES db3_go_ai_conversations(id) ON DELETE CASCADE
			) ENGINE=InnoDB`,
		},
	},
	{
		ID: "20261212093500_context_measurement", Phase: migrations.Expand, Up: []string{
			`ALTER TABLE db3_go_ai_conversations ADD COLUMN IF NOT EXISTS context_state BLOB NULL`,
		},
	},
	{
		ID: "20261212095000_run_failure_code", Phase: migrations.Expand, Up: []string{
			`ALTER TABLE db3_go_ai_requests ADD COLUMN IF NOT EXISTS error_code VARCHAR(64) CHARACTER SET ascii NULL`,
		},
	},
	{
		ID: "20261212102000_conversation_snapshot", Phase: migrations.Expand, Up: []string{
			`ALTER TABLE db3_go_ai_requests ADD COLUMN IF NOT EXISTS run_attempt INT UNSIGNED NOT NULL DEFAULT 0,
				ADD COLUMN IF NOT EXISTS started_at DATETIME(6) NULL`,
		},
	},
	{
		ID: "20261212104300_owned_conversation_list", Phase: migrations.Expand, Up: []string{
			`CREATE INDEX IF NOT EXISTS ai_owned_conversation_list
				ON db3_go_ai_conversations(user_id,scope_id,agent,updated_at,id)`,
		},
	},
	{
		ID: "20261212193000_provider_capacity", Phase: migrations.Expand,
		Up: []string{providerWindowSchema, providerLeaseSchema},
	},
	{
		ID: "20261212195000_direct_generation", Phase: migrations.Expand, Up: []string{
			`ALTER TABLE db3_go_ai_requests
				MODIFY COLUMN conversation_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
				ADD COLUMN IF NOT EXISTS direct_operation VARCHAR(32) CHARACTER SET ascii NULL,
				ADD COLUMN IF NOT EXISTS direct_user VARBINARY(255) NULL,
				ADD COLUMN IF NOT EXISTS direct_scope VARBINARY(255) NULL,
				ADD COLUMN IF NOT EXISTS direct_input MEDIUMBLOB NULL,
				ADD COLUMN IF NOT EXISTS direct_output MEDIUMBLOB NULL,
				ADD COLUMN IF NOT EXISTS direct_usage BLOB NULL`,
		},
	},
	{
		ID: "20261212203100_direct_text", Phase: migrations.Expand, Up: []string{
			`ALTER TABLE db3_go_ai_conversations ADD COLUMN IF NOT EXISTS title VARCHAR(255) CHARACTER SET utf8mb4 NULL,
				ADD COLUMN IF NOT EXISTS metadata MEDIUMBLOB NULL`,
			`ALTER TABLE db3_go_ai_requests ADD COLUMN IF NOT EXISTS parent_request_id CHAR(26)
				CHARACTER SET ascii COLLATE ascii_bin NULL`,
		},
	},
	{
		ID: "20261212211500_provider_attempt_identity", Phase: migrations.Expand, Up: []string{
			`ALTER TABLE db3_go_ai_provider_attempts ADD COLUMN IF NOT EXISTS provider VARCHAR(32) CHARACTER SET ascii NULL,
				ADD COLUMN IF NOT EXISTS error_code VARCHAR(64) CHARACTER SET ascii NULL,
				ADD COLUMN IF NOT EXISTS http_status SMALLINT UNSIGNED NULL`,
		},
	},
	{
		ID: "20261212223300_provider_known_cost", Phase: migrations.Expand, Up: []string{
			`ALTER TABLE db3_go_ai_provider_attempts ADD COLUMN IF NOT EXISTS known_cost_usd DECIMAL(20,8) NULL`,
		},
	},
	{
		ID: "20261213040000_provider_rate_limit_snapshot", Phase: migrations.Expand, Up: []string{
			`ALTER TABLE db3_go_ai_requests ADD COLUMN IF NOT EXISTS rate_limit_snapshot MEDIUMTEXT NULL`,
			`ALTER TABLE db3_go_ai_provider_attempts ADD COLUMN IF NOT EXISTS rate_limit_snapshot MEDIUMTEXT NULL`,
		},
	},
	{
		ID: "20261213051000_past_conversations", Phase: migrations.Expand, Up: []string{
			`ALTER TABLE db3_go_ai_conversations ADD COLUMN IF NOT EXISTS summary TEXT CHARACTER SET utf8mb4 NULL,
				ADD COLUMN IF NOT EXISTS icon VARCHAR(16) CHARACTER SET utf8mb4 NULL`,
		},
	},
	{
		ID: "20261213074400_queued_credit_recovery", Phase: migrations.Expand, Up: []string{
			`ALTER TABLE db3_go_ai_queued_runs ADD COLUMN IF NOT EXISTS credit_pending BOOLEAN NOT NULL DEFAULT FALSE`,
		},
	},
	{
		ID: "20261213081500_provider_lineage", Phase: migrations.Expand, Up: []string{
			`CREATE INDEX IF NOT EXISTS ai_request_parent ON db3_go_ai_requests(parent_request_id)`,
		},
	},
	{
		ID: "20261213152300_queued_agent_state", Phase: migrations.Expand, Up: []string{
			`ALTER TABLE db3_go_ai_queued_runs ADD COLUMN IF NOT EXISTS constructor_state LONGBLOB NULL`,
			`ALTER TABLE db3_go_ai_steering ADD COLUMN IF NOT EXISTS constructor_state LONGBLOB NULL`,
		},
	},
	{
		ID: "20261214010000_conversation_attention", Phase: migrations.Expand, Up: []string{
			`ALTER TABLE db3_go_ai_conversations ADD COLUMN IF NOT EXISTS attention LONGTEXT CHARACTER SET utf8mb4 NULL`,
			`ALTER TABLE db3_go_ai_requests ADD COLUMN IF NOT EXISTS attention_notice LONGTEXT CHARACTER SET utf8mb4 NULL`,
		},
	},
	{
		ID: "20261216121000_agent_output_metadata", Phase: migrations.Expand, Up: []string{
			`ALTER TABLE db3_go_ai_requests ADD COLUMN IF NOT EXISTS output_metadata JSON NULL`,
		},
	},
},
	migrations.RequireTable("db3_go_ai_conversations", "id user_id scope_id agent active_request lease_until last_sequence created_at updated_at context_state title metadata summary icon attention"),
	migrations.RequireTable("db3_go_ai_requests", "id conversation_id status input_sequence created_at finished_at error_code run_attempt started_at direct_operation direct_user direct_scope direct_input direct_output direct_usage parent_request_id rate_limit_snapshot attention_notice output_metadata"),
	migrations.RequireTable("db3_go_ai_provider_attempts", "id request_id model status input_tokens output_tokens total_tokens cached_tokens reasoning_tokens cache_write_tokens cost_usd known_cost_usd started_at finished_at instructions tool_names provider error_code http_status rate_limit_snapshot"),
	migrations.RequireTable("db3_go_ai_messages", "conversation_id sequence_number request_id item"),
	migrations.RequireTable("db3_go_ai_queued_runs", "request_id conversation_id input_sequence queue_name job_id result_text finalized_result credit_pending constructor_state"),
	migrations.RequireTable("db3_go_ai_submissions", "admission_key fingerprint request_id"),
	migrations.RequireTable("db3_go_ai_steering", "id request_id submission_key message files queue_name max_attempts message_sequence followup_id constructor_state"),
	migrations.RequireTable("db3_go_ai_model_context", "conversation_id through_turn input"),
	migrations.RequireTable("db3_ai_provider_windows", "bucket_key capacity"),
	migrations.RequireTable("db3_ai_provider_leases", "id bucket_key estimated_tokens expires_at_ms"),
)

// Migrations returns the immutable ai schema for application-owned setup.
func Migrations() migrations.Set { return schema }

// Migrate installs the service through the database migration ledger.
func (store *ConversationStore) Migrate(ctx context.Context) error {
	_, err := migrations.Apply(ctx, store.pool, migrations.Policy{}, Migrations())
	return err
}
