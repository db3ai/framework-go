package inapp

import "github.com/db3ai/framework-go/db/migrations"

// MessageTable names the durable inbox table for same-database delivery claims.
const MessageTable = "db3_go_in_app_messages"

const table = MessageTable

var schema = migrations.MustDefine("framework/in-app", []migrations.Migration{{
	ID: "20261212000000_in_app_messages", Phase: migrations.Expand, Up: []string{`CREATE TABLE IF NOT EXISTS db3_go_in_app_messages (
		id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
		user_id VARCHAR(255) COLLATE utf8mb4_bin NOT NULL,
		scope_type VARCHAR(80) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
		scope_id VARCHAR(255) COLLATE utf8mb4_bin NOT NULL,
		type VARCHAR(120) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
		subject VARCHAR(255) COLLATE utf8mb4_bin NULL,
		message JSON NOT NULL,
		presentation VARCHAR(16) CHARACTER SET ascii NOT NULL,
		deduplication_hash CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL UNIQUE,
		content_hash CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
		created_at DATETIME(3) NOT NULL,
		read_at DATETIME(3) NULL,
		dismissed_at DATETIME(3) NULL,
		archived_at DATETIME(3) NULL,
		INDEX recipient_scope (user_id,scope_type,scope_id,id),
		INDEX recipient_subject (user_id,subject)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`},
}}, migrations.RequireTable(table, "id user_id scope_type scope_id type subject message presentation deduplication_hash content_hash created_at read_at dismissed_at archived_at"))

// Migrations supplies the inbox's explicit additive installer for a host migration plan.
func Migrations() migrations.Set { return schema }
