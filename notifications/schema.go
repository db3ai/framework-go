package notifications

import "github.com/db3ai/framework-go/db/migrations"

const historyTable = "db3_go_notifications"
const preferenceTable = "db3_go_notification_preferences"

var schema = migrations.MustDefine("framework/notifications", []migrations.Migration{{
	ID: "20261212000100_notification_delivery", Phase: migrations.Expand, Up: []string{
		`CREATE TABLE IF NOT EXISTS db3_go_notification_preferences (
			user_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
			level VARCHAR(16) CHARACTER SET ascii NOT NULL,
			updated_at DATETIME(3) NOT NULL
		) ENGINE=InnoDB`,
		`CREATE TABLE IF NOT EXISTS db3_go_notifications (
			id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
			user_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			type VARCHAR(120) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			occurrence_key VARCHAR(255) COLLATE utf8mb4_bin NULL,
			channel VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			address VARCHAR(320) NOT NULL,
			content JSON NULL,
			status VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			in_app_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
			reference VARCHAR(255) NULL,
			error VARCHAR(1000) NULL,
			sent_at DATETIME(3) NULL,
			created_at DATETIME(3) NOT NULL,
			updated_at DATETIME(3) NOT NULL,
			UNIQUE KEY notification_item_channel (in_app_id,channel),
			INDEX notification_recipient (user_id,type,id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
	},
}}, migrations.RequireTable(preferenceTable, "user_id level updated_at"),
	migrations.RequireTable(historyTable, "id user_id type occurrence_key channel address content status in_app_id reference error sent_at created_at updated_at"))

// Migrations supplies notification history and preference schema for an explicit application migration.
func Migrations() migrations.Set { return schema }
