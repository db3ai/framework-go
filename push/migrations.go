package push

import "github.com/db3ai/framework-go/db/migrations"

var schema = migrations.MustDefine("framework/push", []migrations.Migration{{
	ID: "20261212121000_push_subscriptions", Phase: migrations.Expand, Up: []string{
		`CREATE TABLE IF NOT EXISTS push_subscriptions (
			id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
			user_id VARCHAR(255) COLLATE utf8mb4_bin NOT NULL,
			endpoint TEXT NOT NULL,
			endpoint_hash CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL UNIQUE,
			p256dh VARCHAR(128) COLLATE utf8mb4_bin NOT NULL,
			auth VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
			label VARCHAR(120) NULL,
			created_at DATETIME(3) NOT NULL,
			last_used_at DATETIME(3) NULL,
			INDEX push_recipient (user_id, created_at)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
	},
}}, migrations.RequireTable("push_subscriptions", "id user_id endpoint endpoint_hash p256dh auth label created_at last_used_at"))

// Migrations supplies the additive browser-subscription schema for app-owned migration commands.
func Migrations() migrations.Set { return schema }
