package billing

import "github.com/db3ai/framework-go/db/migrations"

var schema = migrations.MustDefine("framework/billing-usage", []migrations.Migration{{
	ID: "20261213063000_metered_usage", Phase: migrations.Expand, Up: []string{
		`CREATE TABLE IF NOT EXISTS db3_billing_meter_owners (
			id VARBINARY(1020) NOT NULL PRIMARY KEY
		) ENGINE=InnoDB`,
		`CREATE TABLE IF NOT EXISTS db3_billing_meter_spans (
			id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
			owner_id VARBINARY(1020) NOT NULL,
			resource_id VARBINARY(1020) NOT NULL,
			price VARCHAR(120) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			started_ms BIGINT NOT NULL,
			ended_ms BIGINT NULL,
			INDEX (owner_id,resource_id,ended_ms),
			INDEX (owner_id,started_ms)
		) ENGINE=InnoDB`,
		`CREATE TABLE IF NOT EXISTS db3_billing_meter_uses (
			receipt_key VARBINARY(1020) NOT NULL PRIMARY KEY,
			owner_id VARBINARY(1020) NOT NULL,
			price VARCHAR(120) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			quantity INT UNSIGNED NOT NULL,
			recorded_ms BIGINT NOT NULL,
			INDEX (owner_id,recorded_ms)
		) ENGINE=InnoDB`,
	},
}}, migrations.RequireTable("db3_billing_meter_owners", "id"),
	migrations.RequireTable("db3_billing_meter_spans", "id owner_id resource_id price started_ms ended_ms"),
	migrations.RequireTable("db3_billing_meter_uses", "receipt_key owner_id price quantity recorded_ms"))

// Migrations returns the reviewed metered usage schema for application-owned deployment.
func Migrations() migrations.Set { return schema }
