package billing

import "github.com/db3ai/framework-go/db/migrations"

var creditSchema = migrations.MustDefine("framework/billing-credits", []migrations.Migration{{
	ID: "20261213064700_credit_wallets", Phase: migrations.Expand, Up: []string{
		`CREATE TABLE IF NOT EXISTS db3_credit_wallets (
			id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
			owner_id VARBINARY(1020) NOT NULL,
			wallet VARBINARY(1020) NOT NULL,
			bucket VARCHAR(120) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			UNIQUE KEY (owner_id,wallet,bucket)
		) ENGINE=InnoDB`,
		`CREATE TABLE IF NOT EXISTS db3_credit_grants (
			id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
			wallet_id BIGINT UNSIGNED NOT NULL,
			receipt VARBINARY(1020) NOT NULL UNIQUE,
			credits INT UNSIGNED NOT NULL,
			remaining INT UNSIGNED NOT NULL,
			source_name VARCHAR(255) CHARACTER SET utf8mb4 NOT NULL,
			expires_ms BIGINT NULL,
			INDEX (wallet_id,expires_ms,id),
			FOREIGN KEY (wallet_id) REFERENCES db3_credit_wallets(id)
		) ENGINE=InnoDB`,
		`CREATE TABLE IF NOT EXISTS db3_credit_holds (
			receipt VARBINARY(1020) NOT NULL PRIMARY KEY,
			wallet_id BIGINT UNSIGNED NOT NULL,
			credits INT UNSIGNED NOT NULL,
			until_ms BIGINT NOT NULL,
			INDEX (wallet_id,until_ms),
			FOREIGN KEY (wallet_id) REFERENCES db3_credit_wallets(id)
		) ENGINE=InnoDB`,
		`CREATE TABLE IF NOT EXISTS db3_credit_spends (
			id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
			wallet_id BIGINT UNSIGNED NOT NULL,
			receipt VARBINARY(1020) NOT NULL UNIQUE,
			credits INT UNSIGNED NOT NULL,
			owed INT UNSIGNED NOT NULL,
			source_name VARCHAR(255) CHARACTER SET utf8mb4 NOT NULL,
			allocations JSON NOT NULL,
			created_ms BIGINT NOT NULL,
			refunded_ms BIGINT NULL,
			INDEX (wallet_id,created_ms,id),
			FOREIGN KEY (wallet_id) REFERENCES db3_credit_wallets(id)
		) ENGINE=InnoDB`,
	},
}, {
	ID: "20261213070500_credit_allowances", Phase: migrations.Expand, Up: []string{
		`CREATE TABLE IF NOT EXISTS db3_credit_allowances (
			wallet_id BIGINT UNSIGNED NOT NULL PRIMARY KEY,
			credits INT UNSIGNED NOT NULL,
			anchor_ms BIGINT NULL,
			started_ms BIGINT NOT NULL,
			paused_ms BIGINT NULL,
			prorated BOOLEAN NOT NULL,
			resumed BOOLEAN NOT NULL DEFAULT FALSE,
			FOREIGN KEY (wallet_id) REFERENCES db3_credit_wallets(id)
		) ENGINE=InnoDB`,
		`CREATE TABLE IF NOT EXISTS db3_credit_allowance_periods (
			wallet_id BIGINT UNSIGNED NOT NULL,
			period_start_ms BIGINT NOT NULL,
			grant_id BIGINT UNSIGNED NOT NULL UNIQUE,
			PRIMARY KEY (wallet_id,period_start_ms),
			FOREIGN KEY (wallet_id) REFERENCES db3_credit_wallets(id),
			FOREIGN KEY (grant_id) REFERENCES db3_credit_grants(id)
		) ENGINE=InnoDB`,
	},
}, {
	ID: "20261213124500_credit_top_up_selection", Phase: migrations.Expand, Up: []string{
		`ALTER TABLE db3_credit_wallets ADD COLUMN IF NOT EXISTS auto_top_up_pack VARBINARY(1020) NULL`,
	},
}}, migrations.RequireTable("db3_credit_wallets", "id owner_id wallet bucket auto_top_up_pack"),
	migrations.RequireTable("db3_credit_grants", "id wallet_id receipt credits remaining source_name expires_ms"),
	migrations.RequireTable("db3_credit_holds", "receipt wallet_id credits until_ms"),
	migrations.RequireTable("db3_credit_spends", "id wallet_id receipt credits owed source_name allocations created_ms refunded_ms"),
	migrations.RequireTable("db3_credit_allowances", "wallet_id credits anchor_ms started_ms paused_ms prorated resumed"),
	migrations.RequireTable("db3_credit_allowance_periods", "wallet_id period_start_ms grant_id"))

// CreditMigrations returns the prepaid credit wallet schema for application-owned deployment.
func CreditMigrations() migrations.Set { return creditSchema }
