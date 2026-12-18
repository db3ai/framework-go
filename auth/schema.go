package auth

import (
	"context"
	"strings"

	"github.com/db3ai/framework-go/db/migrations"
)

// migrationAssets records the initial MariaDB tables and additive upgrades for existing installations.
var migrationAssets = []migrations.Migration{
	{
		ID: "20261211000000_initial", Phase: migrations.Expand, Up: []string{
			`CREATE TABLE IF NOT EXISTS db3_go_users (
			id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
			name VARCHAR(120) CHARACTER SET utf8mb4 NOT NULL,
			email VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL UNIQUE,
			password_hash VARCHAR(4096) CHARACTER SET ascii NOT NULL
		) ENGINE=InnoDB`,
			`CREATE TABLE IF NOT EXISTS db3_go_sessions (
			token_digest BINARY(32) NOT NULL PRIMARY KEY,
			user_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			expires_at DATETIME(6) NOT NULL,
			issued_at DATETIME(6) NULL,
			INDEX (expires_at),
			FOREIGN KEY (user_id) REFERENCES db3_go_users(id) ON DELETE CASCADE
		) ENGINE=InnoDB`,
			`ALTER TABLE db3_go_sessions ADD COLUMN IF NOT EXISTS issued_at DATETIME(6) NULL`,
			providerSchema,
			factorSchema,
			`CREATE TABLE IF NOT EXISTS db3_go_password_reset_tokens (
			token_digest BINARY(32) NOT NULL PRIMARY KEY,
			user_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			email VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
			expires_at DATETIME(6) NOT NULL,
			used_at DATETIME(6) NULL,
			INDEX (user_id, used_at),
			INDEX (expires_at),
			FOREIGN KEY (user_id) REFERENCES db3_go_users(id) ON DELETE CASCADE
		) ENGINE=InnoDB`,
		},
	},
	{
		ID: "20261212055500_provider_metadata", Phase: migrations.Expand, Up: []string{
			`ALTER TABLE db3_go_users
				ADD COLUMN IF NOT EXISTS email_verified_at DATETIME(3) NULL,
				ADD COLUMN IF NOT EXISTS avatar_url VARCHAR(2048) CHARACTER SET utf8mb4 NULL`,
			`ALTER TABLE db3_go_auth_providers
				ADD COLUMN IF NOT EXISTS name VARCHAR(255) CHARACTER SET utf8mb4 NULL,
				ADD COLUMN IF NOT EXISTS email_verified_at DATETIME(3) NULL,
				ADD COLUMN IF NOT EXISTS profile_json JSON NULL`,
		},
	},
	{
		ID: "20261213022500_session_inventory", Phase: migrations.Expand, Up: []string{
			`ALTER TABLE db3_go_sessions
				ADD COLUMN IF NOT EXISTS session_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
				ADD COLUMN IF NOT EXISTS name VARCHAR(120) CHARACTER SET utf8mb4 NULL,
				ADD COLUMN IF NOT EXISTS ip_address VARCHAR(45) CHARACTER SET ascii NULL,
				ADD COLUMN IF NOT EXISTS user_agent TEXT CHARACTER SET utf8mb4 NULL,
				ADD COLUMN IF NOT EXISTS browser VARCHAR(64) CHARACTER SET utf8mb4 NULL,
				ADD COLUMN IF NOT EXISTS operating_system VARCHAR(64) CHARACTER SET utf8mb4 NULL,
				ADD COLUMN IF NOT EXISTS device VARCHAR(120) CHARACTER SET utf8mb4 NULL,
				ADD COLUMN IF NOT EXISTS location VARCHAR(160) CHARACTER SET utf8mb4 NULL,
				ADD COLUMN IF NOT EXISTS last_used_at DATETIME(6) NULL,
				ADD COLUMN IF NOT EXISTS revoked_at DATETIME(6) NULL,
				ADD UNIQUE INDEX IF NOT EXISTS db3_go_session_id (session_id)`,
		},
	},
	{
		ID: "20261213055000_password_suspension", Phase: migrations.Expand, Up: []string{
			`CREATE TABLE IF NOT EXISTS db3_go_password_login_attempts (
				identity_hash BINARY(32) NOT NULL PRIMARY KEY,
				id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
				identity VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
				failed_attempts INT UNSIGNED NOT NULL DEFAULT 0,
				suspended_at DATETIME(3) NULL,
				suspension_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
				created_at DATETIME(3) NOT NULL,
				updated_at DATETIME(3) NOT NULL,
				UNIQUE KEY db3_go_password_attempt_id (id)
			) ENGINE=InnoDB`,
		},
	},
	{
		ID: "20261213060500_identity_record_creation", Phase: migrations.Expand, Up: []string{
			`ALTER TABLE db3_go_users ALTER COLUMN password_hash SET DEFAULT ''`,
		},
	},
}

// schema resolves the default role through the same ordered migration plan as app-owned Auth.
var schema = func() migrations.Set {
	set, err := persistenceMigrations(DefaultIdentityTable, defaultPersistenceTables)
	if err != nil {
		panic(err)
	}
	return set
}()

// authTables describes the schema the configured authentication service requires.
func authTables(identityTable string, tables PersistenceTables) []migrations.Table {
	// A custom relation needs the same account cleanup invariant as the default schema.
	accountChild := func(name, fallback, columns string) migrations.Table {
		table := migrations.RequireTable(name, columns)
		if identityTable != DefaultIdentityTable || name != fallback {
			table.ForeignKeys = []migrations.ForeignKey{{
				Column: "user_id", TargetTable: identityTable, TargetColumn: "id",
				OnDelete: "CASCADE", LegacyUnnamed: true,
			}}
		}
		return table
	}
	providerColumns := "id user_id provider subject email label avatar_url name email_verified_at profile_json"
	if tables.Providers != defaultPersistenceTables.Providers {
		providerColumns += " password_hash created_at updated_at last_login_at"
	}
	return []migrations.Table{
		migrations.RequireTable(identityTable, "id name email password_hash email_verified_at avatar_url"),
		accountChild(tables.Sessions, defaultPersistenceTables.Sessions, "token_digest user_id expires_at issued_at session_id name ip_address user_agent browser operating_system device location last_used_at revoked_at"),
		accountChild(tables.Providers, defaultPersistenceTables.Providers, providerColumns),
		accountChild(tables.SecondFactors, defaultPersistenceTables.SecondFactors, "user_id secret recovery_codes last_step confirmed factor_id confirmed_at created_at"),
		accountChild(tables.PasswordResets, defaultPersistenceTables.PasswordResets, "token_digest user_id email expires_at used_at created_at"),
		accountChild(tables.Passkeys, defaultPersistenceTables.Passkeys, "id user_id credential_id user_handle credential name last_challenge_at last_used_at removed_at created_at"),
		migrations.RequireTable("db3_go_password_login_attempts", "identity_hash id identity failed_attempts suspended_at suspension_id created_at updated_at"),
	}
}

// persistenceMigrations binds the validated names to the ledger and to the account foreign keys.
func persistenceMigrations(identity string, tables PersistenceTables) (migrations.Set, error) {
	bindings := []struct{ original, configured string }{
		{DefaultIdentityTable, identity},
		{defaultPersistenceTables.Providers, tables.Providers},
		{defaultPersistenceTables.Sessions, tables.Sessions},
		{defaultPersistenceTables.PasswordResets, tables.PasswordResets},
		{defaultPersistenceTables.SecondFactors, tables.SecondFactors},
	}
	var replacements []string
	for _, table := range bindings {
		if table.original == table.configured {
			continue
		}
		relation := authRelation(table.configured)
		replacements = append(replacements,
			"TABLE IF NOT EXISTS "+table.original+" (", "TABLE IF NOT EXISTS "+relation+" (",
			"ALTER TABLE "+table.original+" ", "ALTER TABLE "+relation+" ",
			"ALTER TABLE "+table.original+"\n", "ALTER TABLE "+relation+"\n",
			"REFERENCES "+table.original+"(", "REFERENCES "+relation+"(",
		)
	}
	bind := strings.NewReplacer(replacements...)
	steps := make([]migrations.Migration, 0, len(migrationAssets)+1)
	for _, asset := range migrationAssets {
		asset.Up = bindStatements(asset.Up, bind)
		asset.Down = bindStatements(asset.Down, bind)
		steps = append(steps, asset)
	}
	if tables.Providers != defaultPersistenceTables.Providers {
		steps = append(steps,
			migrations.Migration{
				ID: "20261215100000_provider_password_storage", Phase: migrations.Expand, Up: []string{
					"ALTER TABLE " + authRelation(tables.Providers) + " ADD COLUMN IF NOT EXISTS password_hash VARCHAR(4096) CHARACTER SET ascii NULL",
				},
			},
			migrations.Migration{
				ID: "20261215113000_provider_record_lifecycle", Phase: migrations.Expand, Up: []string{
					"ALTER TABLE " + authRelation(tables.Providers) + ` ADD COLUMN IF NOT EXISTS created_at DATETIME(3) NULL,
						ADD COLUMN IF NOT EXISTS updated_at DATETIME(3) NULL, ADD COLUMN IF NOT EXISTS last_login_at DATETIME(3) NULL`,
				},
			},
		)
	}
	steps = append(steps, migrations.Migration{
		ID: "20261215124000_password_reset_record_creation", Phase: migrations.Expand, Up: []string{
			"ALTER TABLE " + authRelation(tables.PasswordResets) + " ADD COLUMN IF NOT EXISTS created_at DATETIME(6) NULL",
		},
	}, migrations.Migration{
		ID: "20261215124400_auth_factor_record_metadata", Phase: migrations.Expand, Up: []string{
			"ALTER TABLE " + authRelation(tables.SecondFactors) + ` ADD COLUMN IF NOT EXISTS factor_id CHAR(26) COLLATE ascii_bin NULL,
				ADD COLUMN IF NOT EXISTS confirmed_at DATETIME(3) NULL, ADD COLUMN IF NOT EXISTS created_at DATETIME(3) NULL`,
		},
	}, migrations.Migration{
		ID: "20261216070100_auth_passkeys", Phase: migrations.Expand, Up: []string{
			"CREATE TABLE IF NOT EXISTS " + authRelation(tables.Passkeys) + ` (
				id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
				user_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
				credential_id VARBINARY(1024) NOT NULL UNIQUE,
				user_handle VARBINARY(64) NOT NULL,
				credential JSON NOT NULL,
				name VARCHAR(120) CHARACTER SET utf8mb4 NOT NULL,
				last_challenge_at BIGINT UNSIGNED NULL,
				last_used_at DATETIME(3) NULL,
				removed_at DATETIME(3) NULL,
				created_at DATETIME(3) NOT NULL DEFAULT UTC_TIMESTAMP(3),
				INDEX (user_id, removed_at),
				FOREIGN KEY (user_id) REFERENCES ` + authRelation(identity) + `(id) ON DELETE CASCADE
			) ENGINE=InnoDB`,
		},
	})
	return migrations.Define("framework/auth", steps, authTables(identity, tables)...)
}

// bindStatements copies authored statements while binding their account-table identifier.
func bindStatements(statements []string, bind *strings.Replacer) []string {
	if len(statements) == 0 {
		return nil
	}
	result := make([]string, len(statements))
	for index, statement := range statements {
		result[index] = bind.Replace(statement)
	}
	return result
}

// Migrations returns the immutable default Auth schema for application-owned setup.
func Migrations() migrations.Set { return schema }

// Migrations returns the Auth schema bound to the service's configured tables.
func (service *Service) Migrations() migrations.Set {
	return service.persistence.schema
}

// Migrate installs the service through the database migration ledger.
func (service *Service) Migrate(ctx context.Context) error {
	_, err := migrations.Apply(ctx, service.pool, migrations.Policy{}, service.Migrations())
	return err
}
