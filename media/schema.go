package media

import (
	"context"
	"database/sql"

	"github.com/db3ai/framework-go/db/migrations"
)

// mediaMigrations records the immutable history of the media service's tables.
var mediaMigrations = []migrations.Migration{
	{
		ID: "20261211000000_initial", Phase: migrations.Expand, Up: []string{
			`CREATE TABLE IF NOT EXISTS db3_go_media_libraries (
			id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
			scope_type VARCHAR(191) NOT NULL,
			scope_id VARCHAR(191) NOT NULL,
			library_key VARCHAR(64) NOT NULL,
			UNIQUE KEY (scope_type,scope_id,library_key)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`,
			`CREATE TABLE IF NOT EXISTS db3_go_media_files (
			id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
			library_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			name VARCHAR(255) NOT NULL,
			mime_type VARCHAR(191) NOT NULL,
			size BIGINT NOT NULL DEFAULT 0,
			status VARCHAR(16) NOT NULL,
			disk_name VARCHAR(120) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'local',
			KEY (library_id,status,id),
			FOREIGN KEY (library_id) REFERENCES db3_go_media_libraries(id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`,
			`ALTER TABLE db3_go_media_files ADD COLUMN IF NOT EXISTS
			disk_name VARCHAR(120) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'local'`,
		},
	},
	{
		ID: "20261212074500_provider_files", Phase: migrations.Expand, Up: []string{
			`CREATE TABLE IF NOT EXISTS db3_go_media_provider_files (
				file_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
				account CHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
				provider_file_id VARCHAR(255) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
				PRIMARY KEY (file_id,account),
				FOREIGN KEY (file_id) REFERENCES db3_go_media_files(id) ON DELETE CASCADE
			) ENGINE=InnoDB`,
		},
	},
	{
		ID: "20261213004000_item_versions", Phase: migrations.Expand, Up: []string{
			`CREATE TABLE IF NOT EXISTS db3_go_media_versioned_items (
				id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
				library_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
				path VARBINARY(1200) NULL,
				head CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
				changed_at BIGINT NOT NULL,
				UNIQUE KEY (library_id,path),
				FOREIGN KEY (library_id) REFERENCES db3_go_media_libraries(id)
			) ENGINE=InnoDB`,
			`CREATE TABLE IF NOT EXISTS db3_go_media_item_versions (
				item_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
				file_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
				PRIMARY KEY (item_id,file_id),
				UNIQUE KEY (file_id),
				FOREIGN KEY (item_id) REFERENCES db3_go_media_versioned_items(id) ON DELETE CASCADE,
				FOREIGN KEY (file_id) REFERENCES db3_go_media_files(id) ON DELETE CASCADE
			) ENGINE=InnoDB`,
		},
	},
	{
		ID: "20261213005600_version_origin", Phase: migrations.Expand, Up: []string{
			`ALTER TABLE db3_go_media_item_versions
				ADD COLUMN IF NOT EXISTS writer_conversation CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
				ADD COLUMN IF NOT EXISTS writer_run CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL`,
		},
	},
	{
		ID: "20261213012000_version_receipts", Phase: migrations.Expand, Up: []string{
			`ALTER TABLE db3_go_media_item_versions
				ADD COLUMN IF NOT EXISTS writer_call BINARY(32) NULL,
				ADD COLUMN IF NOT EXISTS writer_created BOOLEAN NOT NULL DEFAULT FALSE,
				ADD UNIQUE INDEX IF NOT EXISTS db3_go_media_version_writer (writer_call)`,
		},
	},
	{
		ID: "20261214181000_browser_items", Phase: migrations.Expand, Up: []string{
			`CREATE TABLE IF NOT EXISTS db3_go_media_items (
				id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
				library_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
				root_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
				parent_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
				file_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
				kind VARCHAR(16) NOT NULL,
				name VARCHAR(255) NOT NULL,
				path VARCHAR(2048) NOT NULL,
				meta_json LONGTEXT NULL,
				UNIQUE KEY library_path (library_id,path),
				KEY library_parent (library_id,parent_id),
				FOREIGN KEY (library_id) REFERENCES db3_go_media_libraries(id) ON DELETE CASCADE,
				FOREIGN KEY (file_id) REFERENCES db3_go_media_files(id) ON DELETE CASCADE
			) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		},
	},
	{
		ID: "20261214183000_shared_version_paths", Phase: migrations.Expand, Up: []string{
			`ALTER TABLE db3_go_media_items ADD COLUMN IF NOT EXISTS changed_at BIGINT NOT NULL DEFAULT 0`,
			`ALTER TABLE db3_go_media_versioned_items ADD INDEX IF NOT EXISTS library_scope(library_id)`,
			`ALTER TABLE db3_go_media_versioned_items MODIFY path VARBINARY(8192) NULL`,
			`ALTER TABLE db3_go_media_item_versions ADD COLUMN IF NOT EXISTS writer_path VARBINARY(8192) NULL`,
		},
	},
	{
		ID: "20261214190000_revision_attributes", Phase: migrations.Expand, Up: []string{
			`ALTER TABLE db3_go_media_item_versions
				ADD COLUMN IF NOT EXISTS source_label VARCHAR(120) NULL,
				ADD COLUMN IF NOT EXISTS meta_json LONGTEXT NULL`,
		},
	},
	{
		ID: "20261214200000_file_visibility", Phase: migrations.Expand, Up: []string{
			`ALTER TABLE db3_go_media_files ADD COLUMN IF NOT EXISTS visibility VARCHAR(7) NOT NULL DEFAULT 'private'`,
		},
	},
	{
		ID: "20261225000000_document_images", Phase: migrations.Expand, Up: []string{
			`CREATE TABLE IF NOT EXISTS db3_go_document_images (
				document_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
				ordinal_number SMALLINT UNSIGNED NOT NULL,
				file_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL UNIQUE,
				PRIMARY KEY(document_id,ordinal_number),
				FOREIGN KEY(document_id) REFERENCES db3_go_media_files(id),
				FOREIGN KEY(file_id) REFERENCES db3_go_media_files(id) ON DELETE CASCADE
			) ENGINE=InnoDB`,
		},
	},
}

// schema requires the tables needed by the current media service.
var schema = migrations.MustDefine("framework/media", mediaMigrations,
	migrations.RequireTable("db3_go_media_libraries", "id scope_type scope_id library_key"),
	migrations.RequireTable("db3_go_media_files", "id library_id name mime_type size status disk_name visibility"),
	migrations.RequireTable("db3_go_document_images", "document_id ordinal_number file_id"),
	migrations.RequireTable("db3_go_media_provider_files", "file_id account provider_file_id"),
	migrations.RequireTable("db3_go_media_versioned_items", "id library_id path head changed_at"),
	migrations.RequireTable("db3_go_media_item_versions", "item_id file_id writer_conversation writer_run writer_call writer_created writer_path source_label meta_json"),
	migrations.RequireTable("db3_go_media_items", "id library_id root_id parent_id file_id kind name path meta_json changed_at"),
)

// Migrations returns the immutable media schema for application-owned setup.
func Migrations() migrations.Set { return schema }

// Migrate installs the service through the database migration ledger.
func Migrate(ctx context.Context, pool *sql.DB) error {
	_, err := migrations.Apply(ctx, pool, migrations.Policy{}, Migrations())
	return err
}
