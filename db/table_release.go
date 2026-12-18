package db

import (
	"errors"
	"path/filepath"

	"github.com/db3ai/framework-go/db/migrations"
)

// TableDesignOwner keeps file-designed tables independent of embedded application migrations.
const TableDesignOwner = "db3/tables"

// TableMigrationArtifact records an approved native migration and its reviewed schema lineage.
type TableMigrationArtifact migrations.SchemaMigrationArtifact

// NewTableMigrationArtifact binds a complete plan to the schema and SQL the release will apply.
func NewTableMigrationArtifact(plan migrations.SchemaPlan, snapshot migrations.Snapshot, id string) (TableMigrationArtifact, error) {
	artifact, err := migrations.NewSchemaMigrationArtifact(plan, snapshot, id)
	return TableMigrationArtifact(artifact), err
}

// TableRelease binds the current models to their separately reviewed migration assets.
type TableRelease struct {
	Models []*Model
	Set    migrations.Set
}

// LoadTableRelease reads an application's table files and committed migrations without connecting to SQL.
func LoadTableRelease(directory string) (TableRelease, error) {
	tables, err := NewFileTableDefinitionStore(filepath.Join(directory, "db3", "tables")).Definitions()
	if err != nil {
		return TableRelease{}, err
	}
	models, err := compileTableModels(tables)
	if err != nil {
		return TableRelease{}, err
	}
	desired, err := designedTableSnapshot(tables, models)
	if err != nil {
		return TableRelease{}, err
	}
	empty, err := migrations.NewSnapshot()
	if err != nil {
		return TableRelease{}, err
	}
	history, err := migrations.ReadSchemaMigrationHistory(filepath.Join(directory, "db3", "table-migrations"), empty, "table")
	if err != nil {
		return TableRelease{}, err
	}
	desiredHash, err := desired.Hash()
	if err != nil {
		return TableRelease{}, err
	}
	last, err := history.Snapshot.Hash()
	if err != nil {
		return TableRelease{}, err
	}
	if desiredHash != last {
		return TableRelease{}, errors.New("table designs differ from their reviewed migrations; generate and commit a table migration")
	}
	if len(history.Steps) == 0 {
		set, err := migrations.EmptySet(TableDesignOwner)
		return TableRelease{Models: models, Set: set}, err
	}
	requires, err := desired.Requirements()
	if err != nil {
		return TableRelease{}, err
	}
	set, err := migrations.Define(TableDesignOwner, history.Steps, requires...)
	if err != nil {
		return TableRelease{}, err
	}
	return TableRelease{Models: models, Set: set}, nil
}
