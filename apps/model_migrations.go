package apps

import (
	"fmt"
	"io/fs"
	"path/filepath"
	"strings"

	"github.com/db3ai/framework-go/db/migrations"
)

// ModelMigrations declares an editable feature's own model snapshot and starting history.
// A new feature uses a version-one empty baseline from migrations.NewSnapshot.
type ModelMigrations struct {
	Baseline migrations.Snapshot
	Snapshot migrations.Snapshot
	Authored []migrations.Migration
	// Assets holds reviewed JSON files embedded in a packaged release.
	Assets fs.FS
}

// MakeMigration generates reviewed source for one compiled local feature without opening a database.
// The project root owns the output under db3/app-migrations/<app>.
func MakeMigration(project string, definitions []Definition, id string, options migrations.MakeModelMigrationOptions) (migrations.MakeModelMigrationResult, error) {
	var selected *Definition
	for index := range definitions {
		if definitions[index].Manifest.ID == id {
			if selected != nil {
				return migrations.MakeModelMigrationResult{}, fmt.Errorf("duplicate app %q", id)
			}
			selected = &definitions[index]
		}
	}
	if selected == nil {
		return migrations.MakeModelMigrationResult{}, fmt.Errorf("unknown app %q", id)
	}
	if selected.source != nil || (selected.ModelMigrations != nil && selected.ModelMigrations.Assets != nil) {
		return migrations.MakeModelMigrationResult{}, fmt.Errorf("app %q uses immutable release assets; generate in its source project", id)
	}
	source, err := selected.modelMigrationSource(project)
	if err != nil {
		return migrations.MakeModelMigrationResult{}, err
	}
	return source.Make(selected.ModelMigrations.Snapshot, options)
}

// modelMigrationSource binds a local definition to its canonical migration owner and output path.
func (app Definition) modelMigrationSource(project string) (migrations.ModelMigrationSource, error) {
	if err := validateManifest(app.Manifest); err != nil {
		return migrations.ModelMigrationSource{}, err
	}
	if app.ModelMigrations == nil {
		return migrations.ModelMigrationSource{}, fmt.Errorf("app %q has no model migration definition", app.ID)
	}
	if app.source != nil && app.ModelMigrations.Assets == nil {
		return migrations.ModelMigrationSource{}, fmt.Errorf("app %q must include its reviewed migration assets", app.ID)
	}
	return migrations.ModelMigrationSource{
		Directory: filepath.Join(project, "db3", "app-migrations", filepath.FromSlash(app.ID)),
		Owner:     "apps/" + app.ID, Baseline: app.ModelMigrations.Baseline, Authored: app.ModelMigrations.Authored,
		TablePrefix: strings.NewReplacer("/", "__", "-", "_").Replace(app.ID) + "_",
	}, nil
}
