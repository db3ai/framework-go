package migrations

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// ModelMigrationSource stores reviewed changes to a registry with optional preexisting authored migrations.
type ModelMigrationSource struct {
	Directory string
	Owner     string
	Baseline  Snapshot
	Authored  []Migration
	// TablePrefix restricts generated changes to one feature's owned tables.
	TablePrefix string
}

// MakeModelMigrationOptions selects a generation policy and an optional filename suffix.
type MakeModelMigrationOptions struct {
	Name        string
	Environment string
	Schema      SchemaOptions
	DropRetired bool
}

// MakeModelMigrationResult reports a written artifact, a no-op or changes needing authored SQL.
type MakeModelMigrationResult struct {
	Generated bool         `json:"generated"`
	Blocked   bool         `json:"blocked"`
	File      *string      `json:"file"`
	Plan      SchemaReport `json:"plan"`
}

// Release validates the reviewed history against the model registry before any database operation.
func (source ModelMigrationSource) Release(desired Snapshot, otherRequirements ...Table) (Set, error) {
	return source.ReleaseAssets(nil, desired, otherRequirements...)
}

// ReleaseAssets binds generated history from a feature's immutable assets using the same ledger fingerprints.
func (source ModelMigrationSource) ReleaseAssets(assets fs.FS, desired Snapshot, otherRequirements ...Table) (Set, error) {
	if err := source.checkTableOwnership(desired); err != nil {
		return Set{}, err
	}
	history, err := source.history(assets)
	if err != nil {
		return Set{}, err
	}
	previous, err := history.Snapshot.Hash()
	if err != nil {
		return Set{}, err
	}
	current, err := desired.Hash()
	if err != nil {
		return Set{}, err
	}
	if previous != current {
		return Set{}, errors.New("models differ from the committed migration snapshot; run db:make-migration")
	}
	requirements, err := desired.Requirements()
	if err != nil {
		return Set{}, err
	}
	return source.define(history, append(requirements, otherRequirements...))
}

// Make writes a migration and its snapshot under one exclusive source lock without connecting to MariaDB.
func (source ModelMigrationSource) Make(desired Snapshot, options MakeModelMigrationOptions) (result MakeModelMigrationResult, err error) {
	if strings.EqualFold(strings.TrimSpace(options.Environment), "production") {
		return result, errors.New("migration source generation is unavailable in production")
	}
	if options.DropRetired && (options.Schema.Retire || options.Schema.AllowUniqueIndexes || options.Schema.AllowDestructive) {
		return result, errors.New("choose retirement cleanup or model changes")
	}
	if err := source.checkTableOwnership(desired); err != nil {
		return result, err
	}
	if err = os.MkdirAll(source.Directory, 0755); err != nil {
		return result, err
	}
	lockPath := filepath.Join(source.Directory, ".generation.lock")
	lock, err := os.OpenFile(lockPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if errors.Is(err, os.ErrExist) {
		return result, errors.New("migration source generation already holds the lock")
	}
	if err != nil {
		return result, err
	}
	defer func() { err = errors.Join(err, lock.Close(), os.Remove(lockPath)) }()
	history, err := source.history(nil)
	if err != nil {
		return result, err
	}
	plan, err := PlanSchema(history.Snapshot, desired, options.Schema)
	if err != nil {
		return result, err
	}
	if options.DropRetired {
		report := plan.Report()
		if report.From != report.To {
			return MakeModelMigrationResult{Blocked: true, Plan: report}, nil
		}
		set, err := source.define(history, nil)
		if err != nil {
			return result, err
		}
		plan, err = PlanDropRetired(desired, set)
		if err != nil {
			return result, err
		}
	}
	result.Plan = plan.Report()
	if len(result.Plan.Blocked) != 0 {
		result.Blocked = true
		return result, nil
	}
	statements, err := plan.Statements()
	if err != nil || len(statements) == 0 {
		return result, err
	}
	id, err := nextModelMigrationID(time.Now().UTC(), options.Name, slices.Concat(source.Authored, history.Steps))
	if err != nil {
		return result, err
	}
	artifact, err := NewSchemaMigrationArtifact(plan, desired, id)
	if err != nil {
		return result, err
	}
	history.Steps = append(history.Steps, artifact.Migration)
	if _, err := source.define(history, nil); err != nil {
		return result, err
	}
	file := filepath.Join(source.Directory, id+".json")
	if err := writeSchemaMigration(file, artifact); err != nil {
		return result, err
	}
	result.Generated, result.File = true, &file
	return result, nil
}

// history reads the source using the model-specific checksum domain.
func (source ModelMigrationSource) history(assets fs.FS) (SchemaMigrationHistory, error) {
	if err := source.checkTableOwnership(source.Baseline); err != nil {
		return SchemaMigrationHistory{}, err
	}
	if assets == nil {
		assets = os.DirFS(source.Directory)
	}
	history, err := ReadSchemaMigrationAssets(assets, source.Baseline, "model")
	if err != nil {
		return history, err
	}
	return history, source.checkTableOwnership(history.Snapshot)
}

// checkTableOwnership prevents a feature from planning edits to another owner's tables.
func (source ModelMigrationSource) checkTableOwnership(snapshot Snapshot) error {
	for _, table := range snapshot.Tables {
		if !strings.HasPrefix(table.Name, source.TablePrefix) {
			return fmt.Errorf("app migration table %q must begin with %q", table.Name, source.TablePrefix)
		}
	}
	return nil
}

// define retains the existing authored history before appending generated changes for the same owner.
func (source ModelMigrationSource) define(history SchemaMigrationHistory, needs []Table) (Set, error) {
	steps := slices.Concat(source.Authored, history.Steps)
	if len(steps) == 0 && len(needs) == 0 {
		return EmptySet(source.Owner)
	}
	return Define(source.Owner, steps, needs...)
}

// nextModelMigrationID preserves ordering when the clock moves backwards or multiple changes share a second.
func nextModelMigrationID(now time.Time, name string, steps []Migration) (string, error) {
	const layout = "20060102150405"
	if name == "" {
		name = "update_models"
	}
	if len(steps) > 0 {
		latest := steps[len(steps)-1].ID
		if !migrationID.MatchString(latest) {
			return "", errors.New("invalid existing migration identifier")
		}
		at, err := time.Parse(layout, latest[:14])
		if err != nil {
			return "", err
		}
		if !now.Truncate(time.Second).After(at) {
			now = at.Add(time.Second)
		}
	}
	id := now.Format(layout) + "_" + name
	if !migrationID.MatchString(id) {
		return "", fmt.Errorf("invalid migration name %q", name)
	}
	return id, nil
}

// writeSchemaMigration publishes one complete artifact and never overwrites a committed migration.
func writeSchemaMigration(file string, artifact SchemaMigrationArtifact) error {
	temporary, err := os.CreateTemp(filepath.Dir(file), ".migration-*")
	if err != nil {
		return err
	}
	defer os.Remove(temporary.Name())
	encoder := json.NewEncoder(temporary)
	encoder.SetIndent("", "\t")
	if err := errors.Join(encoder.Encode(artifact), temporary.Sync(), temporary.Close()); err != nil {
		return err
	}
	return os.Link(temporary.Name(), file)
}
